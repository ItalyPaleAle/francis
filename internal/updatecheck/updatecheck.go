// Package updatecheck finds the latest release of Francis, which the dashboard compares to the version of the clusters it connects to
package updatecheck

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"k8s.io/utils/clock"
)

// DefaultURL is the document with the latest release, which the docs site publishes on every release
const DefaultURL = "https://gofrancis.dev/latest"

const (
	// cacheTTL is how long a fetched release is used before it's fetched again
	cacheTTL = 24 * time.Hour
	// retryDelay is how long to wait after a failed fetch before trying again, so a server that can't reach the site doesn't try on every request
	retryDelay = 15 * time.Minute
	// fetchTimeout bounds a fetch, which a dashboard waits for when no release is cached
	fetchTimeout = 10 * time.Second
	// maxDocumentSize limits the document, whose release notes are a few KB
	maxDocumentSize = 256 << 10
)

// versionPattern matches the stable versions the document names, such as v1.2.3
var versionPattern = regexp.MustCompile(`^v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$`)

// Release is the latest release of Francis, in the format of the document at DefaultURL
type Release struct {
	// Version is the tag of the release, such as v1.2.3
	Version string `json:"version"`
	// Link is the URL of the release on GitHub
	Link string `json:"link"`
	// ReleaseNotes are the notes of the release in Markdown, empty when it has none
	ReleaseNotes string `json:"releaseNotes,omitempty"`
}

// Options contains the options for New
type Options struct {
	// URL is the document with the latest release
	// If empty, DefaultURL is used
	URL string
	// Client sends the requests
	// If nil, a client with no timeout of its own is used, since every fetch has a deadline
	Client *http.Client
	// Logger is the slog logger
	// If nil, logs are discarded
	Logger *slog.Logger
	// Clock decides when a cached release expires, and tests replace it with a fake clock
	// If nil, the real clock is used
	Clock clock.PassiveClock
}

// Checker fetches the latest release, and keeps it in memory for up to 24 hours
type Checker struct {
	url    string
	client *http.Client
	log    *slog.Logger
	clock  clock.PassiveClock

	lock sync.Mutex
	// release is the last release fetched, nil until a fetch succeeds
	release   *Release
	fetchedAt time.Time
	// failedAt is when the last fetch failed, and zero after one succeeds
	failedAt time.Time
	// fetching is closed when the fetch in progress ends, and nil when none is
	fetching chan struct{}
}

// New returns a Checker, which fetches nothing until Start or Latest is called
func New(opts Options) *Checker {
	if opts.URL == "" {
		opts.URL = DefaultURL
	}
	if opts.Client == nil {
		var transport *http.Transport
		baseTransport, ok := http.DefaultTransport.(*http.Transport)
		if ok {
			transport = baseTransport.Clone()
		} else {
			transport = &http.Transport{}
		}
		if transport.TLSClientConfig == nil {
			transport.TLSClientConfig = &tls.Config{
				MinVersion: tls.VersionTLS13,
			}
		} else {
			transport.TLSClientConfig = transport.TLSClientConfig.Clone()
			if transport.TLSClientConfig.MinVersion < tls.VersionTLS13 {
				transport.TLSClientConfig.MinVersion = tls.VersionTLS13
			}
		}
		opts.Client = &http.Client{
			Transport: transport,
		}
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Clock == nil {
		opts.Clock = clock.RealClock{}
	}

	return &Checker{
		url:    opts.URL,
		client: opts.Client,
		log:    opts.Logger,
		clock:  opts.Clock,
	}
}

// Start fetches the latest release in the background, so it's usually cached by the time a dashboard asks for it
func (c *Checker) Start() {
	c.lock.Lock()
	c.startFetch()
	c.lock.Unlock()
}

// Latest returns the latest release, and false when it's unknown
// A release fetched more than 24 hours ago is fetched again, and Latest waits for that fetch unless ctx ends first
// After a failed fetch it doesn't try again for 15 minutes, so a server that can't reach the site answers right away
func (c *Checker) Latest(ctx context.Context) (Release, bool) {
	// Use the cached release while it's fresh
	c.lock.Lock()
	rel, ok := c.cached()
	if ok {
		c.lock.Unlock()
		return rel, true
	}

	// Otherwise join the fetch in progress, or start one unless the last one failed moments ago
	if c.fetching == nil && c.clock.Since(c.failedAt) < retryDelay {
		c.lock.Unlock()
		return Release{}, false
	}
	done := c.startFetch()
	c.lock.Unlock()

	select {
	case <-done:
	case <-ctx.Done():
		return Release{}, false
	}

	c.lock.Lock()
	defer c.lock.Unlock()
	return c.cached()
}

// cached returns the cached release, unless it's older than cacheTTL
// The caller must hold the lock
func (c *Checker) cached() (Release, bool) {
	if c.release == nil || c.clock.Since(c.fetchedAt) >= cacheTTL {
		return Release{}, false
	}
	return *c.release, true
}

// startFetch starts a fetch unless one is in progress, and returns the channel that's closed when it ends
// The caller must hold the lock
func (c *Checker) startFetch() chan struct{} {
	if c.fetching != nil {
		return c.fetching
	}

	done := make(chan struct{})
	c.fetching = done
	go func() {
		// The fetch is shared by every caller waiting for it, so none of their contexts can cancel it
		ctx, cancel := context.WithTimeout(context.Background(), fetchTimeout)
		rel, err := c.fetch(ctx)
		cancel()

		// Keep the release, or remember the failure so callers don't retry right away
		c.lock.Lock()
		if err != nil {
			c.failedAt = c.clock.Now()
			c.log.Warn("Failed to check for a new release of Francis", slog.String("url", c.url), slog.Any("error", err))
		} else {
			c.release = &rel
			c.fetchedAt = c.clock.Now()
			c.failedAt = time.Time{}
		}
		c.fetching = nil
		c.lock.Unlock()

		close(done)
	}()

	return done
}

// fetch gets the document with the latest release
// It sends nothing that identifies the server, beyond the request itself
func (c *Checker) fetch(ctx context.Context) (Release, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return Release{}, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "Francis update checker 1.0")

	res, err := c.client.Do(req)
	if err != nil {
		return Release{}, fmt.Errorf("failed to fetch the latest release: %w", err)
	}
	defer func() {
		// Drain the body so the connection can be reused
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxDocumentSize))
		_ = res.Body.Close()
	}()

	if res.StatusCode != http.StatusOK {
		return Release{}, fmt.Errorf("failed to fetch the latest release: response has status code %d", res.StatusCode)
	}

	var rel Release
	err = json.NewDecoder(io.LimitReader(res.Body, maxDocumentSize)).Decode(&rel)
	if err != nil {
		return Release{}, fmt.Errorf("failed to parse the latest release: %w", err)
	}

	err = rel.validate()
	if err != nil {
		return Release{}, fmt.Errorf("invalid latest release: %w", err)
	}

	return rel, nil
}

// validate checks the release, and trims its release notes
// The dashboard renders the release notes and opens the link, so a link that isn't an https URL is refused
func (r *Release) validate() error {
	if !versionPattern.MatchString(r.Version) {
		return fmt.Errorf("'%s' is not a stable version", r.Version)
	}

	u, err := url.Parse(r.Link)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return errors.New("the link is not an https URL")
	}

	r.ReleaseNotes = strings.TrimSpace(r.ReleaseNotes)
	return nil
}
