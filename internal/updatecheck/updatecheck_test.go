package updatecheck

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"
)

// releaseServer serves the document with the latest release, which tests can change, and counts the requests
type releaseServer struct {
	*httptest.Server

	lock     sync.Mutex
	status   int
	body     string
	requests atomic.Int32
	// headers holds the headers of the last request
	headers http.Header
	// block, when set, holds every request until it's closed
	block chan struct{}
}

func newReleaseServer(t *testing.T, body string) *releaseServer {
	t.Helper()

	s := &releaseServer{status: http.StatusOK, body: body}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requests.Add(1)

		s.lock.Lock()
		s.headers = r.Header.Clone()
		status, body, block := s.status, s.body, s.block
		s.lock.Unlock()

		if block != nil {
			<-block
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(s.Close)

	return s
}

func (s *releaseServer) respond(status int, body string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.status = status
	s.body = body
}

func newTestChecker(s *releaseServer) (*Checker, *clocktesting.FakeClock) {
	clk := clocktesting.NewFakeClock(time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC))
	c := New(Options{
		URL:   s.URL,
		Clock: clk,
	})
	return c, clk
}

const v1Document = `{"version":"v1.0.0","link":"https://github.com/ItalyPaleAle/francis/releases/tag/v1.0.0","releaseNotes":"## Fixes\n\n- One\n"}`

func TestLatest(t *testing.T) {
	t.Run("fetches the latest release", func(t *testing.T) {
		s := newReleaseServer(t, v1Document)
		c, _ := newTestChecker(s)

		rel, ok := c.Latest(t.Context())
		require.True(t, ok)
		assert.Equal(t, Release{
			Version:      "v1.0.0",
			Link:         "https://github.com/ItalyPaleAle/francis/releases/tag/v1.0.0",
			ReleaseNotes: "## Fixes\n\n- One",
		}, rel)

		// The request names the client, but nothing about the server that sends it
		assert.Equal(t, "Francis update checker 1.0", s.headers.Get("User-Agent"))
		assert.Empty(t, s.headers.Get("Authorization"))
	})

	t.Run("keeps the release for 24 hours", func(t *testing.T) {
		s := newReleaseServer(t, v1Document)
		c, clk := newTestChecker(s)

		_, ok := c.Latest(t.Context())
		require.True(t, ok)

		// Until it expires, the cached release is returned without asking again
		s.respond(http.StatusOK, `{"version":"v1.1.0","link":"https://github.com/ItalyPaleAle/francis/releases/tag/v1.1.0"}`)
		clk.Step(24*time.Hour - time.Second)
		rel, ok := c.Latest(t.Context())
		require.True(t, ok)
		assert.Equal(t, "v1.0.0", rel.Version)
		assert.EqualValues(t, 1, s.requests.Load())

		// Once it expires, the release is fetched again
		clk.Step(time.Second)
		rel, ok = c.Latest(t.Context())
		require.True(t, ok)
		assert.Equal(t, "v1.1.0", rel.Version)
		assert.Empty(t, rel.ReleaseNotes)
		assert.EqualValues(t, 2, s.requests.Load())
	})

	t.Run("doesn't return a release older than 24 hours when fetching it again fails", func(t *testing.T) {
		s := newReleaseServer(t, v1Document)
		c, clk := newTestChecker(s)

		_, ok := c.Latest(t.Context())
		require.True(t, ok)

		s.respond(http.StatusServiceUnavailable, "")
		clk.Step(24 * time.Hour)
		_, ok = c.Latest(t.Context())
		assert.False(t, ok)
	})

	t.Run("waits 15 minutes after a failed fetch before trying again", func(t *testing.T) {
		s := newReleaseServer(t, "")
		s.respond(http.StatusInternalServerError, "")
		c, clk := newTestChecker(s)

		_, ok := c.Latest(t.Context())
		assert.False(t, ok)

		// Right after the failure, callers get an answer without another request
		s.respond(http.StatusOK, v1Document)
		clk.Step(15*time.Minute - time.Second)
		_, ok = c.Latest(t.Context())
		assert.False(t, ok)
		assert.EqualValues(t, 1, s.requests.Load())

		clk.Step(time.Second)
		rel, ok := c.Latest(t.Context())
		require.True(t, ok)
		assert.Equal(t, "v1.0.0", rel.Version)
		assert.EqualValues(t, 2, s.requests.Load())
	})

	t.Run("refuses documents that aren't a valid release", func(t *testing.T) {
		for name, body := range map[string]string{
			"prerelease":      `{"version":"v1.1.0-rc.1","link":"https://github.com/ItalyPaleAle/francis/releases/tag/v1.1.0-rc.1"}`,
			"no version":      `{"link":"https://github.com/ItalyPaleAle/francis/releases/tag/v1.0.0"}`,
			"no link":         `{"version":"v1.0.0"}`,
			"plain http link": `{"version":"v1.0.0","link":"http://github.com/ItalyPaleAle/francis/releases/tag/v1.0.0"}`,
			"script link":     `{"version":"v1.0.0","link":"javascript:alert(1)"}`,
			"not JSON":        `<html>Checking your browser</html>`,
		} {
			t.Run(name, func(t *testing.T) {
				s := newReleaseServer(t, body)
				c, _ := newTestChecker(s)

				_, ok := c.Latest(t.Context())
				assert.False(t, ok)
			})
		}
	})

	t.Run("callers share one fetch", func(t *testing.T) {
		s := newReleaseServer(t, v1Document)
		s.block = make(chan struct{})
		c, _ := newTestChecker(s)

		var wg sync.WaitGroup
		results := make([]bool, 5)
		for i := range results {
			wg.Go(func() {
				_, results[i] = c.Latest(t.Context())
			})
		}

		// Let the fetch finish once it started, then every caller gets its release
		require.Eventually(t, func() bool { return s.requests.Load() == 1 }, 5*time.Second, 10*time.Millisecond)
		close(s.block)
		wg.Wait()

		assert.Equal(t, []bool{true, true, true, true, true}, results)
		assert.EqualValues(t, 1, s.requests.Load())
	})

	t.Run("returns when the caller's context ends, without stopping the fetch", func(t *testing.T) {
		s := newReleaseServer(t, v1Document)
		s.block = make(chan struct{})
		c, _ := newTestChecker(s)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_, ok := c.Latest(ctx)
		assert.False(t, ok)

		// The fetch carries on, so the next caller gets the release
		close(s.block)
		rel, ok := c.Latest(t.Context())
		require.True(t, ok)
		assert.Equal(t, "v1.0.0", rel.Version)
		assert.EqualValues(t, 1, s.requests.Load())
	})
}

func TestStart(t *testing.T) {
	s := newReleaseServer(t, v1Document)
	c, _ := newTestChecker(s)

	// Start fetches in the background, so a later caller finds the release cached
	c.Start()
	require.Eventually(t, func() bool {
		c.lock.Lock()
		defer c.lock.Unlock()
		return c.release != nil
	}, 5*time.Second, 10*time.Millisecond)

	rel, ok := c.Latest(t.Context())
	require.True(t, ok)
	assert.Equal(t, "v1.0.0", rel.Version)
	assert.EqualValues(t, 1, s.requests.Load())
}
