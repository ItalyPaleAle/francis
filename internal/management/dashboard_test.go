package management

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/internal/buildinfo"
	"github.com/italypaleale/francis/internal/updatecheck"
)

const testDashboardPage = `<!doctype html><html><head><meta name="francis-dashboard-mode" content="embedded" /></head><body></body></html>`

// newTestDashboardServer returns a server with a dashboard and the given allowed origins
func newTestDashboardServer(t *testing.T, allowedOrigins ...string) *Server {
	t.Helper()

	srv, err := NewServer(ServerOptions{
		Config: Config{
			ReadOnlyTokens: []string{testReadOnlyToken},
			Dashboard: fstest.MapFS{
				"index.html":      {Data: []byte(testDashboardPage)},
				"assets/index.js": {Data: []byte("console.log(1)")},
			},
			AllowedOrigins: allowedOrigins,
		},
		Backend: &fakeBackend{},
		Logger:  slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)

	return srv
}

// send sends a request to the server, with headers given as name and value pairs
func send(srv *Server, method string, target string, headers ...string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, target, nil)
	for i := 0; i+1 < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}

	w := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, r)
	return w
}

func TestDashboard(t *testing.T) {
	srv := newTestDashboardServer(t)

	t.Run("serves the page in embedded mode", func(t *testing.T) {
		w := send(srv, http.MethodGet, "/")
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, testDashboardPage, w.Body.String())
		assert.Contains(t, w.Header().Get("Content-Security-Policy"), "connect-src 'self';")
		assert.NotEmpty(t, w.Header().Get("X-Request-ID"))
	})

	t.Run("serves the page for the dashboard's routes", func(t *testing.T) {
		w := send(srv, http.MethodGet, "/hosts/h1", "Accept", "text/html")
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, testDashboardPage, w.Body.String())
	})

	t.Run("unknown API paths are never the page", func(t *testing.T) {
		for _, target := range []string{"/api", "/api/", "/api/v1/nope", "/api/v2/hosts"} {
			w := send(srv, http.MethodGet, target, "Accept", "text/html")
			decodeError(t, w, http.StatusNotFound, CodeNotFound)
		}
	})

	t.Run("missing files are a JSON 404", func(t *testing.T) {
		w := send(srv, http.MethodGet, "/assets/missing.js")
		decodeError(t, w, http.StatusNotFound, CodeNotFound)
	})

	t.Run("other methods are a JSON 405", func(t *testing.T) {
		w := send(srv, http.MethodPost, "/hosts")
		decodeError(t, w, http.StatusMethodNotAllowed, CodeMethodNotAllowed)
		assert.Equal(t, "GET, HEAD", w.Header().Get("Allow"))
	})

	t.Run("API routes still work", func(t *testing.T) {
		w := send(srv, http.MethodGet, "/healthz")
		res := decodeJSON(t, w, http.StatusOK)
		assert.Equal(t, "ok", res["status"])

		w = send(srv, http.MethodGet, "/api/v1/token", "Authorization", "Bearer "+testReadOnlyToken)
		decodeJSON(t, w, http.StatusOK)
	})
}

func TestVersionAndLatestRelease(t *testing.T) {
	newServer := func(t *testing.T, cfg Config) *Server {
		t.Helper()

		cfg.ReadOnlyTokens = []string{testReadOnlyToken}
		cfg.Dashboard = fstest.MapFS{
			"index.html": {Data: []byte(`<!doctype html><html><head><meta name="francis-dashboard-mode" content="embedded" /><meta name="francis-version" content="" /></head></html>`)},
		}
		srv, err := NewServer(ServerOptions{
			Config:  cfg,
			Backend: &fakeBackend{},
			Logger:  slog.New(slog.DiscardHandler),
		})
		require.NoError(t, err)
		return srv
	}

	t.Run("the API and the page report the version of the binary", func(t *testing.T) {
		srv := newServer(t, Config{})

		w := send(srv, http.MethodGet, "/api/v1/version", "Authorization", "Bearer "+testReadOnlyToken)
		require.Equal(t, http.StatusOK, w.Code)
		assert.JSONEq(t, `{"version":"`+buildinfo.AppVersion+`"}`, w.Body.String())

		w = send(srv, http.MethodGet, "/")
		assert.Contains(t, w.Body.String(), `<meta name="francis-version" content="`+buildinfo.AppVersion+`"`)
	})

	t.Run("the API and the page report the configured version", func(t *testing.T) {
		srv := newServer(t, Config{Version: "1.2.3"})

		w := send(srv, http.MethodGet, "/api/v1/version", "Authorization", "Bearer "+testReadOnlyToken)
		require.Equal(t, http.StatusOK, w.Code)
		assert.JSONEq(t, `{"version":"1.2.3"}`, w.Body.String())

		w = send(srv, http.MethodGet, "/")
		assert.Contains(t, w.Body.String(), `<meta name="francis-version" content="1.2.3"`)
	})

	t.Run("the version requires a token", func(t *testing.T) {
		srv := newServer(t, Config{Version: "1.2.3"})

		w := send(srv, http.MethodGet, "/api/v1/version")
		assert.Equal(t, http.StatusUnauthorized, w.Code)
		assert.NotContains(t, w.Body.String(), "1.2.3")
	})

	t.Run("the dashboard gets the latest release", func(t *testing.T) {
		srv := newServer(t, Config{
			LatestRelease: func(context.Context) (updatecheck.Release, bool) {
				return updatecheck.Release{Version: "v1.3.0", Link: "https://github.com/ItalyPaleAle/francis/releases/tag/v1.3.0"}, true
			},
		})

		// The page asks for it without a token, since it's public and the page may not be signed in yet
		w := send(srv, http.MethodGet, "/latest.json", "Accept", "application/json")
		require.Equal(t, http.StatusOK, w.Code)
		assert.JSONEq(t, `{"version":"v1.3.0","link":"https://github.com/ItalyPaleAle/francis/releases/tag/v1.3.0"}`, w.Body.String())
	})

	t.Run("the dashboard gets null without update checks", func(t *testing.T) {
		srv := newServer(t, Config{})

		w := send(srv, http.MethodGet, "/latest.json", "Accept", "application/json")
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, "null", w.Body.String())
	})
}
