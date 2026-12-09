package local

import (
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/actor"
	"github.com/italypaleale/francis/components/sqlite"
	"github.com/italypaleale/francis/internal/buildinfo"
	"github.com/italypaleale/francis/internal/management"
	"github.com/italypaleale/francis/internal/testutil"
)

// Compile-time interface assertion
var _ management.Backend = (*managementBackend)(nil)

func TestHostLocalManagementAPI(t *testing.T) {
	readOnlyToken := strings.Repeat("r", 32)
	managementToken := strings.Repeat("m", 32)

	// Reserve a free TCP port for the management listener
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	bind := l.Addr().String()
	err = l.Close()
	require.NoError(t, err)

	h, err := NewHost(
		WithAddress(localFreeUDPAddr(t)),
		WithSQLiteProvider(sqlite.SQLiteProviderOptions{ConnectionString: testutil.SQLiteConnString(t)}),
		WithRuntimePSKs(localTestRuntimePSK),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithManagementAPI(ManagementOptions{
			Bind:             bind,
			ReadOnlyTokens:   []string{readOnlyToken},
			ManagementTokens: []string{managementToken},
			AllowedOrigins:   []string{"http://localhost:7402"},
		}),
	)
	require.NoError(t, err)
	err = h.RegisterActor("S", func(actorID string, service *actor.Service) actor.Actor {
		return smokeActor{}
	})
	require.NoError(t, err)
	runLocalHost(t, h)

	_, err = h.Service().Invoke(t.Context(), "S", "x", "echo", "hi")
	require.NoError(t, err)

	get := func(t *testing.T, path string, token string) (int, map[string]any) {
		t.Helper()

		req, rErr := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+bind+path, nil)
		require.NoError(t, rErr)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}

		res, rErr := http.DefaultClient.Do(req)
		require.NoError(t, rErr)
		defer res.Body.Close()

		var body map[string]any
		rErr = json.NewDecoder(res.Body).Decode(&body)
		require.NoError(t, rErr)

		return res.StatusCode, body
	}

	// The listener starts alongside the host's other services, so wait for it
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		conn, dErr := net.Dial("tcp", bind)
		if assert.NoError(c, dErr) {
			_ = conn.Close()
		}
	}, 10*time.Second, 50*time.Millisecond)

	t.Run("requires a token", func(t *testing.T) {
		status, _ := get(t, "/api/v1/hosts", "")
		assert.Equal(t, http.StatusUnauthorized, status)
	})

	t.Run("lists the host", func(t *testing.T) {
		status, body := get(t, "/api/v1/hosts", readOnlyToken)
		require.Equal(t, http.StatusOK, status)
		items, _ := body["items"].([]any)
		require.Len(t, items, 1)
		item, _ := items[0].(map[string]any)
		assert.Equal(t, h.HostID(), item["hostId"])
	})

	t.Run("lists the activations of the host in-process", func(t *testing.T) {
		status, body := get(t, "/api/v1/hosts/"+h.HostID()+"/activations", readOnlyToken)
		require.Equal(t, http.StatusOK, status)
		items, _ := body["items"].([]any)
		require.Len(t, items, 1)
		item, _ := items[0].(map[string]any)
		assert.Equal(t, "S", item["actorType"])
		assert.Equal(t, "x", item["actorId"])
	})

	t.Run("allows the configured origins", func(t *testing.T) {
		req, rErr := http.NewRequestWithContext(t.Context(), http.MethodOptions, "http://"+bind+"/api/v1/hosts", nil)
		require.NoError(t, rErr)
		req.Header.Set("Origin", "http://localhost:7402")
		req.Header.Set("Access-Control-Request-Method", http.MethodGet)

		res, rErr := http.DefaultClient.Do(req)
		require.NoError(t, rErr)
		defer res.Body.Close()

		assert.Equal(t, http.StatusNoContent, res.StatusCode)
		assert.Equal(t, "http://localhost:7402", res.Header.Get("Access-Control-Allow-Origin"))
	})

	t.Run("serves no dashboard", func(t *testing.T) {
		status, body := get(t, "/", "")
		assert.Equal(t, http.StatusNotFound, status)
		assert.Equal(t, "notFound", body["code"])
	})

	t.Run("runtimes are not applicable", func(t *testing.T) {
		status, body := get(t, "/api/v1/runtimes", readOnlyToken)
		assert.Equal(t, http.StatusNotFound, status)
		assert.Equal(t, "notApplicable", body["code"])
	})
}

func TestHostLocalManagementAPIInvalidConfig(t *testing.T) {
	_, err := NewHost(
		WithAddress(localFreeUDPAddr(t)),
		WithSQLiteProvider(sqlite.SQLiteProviderOptions{ConnectionString: testutil.SQLiteConnString(t)}),
		WithRuntimePSKs(localTestRuntimePSK),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithManagementAPI(ManagementOptions{
			ReadOnlyTokens: []string{"too-short"},
		}),
	)
	require.Error(t, err)
	assert.ErrorContains(t, err, "management API")
}

func TestModuleVersion(t *testing.T) {
	// buildInfo describes an app that depends on the given modules
	buildInfo := func(deps ...*debug.Module) *debug.BuildInfo {
		return &debug.BuildInfo{
			Main: debug.Module{Path: "example.com/app"},
			Deps: append([]*debug.Module{{Path: "golang.org/x/net", Version: "v0.50.0"}}, deps...),
		}
	}

	tests := []struct {
		name string
		info *debug.BuildInfo
		want string
	}{
		{
			name: "a release",
			info: buildInfo(&debug.Module{Path: "github.com/italypaleale/francis", Version: "v1.2.3"}),
			want: "1.2.3",
		},
		{
			name: "a commit after a release",
			info: buildInfo(&debug.Module{Path: "github.com/italypaleale/francis", Version: "v1.2.4-0.20261208100000-abcdef123456"}),
			want: "1.2.4-0.20261208100000-abcdef123456",
		},
		{
			name: "replaced with another version",
			info: buildInfo(&debug.Module{
				Path:    "github.com/italypaleale/francis",
				Version: "v1.2.3",
				Replace: &debug.Module{Path: "github.com/example/francis-fork", Version: "v1.2.5"},
			}),
			want: "1.2.5",
		},
		{
			name: "replaced with a local directory",
			info: buildInfo(&debug.Module{
				Path:    "github.com/italypaleale/francis",
				Version: "v1.2.3",
				Replace: &debug.Module{Path: "../francis"},
			}),
			want: buildinfo.AppVersion,
		},
		{
			name: "not a dependency",
			info: &debug.BuildInfo{Main: debug.Module{Path: "github.com/italypaleale/francis", Version: "(devel)"}},
			want: buildinfo.AppVersion,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, moduleVersion(tc.info))
		})
	}
}
