package main

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_config_loopbackBindAddr(t *testing.T) {
	tests := []struct {
		name string // description of this test case
		// Named input parameters for receiver constructor.
		path    string
		want    string
		wantErr bool
	}{
		// TODO: Add test cases.
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := loadConfig(tt.path)
			if err != nil {
				t.Fatalf("could not construct receiver type: %v", err)
			}
			got, gotErr := cfg.loopbackBindAddr()
			if gotErr != nil {
				if !tt.wantErr {
					t.Errorf("loopbackBindAddr() failed: %v", gotErr)
				}
				return
			}
			if tt.wantErr {
				t.Fatal("loopbackBindAddr() succeeded unexpectedly")
			}
			// TODO: update the condition below to compare got with tt.want.
			if true {
				t.Errorf("loopbackBindAddr() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestLoopbackBindAddr(t *testing.T) {
	var cfg config

	tests := []struct {
		bind string
		want string
	}{
		{":8443", "127.0.0.1:8443"},
		{"0.0.0.0:8443", "127.0.0.1:8443"},
		{"127.0.0.1:8443", "127.0.0.1:8443"},
		{"example.com:8443", "127.0.0.1:8443"},
	}
	for _, tt := range tests {
		cfg = config{Bind: tt.bind}
		got, err := cfg.loopbackBindAddr()
		require.NoError(t, err, "bind %q", tt.bind)
		assert.Equal(t, tt.want, got, "bind %q", tt.bind)
	}

	// Missing port and unparseable addresses are rejected
	cfg = config{Bind: "bad"}
	_, err := cfg.loopbackBindAddr()
	require.Error(t, err)

	cfg = config{Bind: ":"}
	_, err = cfg.loopbackBindAddr()
	require.Error(t, err)
}

func TestLoadConfigRuntimeIDEnvOverride(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	err := os.WriteFile(path, []byte("runtimeId: from-file\n"), 0o600)
	require.NoError(t, err)

	// Without the env var, the config file value is used
	t.Setenv(runtimeIDEnvVar, "")
	cfg, err := loadConfig(path)
	require.NoError(t, err)
	assert.Equal(t, "from-file", cfg.RuntimeID)

	// The env var overrides the config file value
	t.Setenv(runtimeIDEnvVar, "francis-1")
	cfg, err = loadConfig(path)
	require.NoError(t, err)
	assert.Equal(t, "francis-1", cfg.RuntimeID)
}

func TestLoadConfigAdvertiseAddressEnvOverride(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	err := os.WriteFile(path, []byte("advertiseAddress: from-file:7400\n"), 0o600)
	require.NoError(t, err)

	// Without the env var, the config file value is used
	t.Setenv(advertiseAddressEnvVar, "")
	cfg, err := loadConfig(path)
	require.NoError(t, err)
	assert.Equal(t, "from-file:7400", cfg.AdvertiseAddress)

	// The env var overrides the config file value
	t.Setenv(advertiseAddressEnvVar, "francis-1.francis:7400")
	cfg, err = loadConfig(path)
	require.NoError(t, err)
	assert.Equal(t, "francis-1.francis:7400", cfg.AdvertiseAddress)
}

func TestLoadConfigStrictKeys(t *testing.T) {
	writeConfig := func(t *testing.T, data string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "config.yaml")
		err := os.WriteFile(path, []byte(data), 0o600)
		require.NoError(t, err)
		return path
	}

	t.Run("misspelled top-level key", func(t *testing.T) {
		_, err := loadConfig(writeConfig(t, "bind: \":7400\"\nruntimePSK:\n  - abc\n"))
		require.Error(t, err)
		assert.ErrorContains(t, err, "runtimePSK")
	})

	t.Run("misspelled nested key", func(t *testing.T) {
		_, err := loadConfig(writeConfig(t, "provider:\n  connectionstring: data.db\n"))
		require.Error(t, err)
		assert.ErrorContains(t, err, "connectionstring")
	})

	t.Run("misspelled key in inlined struct", func(t *testing.T) {
		_, err := loadConfig(writeConfig(t, "provider:\n  queryLog:\n    slowThreshhold: 1s\n"))
		require.Error(t, err)
		assert.ErrorContains(t, err, "slowThreshhold")
	})

	t.Run("inlined keys are known", func(t *testing.T) {
		cfg, err := loadConfig(writeConfig(t, "provider:\n  queryLog:\n    enabled: true\n    slowThreshold: 1s\n    includeParameters: true\n"))
		require.NoError(t, err)
		assert.True(t, cfg.Provider.QueryLog.Enabled)
		assert.Equal(t, time.Second, cfg.Provider.QueryLog.SlowThreshold)
		assert.True(t, cfg.Provider.QueryLog.IncludeParameters)
	})

	t.Run("JSON config", func(t *testing.T) {
		cfg, err := loadConfig(writeConfig(t, `{"bind": ":7400", "provider": {"connectionString": "data.db"}}`))
		require.NoError(t, err)
		assert.Equal(t, ":7400", cfg.Bind)
		assert.Equal(t, "data.db", cfg.Provider.ConnectionString)
	})

	t.Run("empty file keeps defaults", func(t *testing.T) {
		cfg, err := loadConfig(writeConfig(t, ""))
		require.NoError(t, err)
		assert.Equal(t, ":8443", cfg.Bind)
	})

	t.Run("comments only keeps defaults", func(t *testing.T) {
		cfg, err := loadConfig(writeConfig(t, "# nothing to see here\n"))
		require.NoError(t, err)
		assert.Equal(t, ":8443", cfg.Bind)
	})

	t.Run("rejects more than one document", func(t *testing.T) {
		_, err := loadConfig(writeConfig(t, "bind: \":7400\"\n---\nbind: \":7500\"\n"))
		require.ErrorContains(t, err, "single YAML document")
	})

	t.Run("document separators around a single document are allowed", func(t *testing.T) {
		for _, data := range []string{"---\nbind: \":7400\"\n", "bind: \":7400\"\n---\n", "bind: \":7400\"\n...\n"} {
			cfg, err := loadConfig(writeConfig(t, data))
			require.NoError(t, err, "config %q", data)
			assert.Equal(t, ":7400", cfg.Bind, "config %q", data)
		}
	})
}

func TestParseRuntimeFlags(t *testing.T) {
	t.Run("no arguments", func(t *testing.T) {
		got, err := parseRuntimeFlags(nil)
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("the -c flag", func(t *testing.T) {
		for _, args := range [][]string{{"-c", "/tmp/a.yaml"}, {"-c=/tmp/a.yaml"}, {"--c", "/tmp/a.yaml"}} {
			got, err := parseRuntimeFlags(args)
			require.NoError(t, err, "args %v", args)
			assert.Equal(t, "/tmp/a.yaml", got, "args %v", args)
		}
	})

	t.Run("rejects a positional argument, such as a misspelled subcommand", func(t *testing.T) {
		_, err := parseRuntimeFlags([]string{"bakup"})
		require.ErrorIs(t, err, errUnexpectedArgument)
		require.ErrorContains(t, err, "bakup")

		_, err = parseRuntimeFlags([]string{"-c", "/tmp/a.yaml", "extra"})
		require.ErrorIs(t, err, errUnexpectedArgument)
	})

	t.Run("rejects an unknown flag or a missing value", func(t *testing.T) {
		quietStdoutStderr(t, func() {
			_, err := parseRuntimeFlags([]string{"-nope"})
			require.Error(t, err)
			require.NotErrorIs(t, err, errUnexpectedArgument)

			_, err = parseRuntimeFlags([]string{"-c"})
			require.Error(t, err)
		})
	})

	t.Run("help", func(t *testing.T) {
		quietStdoutStderr(t, func() {
			_, err := parseRuntimeFlags([]string{"-h"})
			require.ErrorIs(t, err, flag.ErrHelp)
		})
	})
}

func TestResolveConfigPath(t *testing.T) {
	// writeFile creates an empty config file in dir and returns its path
	writeFile := func(t *testing.T, dir string) string {
		t.Helper()
		path := filepath.Join(dir, "config.yaml")
		err := os.WriteFile(path, nil, 0o600)
		require.NoError(t, err)
		return path
	}

	t.Run("the -c flag wins over the environment variable", func(t *testing.T) {
		flagPath := writeFile(t, t.TempDir())
		t.Setenv("FRANCIS_CONFIG", writeFile(t, t.TempDir()))

		got, err := resolveConfigPath(flagPath)
		require.NoError(t, err)
		assert.Equal(t, flagPath, got)
	})

	t.Run("the -c flag must point to an existing file", func(t *testing.T) {
		t.Setenv("FRANCIS_CONFIG", writeFile(t, t.TempDir()))

		_, err := resolveConfigPath(filepath.Join(t.TempDir(), "missing.yaml"))
		require.Error(t, err)
		assert.ErrorContains(t, err, "-c flag")
	})

	t.Run("the environment variable is used without the flag", func(t *testing.T) {
		envPath := writeFile(t, t.TempDir())
		t.Setenv("FRANCIS_CONFIG", envPath)

		got, err := resolveConfigPath("")
		require.NoError(t, err)
		assert.Equal(t, envPath, got)
	})

	t.Run("the home directory is searched", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
		t.Setenv("FRANCIS_CONFIG", "")

		appDir := filepath.Join(home, ".francis")
		err := os.Mkdir(appDir, 0o700)
		require.NoError(t, err)
		want := writeFile(t, appDir)

		got, err := resolveConfigPath("")
		require.NoError(t, err)
		assert.Equal(t, want, got)
	})
}

func TestManagementServerConfig(t *testing.T) {
	readOnly := strings.Repeat("r", 32)
	manage := strings.Repeat("m", 32)

	t.Run("parses the management block", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		err := os.WriteFile(path, []byte("management:\n  enabled: true\n  bind: 0.0.0.0:7401\n  readOnlyTokens: ["+readOnly+"]\n  managementTokens: ["+manage+"]\n  allowedOrigins: [\"HTTP://LocalHost:7402\"]\n"), 0o600)
		require.NoError(t, err)

		cfg, err := loadConfig(path)
		require.NoError(t, err)
		require.True(t, cfg.Management.Enabled)

		res, err := cfg.Management.managementServerConfig()
		require.NoError(t, err)
		assert.Equal(t, "0.0.0.0:7401", res.Bind)
		assert.Equal(t, []string{readOnly}, res.ReadOnlyTokens)
		assert.Equal(t, []string{manage}, res.ManagementTokens)
		assert.Equal(t, []string{"http://localhost:7402"}, res.AllowedOrigins)
		assert.Nil(t, res.TLSConfig)
	})

	t.Run("rejects an invalid allowed origin", func(t *testing.T) {
		_, err := managementConfig{Enabled: true, ReadOnlyTokens: []string{readOnly}, AllowedOrigins: []string{"localhost:7402"}}.managementServerConfig()
		require.ErrorContains(t, err, "management allowed origin at index 0 is invalid")
	})

	t.Run("defaults the bind address", func(t *testing.T) {
		res, err := managementConfig{Enabled: true, ReadOnlyTokens: []string{readOnly}}.managementServerConfig()
		require.NoError(t, err)
		assert.Equal(t, "127.0.0.1:7401", res.Bind)
	})

	t.Run("rejects a short token", func(t *testing.T) {
		_, err := managementConfig{Enabled: true, ManagementTokens: []string{"short"}}.managementServerConfig()
		require.Error(t, err)
	})

	t.Run("requires both TLS files", func(t *testing.T) {
		_, err := managementConfig{Enabled: true, ReadOnlyTokens: []string{readOnly}, TLS: managementTLSConfig{CertFile: "cert.pem"}}.managementServerConfig()
		require.ErrorContains(t, err, "must be set together")
	})

	t.Run("fails on a missing TLS file", func(t *testing.T) {
		_, err := managementConfig{Enabled: true, ReadOnlyTokens: []string{readOnly}, TLS: managementTLSConfig{CertFile: "missing.pem", KeyFile: "missing.key"}}.managementServerConfig()
		require.ErrorContains(t, err, "failed to load the management TLS certificate")
	})
}
