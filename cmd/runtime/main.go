package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/italypaleale/go-kit/servicerunner"
	"github.com/italypaleale/go-kit/signals"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/postgres"
	"github.com/italypaleale/francis/components/sqlite"
	"github.com/italypaleale/francis/components/standalone"
	"github.com/italypaleale/francis/dashboard"
	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/buildinfo"
	"github.com/italypaleale/francis/internal/providerfactory"
	"github.com/italypaleale/francis/internal/runtime"
	timeutils "github.com/italypaleale/francis/internal/time"
	"github.com/italypaleale/francis/internal/updatecheck"
)

func main() {
	ctx := signals.SignalContext(context.Background())

	// Run a subcommand instead of the runtime when the first argument names one
	if len(os.Args) > 1 {
		run, ok := subcommands[os.Args[1]]
		if ok {
			retCode := run(ctx, os.Args[2:])
			os.Exit(retCode)
		}
	}

	// Parse the runtime's own flags, which only apply when no subcommand was named
	configFile, err := parseRuntimeFlags(os.Args[1:])
	switch {
	case errors.Is(err, flag.ErrHelp):
		os.Exit(0)
	case errors.Is(err, errUnexpectedArgument):
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(2)
	case err != nil:
		// The flag package already printed the error along with the usage
		os.Exit(2)
	}

	// Resolve the config file from the -c flag, the FRANCIS_CONFIG env var, or the well-known paths
	configPath, err := resolveConfigPath(configFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading configuration: %v\n", err)
		os.Exit(1)
	}

	cfg, err := loadConfig(configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading configuration: %v\n", err)
		os.Exit(1)
	}
	cfg.SetLoadedConfigPath(configPath)

	err = run(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error running runtime: %v\n", err)
		os.Exit(1)
	}
}

// errUnexpectedArgument is returned by parseRuntimeFlags for a positional argument, which the runtime doesn't take
var errUnexpectedArgument = errors.New("unexpected argument")

// parseRuntimeFlags parses the arguments of the runtime command itself and returns the value of its -c flag
// A leftover positional argument is rejected
func parseRuntimeFlags(args []string) (configFile string, err error) {
	fs := flag.NewFlagSet(buildinfo.AppName, flag.ContinueOnError)
	fs.StringVar(&configFile, "c", "", "Config file to load")
	err = fs.Parse(args)
	if err != nil {
		return "", err
	}

	if fs.NArg() > 0 {
		return "", fmt.Errorf("%w %q: it is neither a flag nor a subcommand", errUnexpectedArgument, fs.Arg(0))
	}

	return configFile, nil
}

func run(ctx context.Context, cfg *config) error {
	// Initialize observability before anything else so the runtime logs through the OpenTelemetry-bridged logger and traces/metrics are exported
	obs, err := initObservability(ctx, cfg)
	if err != nil {
		return err
	}
	log := obs.log

	// Register telemetry shutdown first so later resource defers run while exporters are still active
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), observabilityShutdownTimeout)
		defer shutdownCancel()

		shutdownErr := servicerunner.
			NewServiceRunner(obs.shutdownServices()...).
			Run(shutdownCtx)
		if shutdownErr != nil {
			log.Error("Error flushing telemetry on shutdown", slog.Any("error", shutdownErr))
		}
	}()

	// Resolve durations, falling back to sensible defaults
	healthCheckDeadline := timeutils.ParseDurationDefault(cfg.HealthCheckDeadline, components.DefaultHostHealthCheckDeadline)
	alarmsLeaseDuration := timeutils.ParseDurationDefault(cfg.AlarmsLeaseDuration, components.DefaultAlarmsLeaseDuration)
	alarmsPollInterval := timeutils.ParseDurationDefault(cfg.AlarmsPollInterval, 1500*time.Millisecond)
	shutdownGracePeriod := timeutils.ParseDurationDefault(cfg.ShutdownGracePeriod, 30*time.Second)
	workloadCertTTL := timeutils.ParseDurationDefault(cfg.WorkloadCertTTL, time.Hour)

	providerCfg := components.ProviderConfig{
		HostHealthCheckDeadline:   healthCheckDeadline,
		AlarmsLeaseDuration:       alarmsLeaseDuration,
		AlarmsFetchAheadInterval:  components.DefaultAlarmsFetchAheadInterval,
		AlarmsFetchAheadBatchSize: components.DefaultAlarmsFetchAheadBatchSize,
		MaxHosts:                  cfg.MaxHosts,
	}

	provider, err := buildProvider(cfg.Provider, providerCfg, log)
	if err != nil {
		return fmt.Errorf("failed to build provider: %w", err)
	}

	// The runtime does not own the provider it is given, so this function closes it once the runtime has drained
	defer func() {
		closeErr := provider.Close()
		if closeErr != nil {
			log.Error("Error closing provider on shutdown", slog.Any("error", closeErr))
		}
	}()

	// Derive the runtime PSKs the cluster CA is built from
	psks, err := cfg.parsePSKs()
	if err != nil {
		return err
	}

	// Select the host bootstrap method
	bootstrapOpt, err := bootstrapOption(cfg.Bootstrap)
	if err != nil {
		return err
	}

	opts := []runtime.RuntimeOption{
		runtime.WithBind(cfg.Bind),
		runtime.WithRuntimePSKs(psks...),
		runtime.WithWorkloadCertTTL(workloadCertTTL),
		bootstrapOpt,
		runtime.WithLogger(log.With("scope", "runtime")),
		runtime.WithMeter(obs.meter),
		runtime.WithHostHealthCheckDeadline(healthCheckDeadline),
		runtime.WithAlarmsPollInterval(alarmsPollInterval),
		runtime.WithShutdownGracePeriod(shutdownGracePeriod),
		runtime.WithForceLegacyCrypto(cfg.ForceLegacyCrypto),
	}
	if cfg.RuntimeID != "" {
		opts = append(opts, runtime.WithRuntimeID(cfg.RuntimeID))
	}
	if cfg.AdvertiseAddress != "" {
		opts = append(opts, runtime.WithAdvertiseAddress(cfg.AdvertiseAddress))
	}

	// Enable the management API when configured
	if cfg.Management.Enabled {
		mgmtCfg, err := cfg.Management.managementServerConfig()
		if err != nil {
			return err
		}

		// The dashboard is served with the management API whenever the binary includes it
		mgmtCfg.Dashboard = dashboard.Files()
		if mgmtCfg.Dashboard == nil {
			log.Warn("This binary was built without the management dashboard, so only the management API is served")
		}

		// The dashboard tells users of an outdated cluster about the latest release, which is fetched now so it's ready when they sign in
		if mgmtCfg.Dashboard != nil && !cfg.Management.DisableUpdateChecks {
			checker := updatecheck.New(updatecheck.Options{
				Logger: log.With("scope", "updatecheck"),
			})
			checker.Start()
			mgmtCfg.LatestRelease = checker.Latest
		}

		opts = append(opts, runtime.WithManagement(mgmtCfg))
	}

	rt, err := runtime.NewRuntime(provider, opts...)
	if err != nil {
		return fmt.Errorf("failed to create runtime: %w", err)
	}

	// Run the runtime
	// This blocks until the context is canceled and the runtime has drained
	runErr := servicerunner.
		NewServiceRunner(rt.Run).
		Run(ctx)

	return runErr
}

// bootstrapOption builds the runtime option for the configured host bootstrap method
func bootstrapOption(cfg bootstrapConfig) (runtime.RuntimeOption, error) {
	switch strings.ToLower(cfg.Method) {
	case "psk":
		if cfg.HostPSK == "" {
			return nil, errors.New("bootstrap.hostPSK is required for PSK bootstrap")
		}
		return runtime.WithHostBootstrapPSK([]byte(cfg.HostPSK)), nil
	case "jwt":
		jcfg := bootstrapauth.JWTConfig{
			Issuer:          cfg.JWT.Issuer,
			Audience:        cfg.JWT.Audience,
			JWKSURL:         cfg.JWT.JWKSURL,
			AllowedSubjects: cfg.JWT.AllowedSubjects,
		}

		if cfg.JWT.StaticJWKS != "" {
			jcfg.StaticJWKS = json.RawMessage(cfg.JWT.StaticJWKS)
		}

		return runtime.WithHostBootstrapJWT(jcfg), nil
	case "":
		return nil, errors.New("bootstrap.method is required (psk or jwt)")
	default:
		return nil, fmt.Errorf("unsupported bootstrap method %q", cfg.Method)
	}
}

// buildProvider constructs the actor provider, inferring the backend from the connection string scheme
// Surrounding whitespace is removed before the connection string is passed to the provider
func buildProvider(cfg providerConfig, providerCfg components.ProviderConfig, log *slog.Logger) (components.ActorProvider, error) {
	connString := strings.TrimSpace(cfg.ConnectionString)
	if connString == "" {
		return nil, errors.New("provider.connectionString is required")
	}

	// Resolve the independent SQL and provider-operation log settings
	queryLog := components.QueryLogConfig{
		Enabled:           cfg.QueryLog.Enabled,
		IncludeParameters: cfg.QueryLog.IncludeParameters,
		SlowThreshold:     cfg.QueryLog.GetSlowThreshold(),
	}
	operationLog := components.OperationLogConfig{
		Enabled:       cfg.OperationLog.Enabled,
		SlowThreshold: cfg.OperationLog.GetSlowThreshold(),
	}

	opts := providerOptionsFromConnectionString(connString, queryLog, operationLog)

	// The factory also wraps the provider so every provider method call is traced
	return providerfactory.New(log, opts, providerCfg)
}

// providerOptionsFromConnectionString selects a provider and preserves the configured connection string for that provider
func providerOptionsFromConnectionString(connString string, queryLog components.QueryLogConfig, operationLog components.OperationLogConfig) components.ProviderOptions {
	connStringLC := strings.ToLower(connString)
	const standalonePrefix = "standalone:"
	if strings.HasPrefix(connStringLC, standalonePrefix) {
		standaloneConnString := connString[len(standalonePrefix):]
		standaloneConnStringLC := connStringLC[len(standalonePrefix):]

		switch {
		// The standalone memory aliases select the same non-durable provider as the unprefixed values
		case standaloneConnStringLC == "memory", strings.HasPrefix(standaloneConnStringLC, "memory://"):
			return standalone.StandaloneMemoryOptions{
				OperationLog: operationLog,
			}

		// A standalone-prefixed Postgres connection uses the single-runtime in-memory provider with PostgreSQL persistence
		case strings.HasPrefix(standaloneConnStringLC, "postgres://"), strings.HasPrefix(standaloneConnStringLC, "postgresql://"):
			return standalone.StandalonePostgresOptions{
				ConnectionString: standaloneConnString,
				QueryLog:         queryLog,
				OperationLog:     operationLog,
			}

		// Every other standalone-prefixed value uses the single-runtime in-memory provider with SQLite persistence
		default:
			return standalone.StandaloneSQLiteOptions{
				ConnectionString: standaloneConnString,
				QueryLog:         queryLog,
				OperationLog:     operationLog,
			}
		}
	}

	switch {
	// Postgres connection strings begin with "postgres://" or "postgresql://"
	case strings.HasPrefix(connStringLC, "postgres://"), strings.HasPrefix(connStringLC, "postgresql://"):
		return postgres.PostgresProviderOptions{
			ConnectionString: connString,
			QueryLog:         queryLog,
			OperationLog:     operationLog,
		}

	// The non-durable in-memory store is selected with the literal "memory" or the "memory://" scheme
	case connStringLC == "memory", strings.HasPrefix(connStringLC, "memory://"):
		return standalone.StandaloneMemoryOptions{
			OperationLog: operationLog,
		}

	// Anything else is treated as a SQLite file path or DSN
	default:
		return sqlite.SQLiteProviderOptions{
			ConnectionString: connString,
			QueryLog:         queryLog,
			OperationLog:     operationLog,
		}
	}
}
