package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	_ "embed"

	postgrestransactions "github.com/italypaleale/go-sql-utils/transactions/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/italypaleale/francis/components"
	comptesting "github.com/italypaleale/francis/components/testing"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/testutil"
)

// Name of the environmental variable containing the connection string to the test database
// Example:
// TEST_POSTGRES_CONNSTRING=postgres://actors:actors@localhost:5432/actors
const connstringEnvVar = "TEST_POSTGRES_CONNSTRING"

//go:embed test-queries/test-setup.sql
var queryTestSetup string

// Uncomment this test to have a test database, including seed data, populated
// It is not removed automatically at the end of the test
func TestPostgresCreateTestDB(t *testing.T) {
	// Comment out to have the schema created for manual testing
	t.SkipNow()

	// Close this database at the end, but do not cleanup the data
	p, testSchema := initTestProvider(t, false)
	t.Log(`Session option query: SET SESSION search_path = "` + testSchema + `", pg_catalog, public`)

	// Seed with the test data
	err := p.Seed(t.Context(), comptesting.GetSpec())
	require.NoError(t, err)
}

func TestPostgresProvider(t *testing.T) {
	// Connect to the test database in a fresh schema that is dropped when the test ends
	p, _ := initTestProvider(t, true)

	// Run the test suites
	suite := comptesting.NewSuite(p)
	t.Run("suite", suite.RunTests)
	t.Run("concurrency suite", suite.RunConcurrencyTests)
}

func TestPostgresTablePrefix(t *testing.T) {
	t.Run("default prefix is francis", func(t *testing.T) {
		// An empty prefix option falls back to the default prefix
		p, testSchema := initTestProvider(t, true)
		assert.Equal(t, "francis_", p.tablePrefix)

		// The tables, views, and stored functions must exist under their prefixed names
		names := schemaObjects(t, p, testSchema)
		assert.Contains(t, names, "francis_hosts")
		assert.Contains(t, names, "francis_alarms")
		assert.Contains(t, names, "francis_terminal_jobs")
		assert.Contains(t, names, "francis_host_active_actor_count")
		assert.Contains(t, names, "francis_metadata")
		assert.Contains(t, names, "francis_fetch_and_lease_upcoming_alarms_v1")
		assert.Contains(t, names, "francis_lookup_allocate_actor_v1")
		assert.Contains(t, names, "francis_set_and_lease_alarm_v1")
		assert.Contains(t, names, "francis_dispatch_and_lease_job_v1")
		// No francis-owned object should exist under its bare, unprefixed name
		assert.NotContains(t, names, "hosts")
		assert.NotContains(t, names, "alarms")
	})

	t.Run("custom prefix", func(t *testing.T) {
		// The provider appends the separator to a custom prefix
		p, testSchema := initTestProviderWithOptions(t, "myapp", "", true)
		assert.Equal(t, "myapp_", p.tablePrefix)

		// The test schema only contains francis objects (plus the freeze_time test helpers), so every francis object must carry the prefix
		names := schemaObjects(t, p, testSchema)
		assert.Contains(t, names, "myapp_hosts")
		assert.Contains(t, names, "myapp_alarms")
		assert.Contains(t, names, "myapp_metadata")
		assert.Contains(t, names, "myapp_fetch_and_lease_upcoming_alarms_v1")
		assert.Contains(t, names, "myapp_set_and_lease_alarm_v1")
		assert.Contains(t, names, "myapp_dispatch_and_lease_job_v1")
	})

	t.Run("custom prefix is functional end-to-end", func(t *testing.T) {
		p, _ := initTestProviderWithOptions(t, "myapp", "", true)

		// Register a host, then read it back through the regular API (which exercises the prefixed stored functions)
		hostRes, err := p.RegisterHost(t.Context(), components.RegisterHostReq{
			Address: "10.0.0.1:8080",
			ActorTypes: []components.ActorHostType{
				{ActorType: "TestActor", IdleTimeout: 5 * time.Minute},
			},
		})
		require.NoError(t, err)
		require.NotEmpty(t, hostRes.HostID)

		hosts, err := p.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 1)
		assert.Equal(t, "10.0.0.1:8080", hosts[0].Address)

		// Exercise a stored function that was created with the prefix
		lookupRes, err := p.LookupActor(
			t.Context(),
			ref.ActorRef{
				ActorType: "TestActor",
				ActorID:   "actor-1",
			},
			components.LookupActorOpts{},
		)
		require.NoError(t, err)
		assert.Equal(t, hostRes.HostID, lookupRes.HostID)
	})
}

func TestPostgresSchema(t *testing.T) {
	// The provider's objects live in their own schema, which is not on the connection's search_path, so any query that doesn't reference the schema explicitly fails
	// The mixed-case name ensures the schema is always quoted
	dataSchema := generateTestSchemaName(t) + "_Data"
	p, testSchema := initTestProviderWithOptions(t, "", dataSchema, true)
	assert.Equal(t, `"`+dataSchema+`".francis_`, p.tablePrefix)

	t.Run("objects are created in the configured schema", func(t *testing.T) {
		names := schemaObjects(t, p, dataSchema)
		assert.Contains(t, names, "francis_hosts")
		assert.Contains(t, names, "francis_alarms")
		assert.Contains(t, names, "francis_terminal_jobs")
		assert.Contains(t, names, "francis_host_active_actor_count")
		assert.Contains(t, names, "francis_metadata")
		assert.Contains(t, names, "francis_fetch_and_lease_upcoming_alarms_v1")
		assert.Contains(t, names, "francis_lookup_allocate_actor_v1")

		// The connection's own schema only contains the freeze_time test helpers, so an object that lands there has a reference that's missing the schema
		for _, name := range schemaObjects(t, p, testSchema) {
			assert.Falsef(t, strings.HasPrefix(name, "francis_"), "object %q was created in the connection's schema", name)
		}
	})

	// Run the test suites
	suite := comptesting.NewSuite(p)
	t.Run("suite", suite.RunTests)
	t.Run("concurrency suite", suite.RunConcurrencyTests)
}

// schemaObjects returns the names of all tables, views, and functions in a schema
func schemaObjects(t *testing.T, p *PostgresProvider, schema string) []string {
	t.Helper()

	// Read the catalog directly so the check sees every object the migrations created, not just the ones the provider queries
	rows, err := p.db.Query(t.Context(), `
		SELECT table_name FROM information_schema.tables WHERE table_schema = $1
		UNION ALL
		SELECT table_name FROM information_schema.views WHERE table_schema = $1
		UNION ALL
		SELECT routine_name FROM information_schema.routines WHERE routine_schema = $1`,
		schema,
	)
	require.NoError(t, err)
	defer rows.Close()

	// Collect the object names
	var names []string
	for rows.Next() {
		var name string
		err = rows.Scan(&name)
		require.NoError(t, err)
		names = append(names, name)
	}

	err = rows.Err()
	require.NoError(t, err)

	return names
}

func initTestProvider(t *testing.T, cleanup bool) (p *PostgresProvider, testSchema string) {
	return initTestProviderWithOptions(t, "", "", cleanup)
}

// initTestProviderWithOptions creates a provider whose connections have the (randomly-named) test schema on their search_path
// If schema is non-empty, it's created too and the provider is configured to store its objects there
func initTestProviderWithOptions(t *testing.T, tablePrefix string, schema string, cleanup bool) (p *PostgresProvider, testSchema string) {
	connString := os.Getenv(connstringEnvVar)
	if connString == "" {
		t.Skip(`To run these tests, set the env var ` + connstringEnvVar + ` with the connection string for Postgres database. Example: "` + connstringEnvVar + `=postgres://actors:actors@localhost:5432/actors"`)
	}

	// Start the clock in a deliberately non-UTC location (-07:00) so every time.Time produced by the provider carries a non-UTC location
	// Combined with the non-UTC session time zone, this ensures times are normalized to UTC on both the Go side (.UTC()) and the SQL side (AT TIME ZONE 'utc')
	clock := clocktesting.NewFakeClock(
		time.Now().In(time.FixedZone("test-nonutc", -7*60*60)),
	)
	h := comptesting.NewSlogClockHandler(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}), clock)
	log := slog.New(h)

	// Generate a random name for the schema
	testSchema = generateTestSchemaName(t)
	t.Log("Test schema:", testSchema)

	// Connect to the database beforehand so we can create a new schema for the tests
	conn := connectTestDatabase(t, connString, testSchema, cleanup)

	// Create the schema for the provider's objects, if requested
	if schema != "" {
		testutil.PostgresTestSchema(t, conn, schema, cleanup)
	}

	// Configure the provider to use the test connection, whose search_path points at the test schema
	providerOpts := PostgresProviderOptions{
		DB:          conn,
		TablePrefix: tablePrefix,
		Schema:      schema,

		// Disable automated cleanups in this test
		// We will run the cleanups manually
		CleanupInterval: -1,

		clock: clock,
	}
	providerConfig := comptesting.GetProviderConfig()

	// Create the provider
	var err error
	p, err = NewPostgresProvider(log, providerOpts, providerConfig)
	require.NoError(t, err, "Error creating provider")

	// Close the provider when the test ends
	// The provider does not own the connection pool, which is closed by the cleanup registered in connectTestDatabase
	t.Cleanup(func() {
		cleanupErr := p.Close()
		assert.NoError(t, cleanupErr)
	})

	// Set the current frozen time in the database
	err = p.setCurrentFrozenTime()
	require.NoError(t, err, "Error setting current frozen time in the database")

	// Init the provider
	err = p.Init(t.Context())
	require.NoError(t, err, "Error initializing provider")

	// Run the provider in background for side effects
	ctx := testutil.NewContextDoneNotifier(t.Context())
	go func() {
		err = p.Run(ctx)
		if err != nil {
			log.Error("Error running provider", slog.Any("error", err))
		}
	}()

	// Wait for Run to call <-ctx.Done()
	ctx.WaitForDone()

	return p, testSchema
}

func (p *PostgresProvider) CleanupExpired(_ context.Context) error {
	return p.gc.CleanupExpired()
}

func (p *PostgresProvider) Now() time.Time {
	return p.clock.Now()
}

func (p *PostgresProvider) AdvanceClock(d time.Duration) error {
	p.clock.Sleep(d)

	return p.setCurrentFrozenTime()
}

// SetMaxHosts overrides the configured host limit
// This is used by the shared cluster-admission suite
func (p *PostgresProvider) SetMaxHosts(n int) {
	p.cfg.MaxHosts = n
}

func (p *PostgresProvider) setCurrentFrozenTime() error {
	// Freeze the database's now() at the mock clock's time, so times computed in SQL agree with times computed in Go
	queryCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := p.db.Exec(queryCtx,
		`SELECT freeze_time($1, false)`,
		p.clock.Now(),
	)
	if err != nil {
		return fmt.Errorf("error invoking freeze_time: %w", err)
	}
	return nil
}

func (p *PostgresProvider) Seed(ctx context.Context, spec comptesting.Spec) error {
	_, tErr := postgrestransactions.ExecuteInTransaction(ctx, p.log, p.db, p.timeout, func(ctx context.Context, tx pgx.Tx) (z struct{}, err error) {
		// We need to get the current time here because we cannot use "now()" when using CopyFrom
		// However, since time in the database is "frozen" and synced with the mock clock, it should be the same
		// Time columns store UTC values, so seed everything in UTC
		now := p.clock.Now().UTC()

		// Truncate all data
		for _, tbl := range []string{"active_actors", "host_actor_types", "hosts", "consumed_join_tokens", "actor_state", "alarms", "runtimes"} {
			// #nosec G202 -- the only concatenated value is the static table prefix, not user input
			_, err = tx.Exec(ctx, "DELETE FROM "+p.tablePrefix+tbl)
			if err != nil {
				return z, fmt.Errorf("truncate '%s': %w", tbl, err)
			}
		}

		// Reset the cluster feature floor before inserting hosts
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = tx.Exec(ctx, "UPDATE "+p.tablePrefix+"cluster_config SET feature_floor = 0, feature_floor_dirty = false, feature_floor_legacy = false, feature_floor_pending = 0, feature_floor_pending_since = NULL WHERE cluster_config_id = 1")
		if err != nil {
			return z, fmt.Errorf("reset feature floor: %w", err)
		}
		p.floorDirty.Store(false)

		// Hosts
		if len(spec.Hosts) > 0 {
			rows := make([][]any, len(spec.Hosts))
			for i, h := range spec.Hosts {
				var level *int
				if h.FeatureLevel > 0 {
					v := int(h.FeatureLevel)
					level = &v
				}
				rows[i] = []any{
					h.HostID,
					h.Address,
					now.Add(-1 * h.LastHealthAgo),
					level,
				}
			}
			_, err = tx.CopyFrom(
				ctx,
				p.tableIdentifier("hosts"),
				[]string{"host_id", "host_address", "host_last_health_check", "host_feature_level"},
				pgx.CopyFromRows(rows),
			)
			if err != nil {
				return z, fmt.Errorf("copy hosts: %w", err)
			}
		}

		// Host actor types
		if len(spec.HostActorTypes) > 0 {
			rows := make([][]any, len(spec.HostActorTypes))
			for i, hat := range spec.HostActorTypes {
				rows[i] = []any{
					hat.HostID,
					hat.ActorType,
					hat.ActorIdleTimeout,
					hat.ActorConcurrencyLimit,
				}
			}
			_, err = tx.CopyFrom(
				ctx,
				p.tableIdentifier("host_actor_types"),
				[]string{"host_id", "actor_type", "actor_idle_timeout", "actor_concurrency_limit"},
				pgx.CopyFromRows(rows),
			)
			if err != nil {
				return z, fmt.Errorf("copy host actor types: %w", err)
			}
		}

		// Active actors
		if len(spec.ActiveActors) > 0 {
			rows := make([][]any, len(spec.ActiveActors))
			for i, aa := range spec.ActiveActors {
				rows[i] = []any{
					aa.ActorType,
					aa.ActorID,
					aa.HostID,
					aa.ActorIdleTimeout,
					now.Add(-1 * aa.ActivationAgo),
				}
			}
			_, err = tx.CopyFrom(
				ctx,
				p.tableIdentifier("active_actors"),
				[]string{"actor_type", "actor_id", "host_id", "actor_idle_timeout", "actor_activation"},
				pgx.CopyFromRows(rows),
			)
			if err != nil {
				return z, fmt.Errorf("copy active actors: %w", err)
			}
		}

		// Alarms
		if len(spec.Alarms) > 0 {
			rows := make([][]any, len(spec.Alarms))
			for i, a := range spec.Alarms {
				var (
					ttl      *time.Time
					interval *string
				)
				if a.Interval != "" {
					interval = &a.Interval
				}
				if a.TTL > 0 {
					ttl = new(now.Add(a.TTL))
				}

				var (
					leaseID  *string
					leaseExp *time.Time
				)
				if a.LeaseTTL != nil {
					leaseExp = new(now.Add(*a.LeaseTTL))
					leaseID = new(uuid.NewV4().String())
				}

				rows[i] = []any{
					a.AlarmID, a.ActorType, a.ActorID, a.Name, now.Add(a.DueIn),
					interval, ttl, a.Data,
					leaseID, leaseExp,
				}
			}
			_, err = tx.CopyFrom(
				ctx,
				p.tableIdentifier("alarms"),
				[]string{
					"alarm_id", "actor_type", "actor_id", "alarm_name", "alarm_due_time",
					"alarm_interval", "alarm_ttl_time", "alarm_data",
					"alarm_lease_id", "alarm_lease_expiration_time",
				},
				pgx.CopyFromRows(rows),
			)
			if err != nil {
				return z, fmt.Errorf("copy alarms: %w", err)
			}
		}

		return z, nil
	})

	return tErr
}

func (p *PostgresProvider) GetAllActorState(ctx context.Context) (comptesting.ActorStateSpecCollection, error) {
	// Load every state row, including expired ones, so the suite can assert on exactly what is stored
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := p.db.Query(ctx, "SELECT actor_type, actor_id, actor_state_data FROM "+p.tablePrefix+"actor_state")
	if err != nil {
		return nil, fmt.Errorf("select actor_state: %w", err)
	}
	defer rows.Close()

	// Convert the rows into the suite's spec type
	res := make(comptesting.ActorStateSpecCollection, 0)
	for rows.Next() {
		var r comptesting.ActorStateSpec
		err = rows.Scan(&r.ActorType, &r.ActorID, &r.Data)
		if err != nil {
			return nil, fmt.Errorf("reading actor_state row: %w", err)
		}
		res = append(res, r)
	}

	return res, nil
}

func (p *PostgresProvider) GetAllHosts(ctx context.Context) (comptesting.Spec, error) {
	return postgrestransactions.ExecuteInTransaction(ctx, p.log, p.db, p.timeout, func(ctx context.Context, tx pgx.Tx) (res comptesting.Spec, err error) {
		// Load all hosts
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		rows, err := tx.Query(ctx, "SELECT host_id, host_address, (now() AT TIME ZONE 'utc') - host_last_health_check FROM "+p.tablePrefix+"hosts")
		if err != nil {
			return res, fmt.Errorf("select hosts: %w", err)
		}

		res.Hosts = make([]comptesting.HostSpec, 0)
		for rows.Next() {
			var r comptesting.HostSpec
			err = rows.Scan(&r.HostID, &r.Address, &r.LastHealthAgo)
			if err != nil {
				return res, fmt.Errorf("reading host row: %w", err)
			}
			res.Hosts = append(res.Hosts, r)
		}
		rows.Close()

		// Load all actor types
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		rows, err = tx.Query(ctx, "SELECT host_id, actor_type, actor_idle_timeout, actor_concurrency_limit FROM "+p.tablePrefix+"host_actor_types")
		if err != nil {
			return res, fmt.Errorf("select host_actor_types: %w", err)
		}

		res.HostActorTypes = make([]comptesting.HostActorTypeSpec, 0)
		for rows.Next() {
			var r comptesting.HostActorTypeSpec
			err = rows.Scan(&r.HostID, &r.ActorType, &r.ActorIdleTimeout, &r.ActorConcurrencyLimit)
			if err != nil {
				return res, fmt.Errorf("reading host_actor_types row: %w", err)
			}
			res.HostActorTypes = append(res.HostActorTypes, r)
		}
		rows.Close()

		// Load all active actors
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		rows, err = tx.Query(ctx, "SELECT actor_type, actor_id, host_id, actor_idle_timeout, (now() AT TIME ZONE 'utc') - actor_activation FROM "+p.tablePrefix+"active_actors")
		if err != nil {
			return res, fmt.Errorf("select active_actors: %w", err)
		}

		res.ActiveActors = make([]comptesting.ActiveActorSpec, 0)
		for rows.Next() {
			var r comptesting.ActiveActorSpec
			err = rows.Scan(&r.ActorType, &r.ActorID, &r.HostID, &r.ActorIdleTimeout, &r.ActivationAgo)
			if err != nil {
				return res, fmt.Errorf("reading active_actors row: %w", err)
			}
			res.ActiveActors = append(res.ActiveActors, r)
		}
		rows.Close()

		// Load all alarms
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		rows, err = tx.Query(ctx, "SELECT alarm_id, actor_type, actor_id, alarm_name, alarm_due_time - (now() AT TIME ZONE 'utc'), alarm_interval, alarm_ttl_time, alarm_data, alarm_lease_id, alarm_lease_expiration_time FROM "+p.tablePrefix+"alarms")
		if err != nil {
			return res, fmt.Errorf("select alarms: %w", err)
		}

		res.Alarms = make([]comptesting.AlarmSpec, 0)
		for rows.Next() {
			var (
				r        comptesting.AlarmSpec
				interval *string
				ttl      *time.Duration
			)
			err = rows.Scan(&r.AlarmID, &r.ActorType, &r.ActorID, &r.Name, &r.DueIn, &interval, &ttl, &r.Data, &r.LeaseID, &r.LeaseExp)
			if err != nil {
				return res, fmt.Errorf("reading alarms row: %w", err)
			}
			if interval != nil {
				r.Interval = *interval
			}
			if ttl != nil {
				r.TTL = *ttl
			}
			res.Alarms = append(res.Alarms, r)
		}
		rows.Close()

		return res, nil
	})
}

func TestHostGarbageCollection(t *testing.T) {
	p, _ := initTestProvider(t, true)

	t.Run("garbage collector removes expired hosts", func(t *testing.T) {
		// Register multiple hosts at different times
		host1Req := components.RegisterHostReq{
			Address: "192.168.1.1:8080",
			ActorTypes: []components.ActorHostType{
				{ActorType: "TestActor1", IdleTimeout: 5 * time.Minute, ConcurrencyLimit: 5},
			},
		}
		host1Res, err := p.RegisterHost(t.Context(), host1Req)
		require.NoError(t, err)

		// Advance clock by 30 seconds
		_ = p.AdvanceClock(30 * time.Second) //nolint:errcheck

		host2Req := components.RegisterHostReq{
			Address: "192.168.1.2:8080",
			ActorTypes: []components.ActorHostType{
				{ActorType: "TestActor2", IdleTimeout: 5 * time.Minute, ConcurrencyLimit: 3},
			},
		}
		host2Res, err := p.RegisterHost(t.Context(), host2Req)
		require.NoError(t, err)

		// Advance clock by another 20 seconds (so host3 is 20s after host2)
		_ = p.AdvanceClock(20 * time.Second) //nolint:errcheck

		host3Req := components.RegisterHostReq{
			Address: "192.168.1.3:8080",
			ActorTypes: []components.ActorHostType{
				{ActorType: "TestActor3", IdleTimeout: 5 * time.Minute, ConcurrencyLimit: 2},
			},
		}
		host3Res, err := p.RegisterHost(t.Context(), host3Req)
		require.NoError(t, err)

		// Verify all hosts are initially present
		spec, err := p.GetAllHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, spec.Hosts, 3, "All hosts should be present initially")
		require.Len(t, spec.HostActorTypes, 3, "All host actor types should be present initially")

		// Advance clock to make only the first host expired (beyond 1 minute health check deadline)
		// Current state: Host1 at 50s, Host2 at 20s, Host3 at 0s
		// Advance by 15 seconds: Host1 at 65s (expired), Host2 at 35s (healthy), Host3 at 15s (healthy)
		_ = p.AdvanceClock(15 * time.Second) //nolint:errcheck

		// Run garbage collection
		err = p.CleanupExpired(t.Context())
		require.NoError(t, err)

		// Verify only host1 and its actor types are removed
		spec, err = p.GetAllHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, spec.Hosts, 2, "Only expired host should be removed")
		require.Len(t, spec.HostActorTypes, 2, "Expired host's actor types should be removed")

		// Verify the correct hosts remain (host2 and host3)
		hostIDs := make([]string, len(spec.Hosts))
		for i, host := range spec.Hosts {
			hostIDs[i] = host.HostID
		}
		assert.Contains(t, hostIDs, host2Res.HostID, "Host2 should still be present")
		assert.Contains(t, hostIDs, host3Res.HostID, "Host3 should still be present")
		assert.NotContains(t, hostIDs, host1Res.HostID, "Host1 should be removed")

		// Verify the correct actor types remain
		actorTypes := make([]string, len(spec.HostActorTypes))
		for i, hat := range spec.HostActorTypes {
			actorTypes[i] = hat.ActorType
		}
		assert.Contains(t, actorTypes, "TestActor2", "TestActor2 should still be present")
		assert.Contains(t, actorTypes, "TestActor3", "TestActor3 should still be present")
		assert.NotContains(t, actorTypes, "TestActor1", "TestActor1 should be removed")

		// Advance clock to make host2 also expired
		// Current state: Host2 at 35s, Host3 at 15s
		// Advance by 30 seconds: Host2 at 65s (expired), Host3 at 45s (healthy)
		_ = p.AdvanceClock(30 * time.Second) //nolint:errcheck

		// Run garbage collection again
		err = p.CleanupExpired(t.Context())
		require.NoError(t, err)

		// Verify only host3 remains
		spec, err = p.GetAllHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, spec.Hosts, 1, "Only one host should remain")
		require.Len(t, spec.HostActorTypes, 1, "Only one host actor type should remain")

		// Verify host3 is the remaining one
		assert.Equal(t, host3Res.HostID, spec.Hosts[0].HostID, "Host3 should be the remaining host")
		assert.Equal(t, "TestActor3", spec.HostActorTypes[0].ActorType, "TestActor3 should be the remaining actor type")

		// Advance clock to make all hosts expired
		// Current state: Host3 at 45s
		// Advance by 20 seconds: Host3 at 65s (expired)
		_ = p.AdvanceClock(20 * time.Second) //nolint:errcheck

		// Run garbage collection one more time
		err = p.CleanupExpired(t.Context())
		require.NoError(t, err)

		// Verify all hosts are removed
		spec, err = p.GetAllHosts(t.Context())
		require.NoError(t, err)
		assert.Empty(t, spec.Hosts, "All hosts should be removed")
		assert.Empty(t, spec.HostActorTypes, "All host actor types should be removed")
	})
}

// TestPostgresTimestampsStoredAsUTC guards the invariant that every time value is stored as a UTC timestamp, independent of the server/session time zone
// The test connections are deliberately pinned to a non-UTC session time zone (see connectTestDatabase) and the clock runs in a non-UTC location (see initTestProviderWithOptions), so any time-zone-dependent handling would be caught here
func TestPostgresTimestampsStoredAsUTC(t *testing.T) {
	p, testSchema := initTestProvider(t, true)

	t.Run("no timestamptz columns exist", func(t *testing.T) {
		// Every time column must be "timestamp without time zone" so its value is a UTC wall clock
		// A timestamptz column would be rendered or interpreted in the session time zone, which we forbid
		rows, err := p.db.Query(t.Context(), `
			SELECT table_name, column_name
			FROM information_schema.columns
			WHERE table_schema = $1 AND data_type = 'timestamp with time zone'
			ORDER BY table_name, column_name`,
			testSchema,
		)
		require.NoError(t, err)
		defer rows.Close()

		var offenders []string
		for rows.Next() {
			var tbl, col string
			err = rows.Scan(&tbl, &col)
			require.NoError(t, err)
			offenders = append(offenders, tbl+"."+col)
		}
		err = rows.Err()
		require.NoError(t, err)
		assert.Empty(t, offenders, "these columns use timestamptz but must use timestamp (UTC)")
	})

	t.Run("times are stored as UTC regardless of time zone", func(t *testing.T) {
		// A due time expressed in a non-UTC zone (+05:30), whose UTC wall clock is 2026-03-15T07:00:45.123456
		loc := time.FixedZone("plus0530", 5*60*60+30*60)
		dueTime := time.Date(2026, 3, 15, 12, 30, 45, 123456000, loc)

		aRef := ref.AlarmRef{
			ActorType: "TestActor",
			ActorID:   "utc-actor",
			Name:      "utc-alarm",
		}
		_, err := p.SetAlarm(t.Context(), aRef, components.SetAlarmReq{
			DueTime: dueTime,
		})
		require.NoError(t, err)

		// Read back through the API: the same instant must come back, returned in UTC
		got, err := p.GetAlarm(t.Context(), aRef)
		require.NoError(t, err)
		assert.True(t, got.DueTime.Equal(dueTime), "instant must be preserved (got %s, want %s)", got.DueTime, dueTime)
		assert.Equal(t, time.UTC, got.DueTime.Location(), "times must be returned in UTC")

		// Read the raw stored value rendered without any time-zone conversion
		// For a timestamp column this is the stored value, which must equal the UTC wall clock even though the session is +05:30
		var stored string
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		err = p.db.QueryRow(t.Context(),
			`SELECT to_char(alarm_due_time, 'YYYY-MM-DD"T"HH24:MI:SS.US') FROM `+p.tablePrefix+`alarms
			WHERE actor_type = $1 AND actor_id = $2 AND alarm_name = $3`,
			aRef.ActorType, aRef.ActorID, aRef.Name,
		).Scan(&stored)
		require.NoError(t, err)
		assert.Equal(t, dueTime.UTC().Format("2006-01-02T15:04:05.000000"), stored)
	})
}

func generateTestSchemaName(t *testing.T) string {
	t.Helper()

	testSchemaB := make([]byte, 5)
	_, err := io.ReadFull(rand.Reader, testSchemaB)
	require.NoError(t, err)
	return "test_" + hex.EncodeToString(testSchemaB)
}

func connectTestDatabase(t *testing.T, connString string, testSchema string, cleanup bool) *pgxpool.Pool {
	t.Helper()

	conn := testutil.PostgresTestDB(t, connString, testSchema, cleanup, func(ctx context.Context, c *pgx.Conn) error {
		// Pin every test connection to a deliberately non-UTC session time zone (+05:30, no DST)
		// All times must be stored and handled as UTC regardless of the server/session time zone, so running the whole suite under a non-UTC session guards against any time-zone-dependent handling
		queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, rErr := c.Exec(queryCtx, `SET SESSION TIME ZONE 'Asia/Kolkata'`)
		if rErr != nil {
			return fmt.Errorf("failed to set session time zone: %w", rErr)
		}

		return nil
	})

	// Execute the test setup queries
	queryCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := conn.Exec(queryCtx, queryTestSetup)
	require.NoError(t, err, "Failed to perform test setup")

	return conn
}

func TestPostgresManagement(t *testing.T) {
	p, testSchema := initTestProvider(t, true)

	// countEvents returns the number of stored workflow events of an actor, reading the table directly so rows hidden by ListWorkflowEvents are counted too
	countEvents := func(t *testing.T, actorType, actorID string) int {
		t.Helper()
		var n int
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		err := p.db.QueryRow(t.Context(),
			`SELECT count(*) FROM `+p.tablePrefix+`workflow_events WHERE actor_type = $1 AND actor_id = $2`,
			actorType, actorID,
		).Scan(&n)
		require.NoError(t, err)
		return n
	}

	// makeEvents builds events with consecutive sequence numbers starting at from
	makeEvents := func(from, to int64) []components.WorkflowEvent {
		res := make([]components.WorkflowEvent, 0, to-from+1)
		for i := from; i <= to; i++ {
			res = append(res, components.WorkflowEvent{
				Seq:  i,
				Time: p.clock.Now(),
				Kind: fmt.Sprintf("kind-%d", i),
				Data: fmt.Appendf(nil, "data-%d", i),
			})
		}
		return res
	}

	t.Run("migration creates the management objects", func(t *testing.T) {
		names := schemaObjects(t, p, testSchema)
		assert.Contains(t, names, "francis_workflow_events")
		assert.Contains(t, names, "francis_runtimes")
		assert.Contains(t, names, "francis_actor_state_delete_workflow_events_fn")

		// Indexes are not in information_schema, so look up the created label index in pg_indexes
		var indexExists bool
		err := p.db.QueryRow(t.Context(),
			`SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = $1 AND indexname = 'francis_actor_state_wf_created_idx')`,
			testSchema,
		).Scan(&indexExists)
		require.NoError(t, err)
		assert.True(t, indexExists)
	})

	t.Run("events are appended in the same write as the state", func(t *testing.T) {
		aRef := ref.ActorRef{ActorType: "wf-events", ActorID: "append"}

		// The first write stores the first events, and a retry of the same events is ignored
		err := p.SetState(t.Context(), aRef, []byte("s1"), components.SetStateOpts{AppendEvents: makeEvents(1, 3)})
		require.NoError(t, err)
		err = p.SetState(t.Context(), aRef, []byte("s1"), components.SetStateOpts{AppendEvents: makeEvents(2, 4)})
		require.NoError(t, err)
		assert.Equal(t, 4, countEvents(t, aRef.ActorType, aRef.ActorID))

		// The retried event keeps the kind stored first
		res, err := p.ListWorkflowEvents(t.Context(), components.ListWorkflowEventsReq{ActorType: aRef.ActorType, ActorID: aRef.ActorID})
		require.NoError(t, err)
		require.Len(t, res.Events, 4)
		assert.Equal(t, "kind-3", res.Events[2].Kind)
		assert.Equal(t, []byte("data-3"), res.Events[2].Data)

		// A history restarting at sequence number 1 replaces the earlier one
		err = p.SetState(t.Context(), aRef, []byte("s2"), components.SetStateOpts{AppendEvents: makeEvents(1, 2)})
		require.NoError(t, err)
		assert.Equal(t, 2, countEvents(t, aRef.ActorType, aRef.ActorID))
	})

	t.Run("deleting state removes its events through the trigger", func(t *testing.T) {
		keep := ref.ActorRef{ActorType: "wf-events", ActorID: "keep"}
		deleted := ref.ActorRef{ActorType: "wf-events", ActorID: "deleted"}
		expiring1 := ref.ActorRef{ActorType: "wf-events", ActorID: "expiring-1"}
		expiring2 := ref.ActorRef{ActorType: "wf-events", ActorID: "expiring-2"}

		// Store state with events for four actors, two of which expire so garbage collection can remove them together
		err := p.SetState(t.Context(), keep, []byte("k"), components.SetStateOpts{AppendEvents: makeEvents(1, 2)})
		require.NoError(t, err)
		err = p.SetState(t.Context(), deleted, []byte("d"), components.SetStateOpts{AppendEvents: makeEvents(1, 2)})
		require.NoError(t, err)
		err = p.SetState(t.Context(), expiring1, []byte("e"), components.SetStateOpts{TTL: time.Minute, AppendEvents: makeEvents(1, 2)})
		require.NoError(t, err)
		err = p.SetState(t.Context(), expiring2, []byte("e"), components.SetStateOpts{TTL: time.Minute, AppendEvents: makeEvents(1, 3)})
		require.NoError(t, err)

		// An explicit deletion removes only that actor's events
		err = p.DeleteState(t.Context(), deleted)
		require.NoError(t, err)
		assert.Equal(t, 0, countEvents(t, deleted.ActorType, deleted.ActorID))
		assert.Equal(t, 2, countEvents(t, keep.ActorType, keep.ActorID))

		// Once the state expires, its events are hidden even before garbage collection runs
		err = p.AdvanceClock(2 * time.Minute)
		require.NoError(t, err)
		res, err := p.ListWorkflowEvents(t.Context(), components.ListWorkflowEventsReq{ActorType: expiring1.ActorType, ActorID: expiring1.ActorID})
		require.NoError(t, err)
		assert.Empty(t, res.Events)
		assert.Equal(t, 2, countEvents(t, expiring1.ActorType, expiring1.ActorID))

		// Garbage collection deletes several state rows in one statement, and the statement-level trigger removes all of their events
		err = p.CleanupExpired(t.Context())
		require.NoError(t, err)
		assert.Equal(t, 0, countEvents(t, expiring1.ActorType, expiring1.ActorID))
		assert.Equal(t, 0, countEvents(t, expiring2.ActorType, expiring2.ActorID))
		assert.Equal(t, 2, countEvents(t, keep.ActorType, keep.ActorID))
	})

	t.Run("state actor types match prefixes exactly under the database collation", func(t *testing.T) {
		// Some linguistic collations weigh punctuation differently from byte order, so types like these can interleave in index order
		for _, actorType := range []string{"lst.x.a", "lst.xa", "lst.x.b", "lst.xb", "lstx.a", "lst.x"} {
			err := p.SetState(t.Context(), ref.ActorRef{ActorType: actorType, ActorID: "a"}, []byte("v"), components.SetStateOpts{})
			require.NoError(t, err)
		}

		// A type whose only state expired is not listed
		err := p.SetState(t.Context(), ref.ActorRef{ActorType: "lst.x.expired", ActorID: "a"}, []byte("v"), components.SetStateOpts{TTL: time.Second})
		require.NoError(t, err)
		err = p.AdvanceClock(2 * time.Second)
		require.NoError(t, err)

		// A prefix ending in a dot matches only the types nested under it
		types, err := p.ListStateActorTypes(t.Context(), "lst.x.")
		require.NoError(t, err)
		assert.Equal(t, []string{"lst.x.a", "lst.x.b"}, types)

		// Without the trailing dot, the prefix also matches the type itself and siblings that extend its name
		types, err = p.ListStateActorTypes(t.Context(), "lst.x")
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"lst.x", "lst.x.a", "lst.x.b", "lst.xa", "lst.xb"}, types)
	})

	t.Run("expired runtimes are garbage collected", func(t *testing.T) {
		// Register one runtime with a short lease and one with a long lease, then collect garbage once only the short lease has expired
		_, err := p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{RuntimeID: "rt-gc-short", Address: "10.0.0.1:1", TTL: 10 * time.Second})
		require.NoError(t, err)
		_, err = p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{RuntimeID: "rt-gc-long", Address: "10.0.0.2:1", TTL: time.Hour})
		require.NoError(t, err)
		err = p.AdvanceClock(time.Minute)
		require.NoError(t, err)
		err = p.CleanupExpired(t.Context())
		require.NoError(t, err)

		// Read the table directly, since listing through the API would hide an expired row that garbage collection missed
		var ids []string
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		rows, err := p.db.Query(t.Context(), `SELECT runtime_id FROM `+p.tablePrefix+`runtimes WHERE runtime_id LIKE 'rt-gc-%' ORDER BY runtime_id`)
		require.NoError(t, err)
		defer rows.Close()
		for rows.Next() {
			var id string
			err = rows.Scan(&id)
			require.NoError(t, err)
			ids = append(ids, id)
		}
		err = rows.Err()
		require.NoError(t, err)
		assert.Equal(t, []string{"rt-gc-long"}, ids)
	})

	t.Run("host runtime ID and negative retentions are persisted", func(t *testing.T) {
		// Register a host that carries a runtime ID and one negative retention
		res, err := p.RegisterHost(t.Context(), components.RegisterHostReq{
			Address:   "10.1.0.1:8080",
			SessionID: "session-1",
			RuntimeID: "runtime-1",
			ActorTypes: []components.ActorHostType{
				{ActorType: "RetActor", IdleTimeout: time.Minute, CompletedJobRetention: -1 * time.Second, DeadLetteredJobRetention: 36 * time.Hour},
			},
		})
		require.NoError(t, err)

		// Read the stored columns directly to confirm the values round-trip through the interval columns unchanged
		var (
			runtimeID             string
			completedRet, deadRet time.Duration
		)
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		err = p.db.QueryRow(t.Context(),
			`SELECT h.host_runtime_id, hat.actor_completed_job_retention, hat.actor_dead_lettered_job_retention
			FROM `+p.tablePrefix+`hosts AS h
			INNER JOIN `+p.tablePrefix+`host_actor_types AS hat ON hat.host_id = h.host_id
			WHERE h.host_id = $1`,
			res.HostID,
		).Scan(&runtimeID, &completedRet, &deadRet)
		require.NoError(t, err)
		assert.Equal(t, "runtime-1", runtimeID)
		assert.Equal(t, -1*time.Second, completedRet)
		assert.Equal(t, 36*time.Hour, deadRet)
	})

	t.Run("a changed-address reattach does not reserve the address before the cluster lock", func(t *testing.T) {
		res, err := p.RegisterHost(t.Context(), components.RegisterHostReq{Address: "10.2.1.1:8080"})
		require.NoError(t, err)
		// Model a fresh registration's transaction paused after cluster admission and before its unique address insert
		side, err := p.db.Begin(t.Context())
		require.NoError(t, err)
		defer func() { _ = side.Rollback(context.WithoutCancel(t.Context())) }()
		var sidePID int
		err = side.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&sidePID)
		require.NoError(t, err)
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = side.Exec(t.Context(), `SELECT 1 FROM `+p.tablePrefix+`cluster_config WHERE cluster_config_id = 1 FOR UPDATE`)
		require.NoError(t, err)
		reattachErr := make(chan error, 1)
		go func() {
			_, err := p.RegisterHost(t.Context(), components.RegisterHostReq{ExistingHostID: res.HostID, Address: "10.2.1.2:8080"})
			reattachErr <- err
		}()
		assert.EventuallyWithT(t, func(c *assert.CollectT) {
			var blocked int
			err := p.db.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))`, sidePID).Scan(&blocked)
			assert.NoError(c, err)
			assert.Equal(c, 1, blocked)
		}, 10*time.Second, 10*time.Millisecond)

		// The reattach is waiting for the cluster lock, so it must not block this fresh registration's insert
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = side.Exec(t.Context(), `INSERT INTO `+p.tablePrefix+`hosts (host_id, host_address, host_last_health_check) VALUES ($1, $2, now() AT TIME ZONE 'utc')`, uuid.NewV7().String(), "10.2.1.2:8080")
		require.NoError(t, err)
		err = side.Commit(t.Context())
		require.NoError(t, err)
		err = <-reattachErr
		require.ErrorIs(t, err, components.ErrHostAlreadyRegistered)
	})

	t.Run("a drain and a reattach of the same host queued on the cluster row don't deadlock", func(t *testing.T) {
		res, err := p.RegisterHost(t.Context(), components.RegisterHostReq{
			Address:    "10.2.0.1:8080",
			ActorTypes: []components.ActorHostType{{ActorType: "DeadlockActor", IdleTimeout: time.Minute}},
		})
		require.NoError(t, err)
		hostID := res.HostID

		// Hold the cluster_config row from a side transaction, so both operations queue behind it
		side, err := p.db.Begin(t.Context())
		require.NoError(t, err)
		defer func() {
			_ = side.Rollback(context.WithoutCancel(t.Context()))
		}()
		var sidePID int
		err = side.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&sidePID)
		require.NoError(t, err)
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = side.Exec(t.Context(), `SELECT 1 FROM `+p.tablePrefix+`cluster_config WHERE cluster_config_id = 1 FOR UPDATE`)
		require.NoError(t, err)

		// waitForWaiters waits until n backends are blocked by the side transaction, directly or behind another blocked backend
		waitForWaiters := func(n int) {
			t.Helper()
			assert.EventuallyWithT(t, func(c *assert.CollectT) {
				var waiters int
				qErr := p.db.QueryRow(t.Context(),
					`SELECT count(*) FROM pg_stat_activity AS a
					WHERE
						$1 = ANY(pg_blocking_pids(a.pid))
						OR EXISTS (
							SELECT 1 FROM pg_stat_activity AS b
							WHERE b.pid = ANY(pg_blocking_pids(a.pid)) AND $1 = ANY(pg_blocking_pids(b.pid))
						)`,
					sidePID,
				).Scan(&waiters)
				if !assert.NoError(c, qErr) {
					return
				}
				assert.Equal(c, n, waiters)
			}, 10*time.Second, 10*time.Millisecond)
		}

		// Start the reattach first, so it is the first in line for the cluster row once the side transaction ends
		var (
			wg                    sync.WaitGroup
			reattachErr, drainErr error
		)
		wg.Go(func() {
			_, reattachErr = p.RegisterHost(t.Context(), components.RegisterHostReq{
				ExistingHostID: hostID,
				Address:        "10.2.0.1:8080",
				ActorTypes:     []components.ActorHostType{{ActorType: "DeadlockActor", IdleTimeout: time.Minute}},
			})
		})
		waitForWaiters(1)

		// Then the drain, which with locks taken in opposite orders would hold the host row while it waits for the cluster row
		wg.Go(func() {
			_, drainErr = p.MarkHostDraining(t.Context(), components.MarkHostDrainingReq{HostID: hostID, Force: true})
		})
		waitForWaiters(2)

		// Release the cluster row: both operations must complete rather than one of them being aborted as a deadlock victim
		err = side.Commit(t.Context())
		require.NoError(t, err)
		wg.Wait()
		require.NoError(t, reattachErr)
		require.NoError(t, drainErr)
	})
}

// SetFeatureFloor implements comptesting.LegacyReleaseWriter
func (p *PostgresProvider) SetFeatureFloor(ctx context.Context, floor components.FeatureLevel) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := p.db.Exec(ctx, "UPDATE "+p.tablePrefix+"cluster_config SET feature_floor = $1 WHERE cluster_config_id = 1", int(floor))
	return err
}

// InsertLegacyHost implements comptesting.LegacyReleaseWriter
func (p *PostgresProvider) InsertLegacyHost(ctx context.Context, hostID string, address string) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := p.db.Exec(ctx,
		`INSERT INTO `+p.tablePrefix+`hosts (host_id, host_address, host_last_health_check) VALUES ($1, $2, now() AT TIME ZONE 'utc')`,
		hostID, address,
	)
	return mapFeatureLevelError(err)
}

// TouchLegacyHost implements comptesting.LegacyReleaseWriter
func (p *PostgresProvider) TouchLegacyHost(ctx context.Context, hostID string) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := p.db.Exec(ctx,
		`UPDATE `+p.tablePrefix+`hosts SET host_last_health_check = now() AT TIME ZONE 'utc' WHERE host_id = $1`,
		hostID,
	)
	return mapFeatureLevelError(err)
}

// UpsertLegacyRuntime implements comptesting.LegacyReleaseWriter
func (p *PostgresProvider) UpsertLegacyRuntime(ctx context.Context, runtimeID string, address string, ttl time.Duration) error {
	// #nosec G202 -- the only concatenated values are the static table prefix and static expressions, not user input
	_, err := p.db.Exec(ctx,
		`INSERT INTO `+p.tablePrefix+`runtimes (runtime_id, runtime_address, runtime_last_heartbeat, runtime_expires_at)
		VALUES ($1, $2, `+nowMsExpr+`, `+nowMsExpr+` + $3::bigint)
		ON CONFLICT (runtime_id) DO UPDATE SET
			runtime_address = EXCLUDED.runtime_address,
			runtime_last_heartbeat = EXCLUDED.runtime_last_heartbeat,
			runtime_expires_at = EXCLUDED.runtime_expires_at`,
		runtimeID, address, ttl.Milliseconds(),
	)
	return mapFeatureLevelError(err)
}

// DeleteLegacyHost implements comptesting.LegacyReleaseWriter
func (p *PostgresProvider) DeleteLegacyHost(ctx context.Context, hostID string) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := p.db.Exec(ctx, `DELETE FROM `+p.tablePrefix+`hosts WHERE host_id = $1`, hostID)
	return err
}

// DeleteLegacyRuntime implements comptesting.LegacyReleaseWriter
func (p *PostgresProvider) DeleteLegacyRuntime(ctx context.Context, runtimeID string, address string) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := p.db.Exec(ctx, `DELETE FROM `+p.tablePrefix+`runtimes WHERE runtime_id = $1 AND runtime_address = $2`, runtimeID, address)
	return err
}

func TestPostgresFeatureFloorRace(t *testing.T) {
	p, _ := initTestProvider(t, true)

	t.Run("a recompute that waits for a registration counts the registered host", func(t *testing.T) {
		// Every live host is at the PQ level and the floor hasn't been recomputed yet, so it could rise to it
		err := p.Seed(t.Context(), comptesting.Spec{
			Hosts: comptesting.HostSpecCollection{
				{HostID: comptesting.SpecHostH1, Address: "10.3.0.1:8080", FeatureLevel: featurelevels.PQ()},
			},
		})
		require.NoError(t, err)

		// Model a registration of a baseline host paused after it took the cluster lock and inserted its row, before it commits
		side, err := p.db.Begin(t.Context())
		require.NoError(t, err)
		defer func() { _ = side.Rollback(context.WithoutCancel(t.Context())) }()
		var sidePID int
		err = side.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&sidePID)
		require.NoError(t, err)
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = side.Exec(t.Context(), `SELECT 1 FROM `+p.tablePrefix+`cluster_config WHERE cluster_config_id = 1 FOR UPDATE`)
		require.NoError(t, err)
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = side.Exec(t.Context(),
			`INSERT INTO `+p.tablePrefix+`hosts (host_id, host_address, host_last_health_check, host_feature_level) VALUES ($1, $2, now() AT TIME ZONE 'utc', 0)`,
			uuid.NewV7().String(), "10.3.0.2:8080",
		)
		require.NoError(t, err)

		// The recompute doesn't see the uncommitted host yet, so it takes the lock to raise the floor and has to wait
		raised := make(chan components.FeatureLevel, 1)
		raiseErr := make(chan error, 1)
		go func() {
			floor, rErr := p.RaiseFeatureFloor(t.Context())
			raiseErr <- rErr
			raised <- floor
		}()
		assert.EventuallyWithT(t, func(c *assert.CollectT) {
			var blocked int
			qErr := p.db.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))`, sidePID).Scan(&blocked)
			assert.NoError(c, qErr)
			assert.Equal(c, 1, blocked)
		}, 10*time.Second, 10*time.Millisecond)

		// Once the registration commits, the recompute must read the minimum with a fresh snapshot and keep the floor at the baseline
		err = side.Commit(t.Context())
		require.NoError(t, err)
		err = <-raiseErr
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), <-raised)
	})

	t.Run("a registration that waits for a raise is checked against the raised floor", func(t *testing.T) {
		err := p.Seed(t.Context(), comptesting.Spec{})
		require.NoError(t, err)

		// Model a recompute that raised the floor to the TrustPQ level and hasn't committed yet
		side, err := p.db.Begin(t.Context())
		require.NoError(t, err)
		defer func() { _ = side.Rollback(context.WithoutCancel(t.Context())) }()
		var sidePID int
		err = side.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&sidePID)
		require.NoError(t, err)
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = side.Exec(t.Context(), `UPDATE `+p.tablePrefix+`cluster_config SET feature_floor = 1 WHERE cluster_config_id = 1`)
		require.NoError(t, err)

		// A baseline registration queues behind it on the cluster row
		regErr := make(chan error, 1)
		go func() {
			_, rErr := p.RegisterHost(t.Context(), components.RegisterHostReq{Address: "10.3.1.1:8080", FeatureLevel: 0})
			regErr <- rErr
		}()
		assert.EventuallyWithT(t, func(c *assert.CollectT) {
			var blocked int
			qErr := p.db.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))`, sidePID).Scan(&blocked)
			assert.NoError(c, qErr)
			assert.Equal(c, 1, blocked)
		}, 10*time.Second, 10*time.Millisecond)

		err = side.Commit(t.Context())
		require.NoError(t, err)
		err = <-regErr
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
	})

	t.Run("the feature level functions are volatile", func(t *testing.T) {
		// STABLE or IMMUTABLE functions would reuse the caller's snapshot from before waiting on the cluster_config lock
		rows, err := p.db.Query(t.Context(),
			`SELECT proname, provolatile FROM pg_proc WHERE proname IN ($1, $2, $3)`,
			p.namePrefix+"raise_feature_floor_v1", p.namePrefix+"check_feature_level_v1", p.namePrefix+"feature_level_min_v1",
		)
		require.NoError(t, err)
		defer rows.Close()

		found := 0
		for rows.Next() {
			var (
				name       string
				volatility string
			)
			err = rows.Scan(&name, &volatility)
			require.NoError(t, err)
			assert.Equalf(t, "v", volatility, "function %s must be VOLATILE", name)
			found++
		}

		err = rows.Err()
		require.NoError(t, err)
		assert.GreaterOrEqual(t, found, 3)
	})
}

// TestPostgresFetchAlarmsWritesNothingWhenIdle verifies that a poll that finds no alarm to lease does not write
// Every host polls continuously, so a poll that wrote anything would generate write-ahead log on an idle cluster
func TestPostgresFetchAlarmsWritesNothingWhenIdle(t *testing.T) {
	p, _ := initTestProvider(t, true)
	ctx := t.Context()

	// Register a healthy host that serves one actor type
	host, err := p.RegisterHost(ctx, components.RegisterHostReq{
		Address: "192.168.1.1:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "Served", IdleTimeout: 5 * time.Minute},
		},
	})
	require.NoError(t, err)

	// Store an alarm that is not due yet, and a due one of an actor type the host does not serve
	_, err = p.SetAlarm(ctx, ref.NewAlarmRef("Served", "a1", "later"), components.SetAlarmReq{
		DueTime: p.Now().Add(time.Hour),
	})
	require.NoError(t, err)
	_, err = p.SetAlarm(ctx, ref.NewAlarmRef("NotServed", "a1", "due"), components.SetAlarmReq{
		DueTime: p.Now().Add(-time.Minute),
	})
	require.NoError(t, err)

	// Poll inside a transaction, so the transaction can report whether the poll made it write
	tx, err := p.db.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx) //nolint:errcheck

	hostUUIDs, err := hostIDsToUUIDs([]string{host.HostID})
	require.NoError(t, err)
	var leased int
	err = tx.
		QueryRow(ctx,
			`SELECT count(*) FROM `+p.tablePrefix+`fetch_and_lease_upcoming_alarms_v1($1, $2, $3, $4, $5)`,
			hostUUIDs, p.cfg.HostHealthCheckDeadline, p.cfg.AlarmsFetchAheadInterval, p.cfg.AlarmsLeaseDuration, p.cfg.AlarmsFetchAheadBatchSize,
		).
		Scan(&leased)
	require.NoError(t, err)
	assert.Zero(t, leased)

	// Postgres assigns a transaction ID only once the transaction writes, and creating a temporary table writes to the system catalogs
	var wrote bool
	err = tx.QueryRow(ctx, `SELECT pg_current_xact_id_if_assigned() IS NOT NULL`).Scan(&wrote)
	require.NoError(t, err)
	assert.False(t, wrote, "a poll that leased nothing must not write")
}
