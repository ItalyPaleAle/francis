package standalone

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"
	_ "modernc.org/sqlite"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/standalone/internal"
	comptesting "github.com/italypaleale/francis/components/testing"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/testutil"
)

func TestStandaloneMemory(t *testing.T) {
	p := initTestProvider(t)

	// Run the test suites
	suite := comptesting.NewSuite(p)
	t.Run("suite", suite.RunTests)
	t.Run("concurrent dispatch jobs", suite.TestConcurrentDispatchJobs)
}

func TestStandaloneSQLiteBacked(t *testing.T) {
	p := initSQLiteTestProvider(t)

	// Run the test suites
	suite := comptesting.NewSuite(p)
	t.Run("suite", suite.RunTests)
	t.Run("concurrent dispatch jobs", suite.TestConcurrentDispatchJobs)
}

// Name of the environmental variable containing the connection string to the test database
// Example: TEST_STANDALONE_POSTGRES_CONNSTRING=postgres://actors:actors@localhost:5432/actors
const postgresConnstringEnvVar = "TEST_STANDALONE_POSTGRES_CONNSTRING"

func TestStandalonePostgresBacked(t *testing.T) {
	p := initPostgresTestProvider(t)

	// Run the test suites
	suite := comptesting.NewSuite(p)
	t.Run("suite", suite.RunTests)
	t.Run("concurrent dispatch jobs", suite.TestConcurrentDispatchJobs)
}

func TestStandaloneTablePrefix(t *testing.T) {
	t.Run("SQLite", func(t *testing.T) {
		// sqliteTables returns the names of all tables in the database, excluding SQLite's internal objects
		sqliteTables := func(t *testing.T, p *StandaloneSQLiteBacked) []string {
			t.Helper()

			// Read the catalog directly so the check sees every table the migrations created, not just the ones the provider queries
			rows, err := p.db.QueryContext(t.Context(), "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
			require.NoError(t, err)
			defer rows.Close()

			// Collect the table names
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

		t.Run("default prefix is francis", func(t *testing.T) {
			// An empty prefix option falls back to the default prefix
			p := initSQLiteTestProvider(t)
			require.Equal(t, "francis_", p.tablePrefix)

			// The tables must exist under their prefixed names
			names := sqliteTables(t, p)
			require.Contains(t, names, "francis_hosts")
			require.Contains(t, names, "francis_alarms")
			require.Contains(t, names, "francis_terminal_jobs")
			require.Contains(t, names, "francis_metadata")
			// No object should exist under its bare, unprefixed name
			require.NotContains(t, names, "hosts")
			require.NotContains(t, names, "alarms")
		})

		t.Run("custom prefix", func(t *testing.T) {
			// The provider appends the separator to a custom prefix
			p := initSQLiteTestProviderWithPrefix(t, "myapp")
			require.Equal(t, "myapp_", p.tablePrefix)

			// Every table must carry the custom prefix, with nothing left under the default one
			names := sqliteTables(t, p)
			for _, name := range names {
				require.Truef(t, strings.HasPrefix(name, "myapp_"), "table %q is not prefixed", name)
			}
			require.Contains(t, names, "myapp_hosts")
			require.Contains(t, names, "myapp_terminal_jobs")
			require.Contains(t, names, "myapp_metadata")
		})

		t.Run("custom prefix is functional end-to-end", func(t *testing.T) {
			p := initSQLiteTestProviderWithPrefix(t, "myapp")

			// Register a host and read it back through the regular API (which uses the prefixed inline queries)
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
			require.Equal(t, "10.0.0.1:8080", hosts[0].Address)
		})
	})

	t.Run("Postgres", func(t *testing.T) {
		// tableInSchema reports whether a table exists in the connection's current schema (the isolated per-test schema)
		tableInSchema := func(t *testing.T, p *StandalonePostgresBacked, name string) bool {
			t.Helper()
			var exists bool
			err := p.db.
				QueryRow(t.Context(),
					"SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1)",
					name,
				).
				Scan(&exists)
			require.NoError(t, err)
			return exists
		}

		t.Run("default prefix is francis", func(t *testing.T) {
			// An empty prefix option falls back to the default prefix
			p := initPostgresTestProvider(t)
			require.Equal(t, "francis_", p.tablePrefix)

			// The tables must exist under their prefixed names
			require.True(t, tableInSchema(t, p, "francis_hosts"))
			require.True(t, tableInSchema(t, p, "francis_terminal_jobs"))
			require.True(t, tableInSchema(t, p, "francis_metadata"))
			// No object should exist under its bare, unprefixed name
			require.False(t, tableInSchema(t, p, "hosts"))
			require.False(t, tableInSchema(t, p, "alarms"))
		})

		t.Run("custom prefix is functional end-to-end", func(t *testing.T) {
			// The provider appends the separator to a custom prefix, and creates its tables only under the prefixed names
			p := initPostgresTestProviderWithOptions(t, "myapp", "")
			require.Equal(t, "myapp_", p.tablePrefix)

			require.True(t, tableInSchema(t, p, "myapp_hosts"))
			require.False(t, tableInSchema(t, p, "hosts"))

			// Register a host and read it back through the regular API (which uses the prefixed inline queries)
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
			require.Equal(t, "10.0.0.1:8080", hosts[0].Address)
		})
	})
}

func TestStandalonePostgresSchema(t *testing.T) {
	// The provider's tables live in their own schema, which is not on the connection's search_path, so any query that doesn't reference the schema explicitly fails
	// The mixed-case name ensures the schema is always quoted
	dataSchema := generateTestSchemaName(t) + "_Data"
	p := initPostgresTestProviderWithOptions(t, "", dataSchema)
	require.Equal(t, `"`+dataSchema+`".francis_`, p.tablePrefix)

	t.Run("tables are created in the configured schema", func(t *testing.T) {
		// tableInSchema reports whether a table exists in the given schema
		tableInSchema := func(schema string, name string) bool {
			var exists bool
			err := p.db.
				QueryRow(t.Context(),
					"SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)",
					schema, name,
				).
				Scan(&exists)
			require.NoError(t, err)
			return exists
		}

		// The tables are created in the configured schema
		require.True(t, tableInSchema(dataSchema, "francis_hosts"))
		require.True(t, tableInSchema(dataSchema, "francis_terminal_jobs"))
		require.True(t, tableInSchema(dataSchema, "francis_metadata"))

		// Nothing is created in the connection's own schema
		var currentSchema string
		err := p.db.QueryRow(t.Context(), "SELECT current_schema()").Scan(&currentSchema)
		require.NoError(t, err)
		require.False(t, tableInSchema(currentSchema, "francis_hosts"))
		require.False(t, tableInSchema(currentSchema, "francis_metadata"))
	})

	t.Run("persisted data is loaded from the configured schema", func(t *testing.T) {
		// Register a host through the first provider, which persists it to the configured schema
		hostRes, err := p.RegisterHost(t.Context(), components.RegisterHostReq{
			Address: "10.0.0.1:8080",
			ActorTypes: []components.ActorHostType{
				{ActorType: "TestActor", IdleTimeout: 5 * time.Minute},
			},
		})
		require.NoError(t, err)

		// A new provider over the same database and schema loads the persisted host on init
		p2, err := NewStandalonePostgresBacked(slog.New(slog.DiscardHandler), StandalonePostgresOptions{
			DB:     p.db,
			Schema: dataSchema,
		}, comptesting.GetProviderConfig())
		require.NoError(t, err)
		defer p2.Close()

		err = p2.Init(t.Context())
		require.NoError(t, err)

		hosts, err := p2.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 1)
		require.Equal(t, hostRes.HostID, hosts[0].HostID)
	})

	// Run the test suite
	suite := comptesting.NewSuite(p)
	t.Run("suite", suite.RunTests)
}

// TestStandalonePostgresTimestampsStoredAsUTC verifies the Postgres-backed standalone provider persists every time as a UTC timestamp, independent of the server/session time zone
// The test connection is pinned to a non-UTC session time zone and the clock runs in a non-UTC location, so any time-zone-dependent handling would be caught here
func TestStandalonePostgresTimestampsStoredAsUTC(t *testing.T) {
	p := initPostgresTestProvider(t)

	t.Run("no timestamptz columns exist", func(t *testing.T) {
		// Every time column must be "timestamp without time zone" so its value is a UTC wall clock
		// A timestamptz column would be rendered or interpreted in the session time zone, which we forbid
		rows, err := p.db.Query(t.Context(), `
			SELECT table_name, column_name
			FROM information_schema.columns
			WHERE table_schema = current_schema() AND data_type = 'timestamp with time zone'
			ORDER BY table_name, column_name`)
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
		require.Empty(t, offenders, "these columns use timestamptz but must use timestamp (UTC)")
	})

	t.Run("persisted times are stored as UTC regardless of time zone", func(t *testing.T) {
		// A due time expressed in a non-UTC zone (+05:30), whose UTC wall clock is 2026-03-15T07:00:45.123456
		loc := time.FixedZone("plus0530", 5*60*60+30*60)
		dueTime := time.Date(2026, 3, 15, 12, 30, 45, 123456000, loc)

		// Persisting an alarm writes the due time to the DB synchronously (persist-before-apply)
		aRef := ref.AlarmRef{
			ActorType: "TestActor",
			ActorID:   "utc-actor",
			Name:      "utc-alarm",
		}
		_, err := p.SetAlarm(t.Context(), aRef, components.SetAlarmReq{
			DueTime: dueTime,
		})
		require.NoError(t, err)

		// The raw stored value, rendered without any time-zone conversion, must equal the UTC wall clock even though the session is +05:30
		var stored string
		err = p.db.QueryRow(t.Context(),
			`SELECT to_char(alarm_due_time, 'YYYY-MM-DD"T"HH24:MI:SS.US') FROM `+p.tablePrefix+`alarms
			WHERE actor_type = $1 AND actor_id = $2 AND alarm_name = $3`,
			aRef.ActorType, aRef.ActorID, aRef.Name,
		).Scan(&stored)
		require.NoError(t, err)
		require.Equal(t, dueTime.UTC().Format("2006-01-02T15:04:05.000000"), stored)
	})
}

// TestStandaloneSQLiteTimestampsStoredAsUnixMillis verifies the SQLite-backed standalone provider persists every time as an absolute unix-milliseconds instant, which is inherently UTC-correct
func TestStandaloneSQLiteTimestampsStoredAsUnixMillis(t *testing.T) {
	p := initSQLiteTestProvider(t)

	// A due time expressed in a non-UTC zone (+05:30), whose absolute instant is unaffected by the location
	loc := time.FixedZone("plus0530", 5*60*60+30*60)
	dueTime := time.Date(2026, 3, 15, 12, 30, 45, 123000000, loc)

	// Persisting an alarm writes the due time to the DB synchronously (persist-before-apply)
	aRef := ref.AlarmRef{
		ActorType: "TestActor",
		ActorID:   "utc-actor",
		Name:      "utc-alarm",
	}
	_, err := p.SetAlarm(t.Context(), aRef, components.SetAlarmReq{
		DueTime: dueTime,
	})
	require.NoError(t, err)

	// The stored integer must be the absolute unix-milliseconds instant, not a wall-clock-derived value
	var stored int64
	err = p.db.QueryRowContext(t.Context(),
		"SELECT alarm_due_time FROM "+p.tablePrefix+"alarms WHERE actor_type = ? AND actor_id = ? AND alarm_name = ?",
		aRef.ActorType, aRef.ActorID, aRef.Name,
	).Scan(&stored)
	require.NoError(t, err)
	require.Equal(t, dueTime.UnixMilli(), stored, "alarm_due_time must be stored as the absolute unix-milliseconds instant")
}

func initSQLiteTestProvider(t *testing.T) *StandaloneSQLiteBacked {
	return initSQLiteTestProviderWithPrefix(t, "")
}

func initSQLiteTestProviderWithPrefix(t *testing.T, tablePrefix string) *StandaloneSQLiteBacked {
	// Start the clock in a deliberately non-UTC location (-07:00) so every time.Time carries a non-UTC location
	// Times must still be persisted and reloaded as absolute, UTC-correct instants
	clock := clocktesting.NewFakeClock(
		time.Now().In(time.FixedZone("test-nonutc", -7*60*60)),
	)
	h := comptesting.NewSlogClockHandler(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}), clock)
	log := slog.New(h)

	// Open in-memory SQLite database
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err, "Error opening SQLite database")
	db.SetMaxOpenConns(1) // Required for in-memory SQLite
	t.Cleanup(func() {
		db.Close()
	})

	// Enable foreign keys — required by the provider (with MaxOpenConns(1) this applies to the single connection)
	_, err = db.ExecContext(t.Context(), "PRAGMA foreign_keys = ON")
	require.NoError(t, err, "Error enabling foreign keys")

	providerOpts := StandaloneSQLiteOptions{
		DB:          db,
		Clock:       clock,
		TablePrefix: tablePrefix,
	}
	providerConfig := comptesting.GetProviderConfig()

	// Create the provider
	p, err := NewStandaloneSQLiteBacked(log, providerOpts, providerConfig)
	require.NoError(t, err, "Error creating provider")

	// Init the provider
	err = p.Init(t.Context())
	require.NoError(t, err, "Error initializing provider")

	// Run the provider in background
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	go func() {
		_ = p.Run(ctx)
	}()

	// Give a brief moment for Run to start
	time.Sleep(10 * time.Millisecond)

	return p
}

func initPostgresTestProvider(t *testing.T) *StandalonePostgresBacked {
	return initPostgresTestProviderWithOptions(t, "", "")
}

// initPostgresTestProviderWithOptions creates a provider whose connections have the (randomly-named) test schema on their search_path
// If schema is non-empty, it's created too and the provider is configured to store its tables there
func initPostgresTestProviderWithOptions(t *testing.T, tablePrefix string, schema string) *StandalonePostgresBacked {
	connString := os.Getenv(postgresConnstringEnvVar)
	if connString == "" {
		t.Skip(`To run these tests, set the env var ` + postgresConnstringEnvVar + ` with the connection string for Postgres database. Example: "` + postgresConnstringEnvVar + `=postgres://actors:actors@localhost:5432/actors"`)
	}

	// Start the clock in a deliberately non-UTC location (-07:00), combined with the non-UTC session time zone set in connectPostgresTestDatabase, to exercise UTC normalization on both sides
	clock := clocktesting.NewFakeClock(time.Now().In(time.FixedZone("test-nonutc", -7*60*60)))
	h := comptesting.NewSlogClockHandler(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}), clock)
	log := slog.New(h)

	// Generate a random name for the schema
	testSchema := generateTestSchemaName(t)
	t.Log("Test schema:", testSchema)

	// Connect to the database with the test schema
	conn := connectPostgresTestDatabase(t, connString, testSchema)

	// Create the schema for the provider's tables, if requested
	if schema != "" {
		testutil.PostgresTestSchema(t, conn, schema, true)
	}

	providerOpts := StandalonePostgresOptions{
		DB:          conn,
		Clock:       clock,
		TablePrefix: tablePrefix,
		Schema:      schema,
	}
	providerConfig := comptesting.GetProviderConfig()

	// Create the provider
	p, err := NewStandalonePostgresBacked(log, providerOpts, providerConfig)
	require.NoError(t, err, "Error creating provider")

	// Init the provider
	err = p.Init(t.Context())
	require.NoError(t, err, "Error initializing provider")

	// Run the provider in background
	ctx, cancel := context.WithCancel(t.Context())

	go func() {
		_ = p.Run(ctx)
	}()

	// Give a brief moment for Run to start
	time.Sleep(10 * time.Millisecond)

	// Cleanup at the end
	t.Cleanup(cancel)

	return p
}

func generateTestSchemaName(t *testing.T) string {
	t.Helper()

	testSchemaB := make([]byte, 5)
	_, err := io.ReadFull(rand.Reader, testSchemaB)
	require.NoError(t, err)
	return "test_standalone_" + hex.EncodeToString(testSchemaB)
}

func connectPostgresTestDatabase(t *testing.T, connString string, testSchema string) *pgxpool.Pool {
	t.Helper()

	return testutil.PostgresTestDB(t, connString, testSchema, true, func(ctx context.Context, c *pgx.Conn) error {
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
}

func initTestProvider(t *testing.T) *StandaloneMemory {
	// Use a fake clock so tests control the passing of time
	clock := clocktesting.NewFakeClock(time.Now())
	h := comptesting.NewSlogClockHandler(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}), clock)
	log := slog.New(h)

	providerOpts := StandaloneMemoryOptions{
		Clock: clock,
	}
	providerConfig := comptesting.GetProviderConfig()

	// Create the provider
	p, err := NewStandaloneMemory(log, providerOpts, providerConfig)
	require.NoError(t, err, "Error creating provider")

	// Init the provider
	err = p.Init(t.Context())
	require.NoError(t, err, "Error initializing provider")

	// Run the provider in background
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	go func() {
		_ = p.Run(ctx)
	}()

	// Give a brief moment for Run to start
	time.Sleep(10 * time.Millisecond)

	return p
}

func (p *StandaloneMemory) clearData() {
	p.Hosts = make(map[string]*internal.Host)
	p.HostsByAddress = make(map[string]string)
	p.HostActorTypes = make(map[string][]*internal.HostActorType)
	p.ActiveActors = make(map[internal.ActorKey]*internal.ActiveActor)
	p.Alarms = make(map[internal.AlarmKey]*internal.Alarm)
	p.AlarmsByID = make(map[string]*internal.Alarm)
	p.ConsumedJoinTokens = make(map[string]time.Time)
	p.ActorState = make(map[internal.ActorKey]*internal.StateEntry)
}

// Seed seeds the data into the provider
func (p *StandaloneMemory) Seed(ctx context.Context, spec comptesting.Spec) error {
	p.Mu.Lock()
	defer p.Mu.Unlock()
	// Seed also mutates the state map (via clearData), so it must hold StateMu too, to serialize against the background cleanup loop
	p.StateMu.Lock()
	defer p.StateMu.Unlock()

	now := p.Clock.Now()

	// Clear all data
	p.clearData()
	p.ResetFeatureFloorLocked()

	// Seed hosts
	for _, h := range spec.Hosts {
		host := &internal.Host{
			ID:              h.HostID,
			Address:         h.Address,
			LastHealthCheck: now.Add(-h.LastHealthAgo),
			FeatureLevel:    h.FeatureLevel,
		}
		p.Hosts[h.HostID] = host
		p.HostsByAddress[h.Address] = h.HostID
	}

	// Seed host actor types
	for _, hat := range spec.HostActorTypes {
		if p.HostActorTypes[hat.HostID] == nil {
			p.HostActorTypes[hat.HostID] = make([]*internal.HostActorType, 0)
		}
		p.HostActorTypes[hat.HostID] = append(p.HostActorTypes[hat.HostID], &internal.HostActorType{
			HostID:           hat.HostID,
			ActorType:        hat.ActorType,
			IdleTimeout:      hat.ActorIdleTimeout,
			ConcurrencyLimit: int32(hat.ActorConcurrencyLimit), // #nosec G115
		})
	}

	// Seed active actors
	for _, aa := range spec.ActiveActors {
		key := internal.NewActorKey(aa.ActorType, aa.ActorID)
		p.ActiveActors[key] = &internal.ActiveActor{
			ActorType:   aa.ActorType,
			ActorID:     aa.ActorID,
			HostID:      aa.HostID,
			IdleTimeout: aa.ActorIdleTimeout,
			Activation:  now.Add(-aa.ActivationAgo),
		}
	}

	// Seed alarms
	for _, a := range spec.Alarms {
		key := internal.NewAlarmKey(a.ActorType, a.ActorID, a.Name)
		alm := &internal.Alarm{
			ID:        a.AlarmID,
			ActorType: a.ActorType,
			ActorID:   a.ActorID,
			Name:      a.Name,
			DueTime:   now.Add(a.DueIn),
			Interval:  a.Interval,
			Data:      a.Data,
		}

		if a.TTL > 0 {
			alm.TTL = new(now.Add(a.TTL))
		}

		if a.LeaseTTL != nil {
			leaseExp := now.Add(*a.LeaseTTL)
			alm.LeaseExpiration = &leaseExp
			alm.LeaseID = new(uuid.NewV4().String())
		}

		p.Alarms[key] = alm
		p.AlarmsByID[a.AlarmID] = alm
	}

	return nil
}

// Now returns the current time
func (p *StandaloneMemory) Now() time.Time {
	return p.Clock.Now()
}

// AdvanceClock advances the clock
func (p *StandaloneMemory) AdvanceClock(d time.Duration) error {
	p.Clock.Sleep(d)
	return nil
}

// SetMaxHosts overrides the configured host limit
// This is used by the shared cluster-admission suite
func (p *StandaloneMemory) SetMaxHosts(n int) {
	p.Cfg.MaxHosts = n
}

// GetAllActorState returns all stored actor state
func (p *StandaloneMemory) GetAllActorState(ctx context.Context) (comptesting.ActorStateSpecCollection, error) {
	p.Mu.RLock()
	defer p.Mu.RUnlock()

	result := make(comptesting.ActorStateSpecCollection, 0, len(p.ActorState))
	for key, state := range p.ActorState {
		result = append(result, comptesting.ActorStateSpec{
			ActorType: key.ActorType,
			ActorID:   key.ActorID,
			Data:      state.Data,
		})
	}

	return result, nil
}

// GetAllHosts returns all stored hosts, host actor types, active actors, and alarms
func (p *StandaloneMemory) GetAllHosts(ctx context.Context) (comptesting.Spec, error) {
	p.Mu.RLock()
	defer p.Mu.RUnlock()

	now := p.Clock.Now()
	spec := comptesting.Spec{}

	// Hosts
	spec.Hosts = make([]comptesting.HostSpec, 0, len(p.Hosts))
	for _, h := range p.Hosts {
		spec.Hosts = append(spec.Hosts, comptesting.HostSpec{
			HostID:        h.ID,
			Address:       h.Address,
			LastHealthAgo: now.Sub(h.LastHealthCheck),
		})
	}

	// Host actor types
	spec.HostActorTypes = make([]comptesting.HostActorTypeSpec, 0)
	for hostID, types := range p.HostActorTypes {
		for _, hat := range types {
			spec.HostActorTypes = append(spec.HostActorTypes, comptesting.HostActorTypeSpec{
				HostID:                hostID,
				ActorType:             hat.ActorType,
				ActorIdleTimeout:      hat.IdleTimeout,
				ActorConcurrencyLimit: int(hat.ConcurrencyLimit),
			})
		}
	}

	// Active actors
	spec.ActiveActors = make([]comptesting.ActiveActorSpec, 0, len(p.ActiveActors))
	for _, aa := range p.ActiveActors {
		spec.ActiveActors = append(spec.ActiveActors, comptesting.ActiveActorSpec{
			ActorType:        aa.ActorType,
			ActorID:          aa.ActorID,
			HostID:           aa.HostID,
			ActorIdleTimeout: aa.IdleTimeout,
			ActivationAgo:    now.Sub(aa.Activation),
		})
	}

	// Alarms
	spec.Alarms = make([]comptesting.AlarmSpec, 0, len(p.Alarms))
	for _, a := range p.Alarms {
		as := comptesting.AlarmSpec{
			AlarmID:   a.ID,
			ActorType: a.ActorType,
			ActorID:   a.ActorID,
			Name:      a.Name,
			DueIn:     a.DueTime.Sub(now),
			Interval:  a.Interval,
			Data:      a.Data,
		}

		if a.TTL != nil {
			as.TTL = a.TTL.Sub(now)
		}

		if a.LeaseID != nil {
			as.LeaseID = a.LeaseID
		}

		if a.LeaseExpiration != nil {
			as.LeaseExp = a.LeaseExpiration
		}

		spec.Alarms = append(spec.Alarms, as)
	}

	return spec, nil
}

// Test helper methods for StandaloneSQLiteBacked

func (p *StandaloneSQLiteBacked) clearData() {
	p.Hosts = make(map[string]*internal.Host)
	p.HostsByAddress = make(map[string]string)
	p.HostActorTypes = make(map[string][]*internal.HostActorType)
	p.ActiveActors = make(map[internal.ActorKey]*internal.ActiveActor)
	p.Alarms = make(map[internal.AlarmKey]*internal.Alarm)
	p.AlarmsByID = make(map[string]*internal.Alarm)
	p.ConsumedJoinTokens = make(map[string]time.Time)
	p.ActorState = make(map[internal.ActorKey]*internal.StateEntry)
}

func (p *StandaloneSQLiteBacked) clearDatabase(ctx context.Context) error {
	tables := []string{"alarms", "active_actors", "host_actor_types", "hosts", "consumed_join_tokens", "actor_state", "workflow_events"}
	for _, table := range tables {
		//nolint:gosec
		_, err := p.db.ExecContext(ctx, "DELETE FROM "+p.tablePrefix+table)
		if err != nil {
			return err
		}
	}
	return nil
}

// Seed seeds the data into the provider
func (p *StandaloneSQLiteBacked) Seed(ctx context.Context, spec comptesting.Spec) error {
	p.Mu.Lock()
	defer p.Mu.Unlock()
	// Seed also mutates the state map (via clearData), so it must hold StateMu too, to serialize against the background cleanup loop
	p.StateMu.Lock()
	defer p.StateMu.Unlock()

	now := p.Clock.Now()

	// Clear all data from memory
	p.clearData()
	p.ResetFeatureFloorLocked()

	// Clear all data from database
	err := p.clearDatabase(ctx)
	if err != nil {
		return err
	}

	// Seed hosts
	for _, h := range spec.Hosts {
		host := &internal.Host{
			ID:              h.HostID,
			Address:         h.Address,
			LastHealthCheck: now.Add(-h.LastHealthAgo),
			FeatureLevel:    h.FeatureLevel,
		}
		p.Hosts[h.HostID] = host
		p.HostsByAddress[h.Address] = h.HostID
	}

	// Seed host actor types
	for _, hat := range spec.HostActorTypes {
		if p.HostActorTypes[hat.HostID] == nil {
			p.HostActorTypes[hat.HostID] = make([]*internal.HostActorType, 0)
		}
		p.HostActorTypes[hat.HostID] = append(p.HostActorTypes[hat.HostID], &internal.HostActorType{
			HostID:           hat.HostID,
			ActorType:        hat.ActorType,
			IdleTimeout:      hat.ActorIdleTimeout,
			ConcurrencyLimit: int32(hat.ActorConcurrencyLimit), // #nosec G115
		})
	}

	// Seed active actors
	for _, aa := range spec.ActiveActors {
		key := internal.NewActorKey(aa.ActorType, aa.ActorID)
		p.ActiveActors[key] = &internal.ActiveActor{
			ActorType:   aa.ActorType,
			ActorID:     aa.ActorID,
			HostID:      aa.HostID,
			IdleTimeout: aa.ActorIdleTimeout,
			Activation:  now.Add(-aa.ActivationAgo),
		}
	}

	// Seed alarms
	for _, a := range spec.Alarms {
		key := internal.NewAlarmKey(a.ActorType, a.ActorID, a.Name)
		alm := &internal.Alarm{
			ID:        a.AlarmID,
			ActorType: a.ActorType,
			ActorID:   a.ActorID,
			Name:      a.Name,
			DueTime:   now.Add(a.DueIn),
			Interval:  a.Interval,
			Data:      a.Data,
		}

		if a.TTL > 0 {
			alm.TTL = new(now.Add(a.TTL))
		}

		if a.LeaseTTL != nil {
			leaseExp := now.Add(*a.LeaseTTL)
			alm.LeaseExpiration = &leaseExp
			alm.LeaseID = new(uuid.NewV4().String())
		}

		p.Alarms[key] = alm
		p.AlarmsByID[a.AlarmID] = alm
	}

	return nil
}

// Now returns the current time
func (p *StandaloneSQLiteBacked) Now() time.Time {
	return p.Clock.Now()
}

// AdvanceClock advances the clock
func (p *StandaloneSQLiteBacked) AdvanceClock(d time.Duration) error {
	p.Clock.Sleep(d)
	return nil
}

// SetMaxHosts overrides the configured host limit
// This is used by the shared cluster-admission suite
func (p *StandaloneSQLiteBacked) SetMaxHosts(n int) {
	p.Cfg.MaxHosts = n
}

// GetAllActorState returns all stored actor state
// The data is read from the database, since the provider doesn't keep it in memory
func (p *StandaloneSQLiteBacked) GetAllActorState(ctx context.Context) (comptesting.ActorStateSpecCollection, error) {
	//nolint:gosec
	rows, err := p.db.QueryContext(ctx, "SELECT actor_type, actor_id, actor_state_data FROM "+p.tablePrefix+"actor_state")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(comptesting.ActorStateSpecCollection, 0)
	for rows.Next() {
		var spec comptesting.ActorStateSpec
		err = rows.Scan(&spec.ActorType, &spec.ActorID, &spec.Data)
		if err != nil {
			return nil, err
		}
		result = append(result, spec)
	}

	return result, rows.Err()
}

// GetAllHosts returns all stored hosts, host actor types, active actors, and alarms
func (p *StandaloneSQLiteBacked) GetAllHosts(ctx context.Context) (comptesting.Spec, error) {
	p.Mu.RLock()
	defer p.Mu.RUnlock()

	now := p.Clock.Now()
	spec := comptesting.Spec{}

	// Hosts
	spec.Hosts = make([]comptesting.HostSpec, 0, len(p.Hosts))
	for _, h := range p.Hosts {
		spec.Hosts = append(spec.Hosts, comptesting.HostSpec{
			HostID:        h.ID,
			Address:       h.Address,
			LastHealthAgo: now.Sub(h.LastHealthCheck),
		})
	}

	// Host actor types
	spec.HostActorTypes = make([]comptesting.HostActorTypeSpec, 0)
	for hostID, types := range p.HostActorTypes {
		for _, hat := range types {
			spec.HostActorTypes = append(spec.HostActorTypes, comptesting.HostActorTypeSpec{
				HostID:                hostID,
				ActorType:             hat.ActorType,
				ActorIdleTimeout:      hat.IdleTimeout,
				ActorConcurrencyLimit: int(hat.ConcurrencyLimit),
			})
		}
	}

	// Active actors
	spec.ActiveActors = make([]comptesting.ActiveActorSpec, 0, len(p.ActiveActors))
	for _, aa := range p.ActiveActors {
		spec.ActiveActors = append(spec.ActiveActors, comptesting.ActiveActorSpec{
			ActorType:        aa.ActorType,
			ActorID:          aa.ActorID,
			HostID:           aa.HostID,
			ActorIdleTimeout: aa.IdleTimeout,
			ActivationAgo:    now.Sub(aa.Activation),
		})
	}

	// Alarms
	spec.Alarms = make([]comptesting.AlarmSpec, 0, len(p.Alarms))
	for _, a := range p.Alarms {
		as := comptesting.AlarmSpec{
			AlarmID:   a.ID,
			ActorType: a.ActorType,
			ActorID:   a.ActorID,
			Name:      a.Name,
			DueIn:     a.DueTime.Sub(now),
			Interval:  a.Interval,
			Data:      a.Data,
		}

		if a.TTL != nil {
			as.TTL = a.TTL.Sub(now)
		}

		if a.LeaseID != nil {
			as.LeaseID = a.LeaseID
		}

		if a.LeaseExpiration != nil {
			as.LeaseExp = a.LeaseExpiration
		}

		spec.Alarms = append(spec.Alarms, as)
	}

	return spec, nil
}

// Test helper methods for StandalonePostgresBacked

func (p *StandalonePostgresBacked) clearData() {
	p.Hosts = make(map[string]*internal.Host)
	p.HostsByAddress = make(map[string]string)
	p.HostActorTypes = make(map[string][]*internal.HostActorType)
	p.ActiveActors = make(map[internal.ActorKey]*internal.ActiveActor)
	p.Alarms = make(map[internal.AlarmKey]*internal.Alarm)
	p.AlarmsByID = make(map[string]*internal.Alarm)
	p.ConsumedJoinTokens = make(map[string]time.Time)
	p.ActorState = make(map[internal.ActorKey]*internal.StateEntry)
}

func (p *StandalonePostgresBacked) clearDatabase(ctx context.Context) error {
	tables := []string{"alarms", "active_actors", "host_actor_types", "hosts", "consumed_join_tokens", "actor_state", "workflow_events"}
	for _, table := range tables {
		//nolint:gosec
		_, err := p.db.Exec(ctx, "DELETE FROM "+p.tablePrefix+table)
		if err != nil {
			return err
		}
	}
	return nil
}

// Seed seeds the data into the provider
func (p *StandalonePostgresBacked) Seed(ctx context.Context, spec comptesting.Spec) error {
	p.Mu.Lock()
	defer p.Mu.Unlock()
	// Seed also mutates the state map (via clearData), so it must hold StateMu too, to serialize against the background cleanup loop
	p.StateMu.Lock()
	defer p.StateMu.Unlock()

	now := p.Clock.Now()

	// Clear all data from memory
	p.clearData()
	p.ResetFeatureFloorLocked()

	// Clear all data from database
	err := p.clearDatabase(ctx)
	if err != nil {
		return err
	}

	// Seed hosts
	for _, h := range spec.Hosts {
		host := &internal.Host{
			ID:              h.HostID,
			Address:         h.Address,
			LastHealthCheck: now.Add(-h.LastHealthAgo),
			FeatureLevel:    h.FeatureLevel,
		}
		p.Hosts[h.HostID] = host
		p.HostsByAddress[h.Address] = h.HostID
	}

	// Seed host actor types
	for _, hat := range spec.HostActorTypes {
		if p.HostActorTypes[hat.HostID] == nil {
			p.HostActorTypes[hat.HostID] = make([]*internal.HostActorType, 0)
		}
		p.HostActorTypes[hat.HostID] = append(p.HostActorTypes[hat.HostID], &internal.HostActorType{
			HostID:           hat.HostID,
			ActorType:        hat.ActorType,
			IdleTimeout:      hat.ActorIdleTimeout,
			ConcurrencyLimit: int32(hat.ActorConcurrencyLimit), // #nosec G115
		})
	}

	// Seed active actors
	for _, aa := range spec.ActiveActors {
		key := internal.NewActorKey(aa.ActorType, aa.ActorID)
		p.ActiveActors[key] = &internal.ActiveActor{
			ActorType:   aa.ActorType,
			ActorID:     aa.ActorID,
			HostID:      aa.HostID,
			IdleTimeout: aa.ActorIdleTimeout,
			Activation:  now.Add(-aa.ActivationAgo),
		}
	}

	// Seed alarms
	for _, a := range spec.Alarms {
		key := internal.NewAlarmKey(a.ActorType, a.ActorID, a.Name)
		alm := &internal.Alarm{
			ID:        a.AlarmID,
			ActorType: a.ActorType,
			ActorID:   a.ActorID,
			Name:      a.Name,
			DueTime:   now.Add(a.DueIn),
			Interval:  a.Interval,
			Data:      a.Data,
		}

		if a.TTL > 0 {
			alm.TTL = new(now.Add(a.TTL))
		}

		if a.LeaseTTL != nil {
			leaseExp := now.Add(*a.LeaseTTL)
			alm.LeaseExpiration = &leaseExp
			alm.LeaseID = new(uuid.NewV4().String())
		}

		p.Alarms[key] = alm
		p.AlarmsByID[a.AlarmID] = alm
	}

	return nil
}

// Now returns the current time
func (p *StandalonePostgresBacked) Now() time.Time {
	return p.Clock.Now()
}

// AdvanceClock advances the clock
func (p *StandalonePostgresBacked) AdvanceClock(d time.Duration) error {
	p.Clock.Sleep(d)
	return nil
}

// SetMaxHosts overrides the configured host limit
// This is used by the shared cluster-admission suite
func (p *StandalonePostgresBacked) SetMaxHosts(n int) {
	p.Cfg.MaxHosts = n
}

// GetAllActorState returns all stored actor state
// The data is read from the database, since the provider doesn't keep it in memory
func (p *StandalonePostgresBacked) GetAllActorState(ctx context.Context) (comptesting.ActorStateSpecCollection, error) {
	//nolint:gosec
	rows, err := p.db.Query(ctx, "SELECT actor_type, actor_id, actor_state_data FROM "+p.tablePrefix+"actor_state")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(comptesting.ActorStateSpecCollection, 0)
	for rows.Next() {
		var spec comptesting.ActorStateSpec
		err = rows.Scan(&spec.ActorType, &spec.ActorID, &spec.Data)
		if err != nil {
			return nil, err
		}
		result = append(result, spec)
	}

	return result, rows.Err()
}

// GetAllHosts returns all stored hosts, host actor types, active actors, and alarms
func (p *StandalonePostgresBacked) GetAllHosts(ctx context.Context) (comptesting.Spec, error) {
	p.Mu.RLock()
	defer p.Mu.RUnlock()

	now := p.Clock.Now()
	spec := comptesting.Spec{}

	// Hosts
	spec.Hosts = make([]comptesting.HostSpec, 0, len(p.Hosts))
	for _, h := range p.Hosts {
		spec.Hosts = append(spec.Hosts, comptesting.HostSpec{
			HostID:        h.ID,
			Address:       h.Address,
			LastHealthAgo: now.Sub(h.LastHealthCheck),
		})
	}

	// Host actor types
	spec.HostActorTypes = make([]comptesting.HostActorTypeSpec, 0)
	for hostID, types := range p.HostActorTypes {
		for _, hat := range types {
			spec.HostActorTypes = append(spec.HostActorTypes, comptesting.HostActorTypeSpec{
				HostID:                hostID,
				ActorType:             hat.ActorType,
				ActorIdleTimeout:      hat.IdleTimeout,
				ActorConcurrencyLimit: int(hat.ConcurrencyLimit),
			})
		}
	}

	// Active actors
	spec.ActiveActors = make([]comptesting.ActiveActorSpec, 0, len(p.ActiveActors))
	for _, aa := range p.ActiveActors {
		spec.ActiveActors = append(spec.ActiveActors, comptesting.ActiveActorSpec{
			ActorType:        aa.ActorType,
			ActorID:          aa.ActorID,
			HostID:           aa.HostID,
			ActorIdleTimeout: aa.IdleTimeout,
			ActivationAgo:    now.Sub(aa.Activation),
		})
	}

	// Alarms
	spec.Alarms = make([]comptesting.AlarmSpec, 0, len(p.Alarms))
	for _, a := range p.Alarms {
		as := comptesting.AlarmSpec{
			AlarmID:   a.ID,
			ActorType: a.ActorType,
			ActorID:   a.ActorID,
			Name:      a.Name,
			DueIn:     a.DueTime.Sub(now),
			Interval:  a.Interval,
			Data:      a.Data,
		}

		if a.TTL != nil {
			as.TTL = a.TTL.Sub(now)
		}

		if a.LeaseID != nil {
			as.LeaseID = a.LeaseID
		}

		if a.LeaseExpiration != nil {
			as.LeaseExp = a.LeaseExpiration
		}

		spec.Alarms = append(spec.Alarms, as)
	}

	return spec, nil
}

// MockPersistHook is a mock implementation of internal.PersistHook that captures each call to PersistChanges for later verification
type MockPersistHook struct {
	Calls   []*internal.Changes
	mu      sync.Mutex
	ErrFunc func() error // Optional function to return errors
}

func (m *MockPersistHook) PersistChanges(ctx context.Context, changes *internal.Changes) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Deep copy the changes since they're pooled and reused
	m.Calls = append(m.Calls, changes.Clone())

	if m.ErrFunc != nil {
		return m.ErrFunc()
	}
	return nil
}

// Reset clears all recorded calls
func (m *MockPersistHook) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Calls = nil
}

// GetCalls returns a copy of the recorded calls
func (m *MockPersistHook) GetCalls() []*internal.Changes {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.Calls
}

// initProviderWithMockHook creates a test provider with a MockPersistHook
func initProviderWithMockHook(t *testing.T) (*internal.Provider, *MockPersistHook) {
	// Use a fake clock so tests control the passing of time
	clock := clocktesting.NewFakeClock(time.Now())
	h := comptesting.NewSlogClockHandler(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}), clock)
	log := slog.New(h)

	// Create the provider with the mock hook, so tests can inspect the changes each operation persists
	mock := &MockPersistHook{}

	providerConfig := comptesting.GetProviderConfig()
	providerOpts := internal.ProviderOptions{
		Clock:           clock,
		CleanupInterval: -1, // Disable automatic cleanup
		PersistHook:     mock,
	}

	p, err := internal.NewProvider(log, providerOpts, providerConfig)
	require.NoError(t, err, "Error creating provider")

	// Init the provider
	err = p.Init(t.Context())
	require.NoError(t, err, "Error initializing provider")

	return p, mock
}

func TestPersistHook_RegisterHost(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host with actor types
	req := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute, ConcurrencyLimit: 10},
			{ActorType: "otheractor", IdleTimeout: 2 * time.Minute, ConcurrencyLimit: 5},
		},
	}

	res, err := p.RegisterHost(t.Context(), req)
	require.NoError(t, err)
	require.NotEmpty(t, res.HostID)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify Hosts.Set
	require.Len(t, changes.Hosts.Set, 1, "Expected 1 host to be set")
	require.Equal(t, res.HostID, changes.Hosts.Set[0].Key)
	require.Equal(t, "localhost:8080", changes.Hosts.Set[0].Value.Address)

	// Verify HostActorTypes.Set
	require.Len(t, changes.HostActorTypes.Set, 2, "Expected 2 actor types to be set")
	actorTypes := make(map[string]*internal.HostActorType)
	for _, hat := range changes.HostActorTypes.Set {
		actorTypes[hat.ActorType] = hat
	}
	require.Contains(t, actorTypes, "myactor")
	require.Contains(t, actorTypes, "otheractor")
	require.Equal(t, time.Minute, actorTypes["myactor"].IdleTimeout)
	require.Equal(t, int32(10), actorTypes["myactor"].ConcurrencyLimit)
}

func TestPersistHook_UpdateActorHost(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// First register a host
	req := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	res, err := p.RegisterHost(t.Context(), req)
	require.NoError(t, err)

	mock.Reset()

	// Update the host with new actor types
	updateReq := components.UpdateActorHostReq{
		UpdateLastHealthCheck: true,
		ActorTypes: []components.ActorHostType{
			{ActorType: "newactor", IdleTimeout: 5 * time.Minute, ConcurrencyLimit: 20},
		},
	}

	_, err = p.UpdateActorHost(t.Context(), res.HostID, updateReq)
	require.NoError(t, err)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify Hosts.Set (health check update)
	require.Len(t, changes.Hosts.Set, 1, "Expected 1 host to be set for health check update")

	// Verify HostActorTypes.Delete (old types removed)
	require.Len(t, changes.HostActorTypes.Delete, 1, "Expected 1 actor type to be deleted")
	require.Equal(t, "myactor", changes.HostActorTypes.Delete[0].ActorType)

	// Verify HostActorTypes.Set (new types added)
	require.Len(t, changes.HostActorTypes.Set, 1, "Expected 1 actor type to be set")
	require.Equal(t, "newactor", changes.HostActorTypes.Set[0].ActorType)
}

func TestPersistHook_UnregisterHost(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host
	req := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	res, err := p.RegisterHost(t.Context(), req)
	require.NoError(t, err)

	// Place an actor on the host
	actorRef := ref.ActorRef{ActorType: "myactor", ActorID: "actor1"}
	_, err = p.LookupActor(t.Context(), actorRef, components.LookupActorOpts{})
	require.NoError(t, err)

	mock.Reset()

	// Unregister the host
	err = p.UnregisterHost(t.Context(), res.HostID, components.UnregisterHostOpts{})
	require.NoError(t, err)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify Hosts.Delete
	require.Len(t, changes.Hosts.Delete, 1, "Expected 1 host to be deleted")
	require.Equal(t, res.HostID, changes.Hosts.Delete[0])

	// Verify HostActorTypes.Delete
	require.Len(t, changes.HostActorTypes.Delete, 1, "Expected 1 actor type to be deleted")
	require.Equal(t, res.HostID, changes.HostActorTypes.Delete[0].HostID)

	// Verify ActiveActors.Delete
	require.Len(t, changes.ActiveActors.Delete, 1, "Expected 1 active actor to be deleted")
	require.Equal(t, "myactor", changes.ActiveActors.Delete[0].ActorType)
	require.Equal(t, "actor1", changes.ActiveActors.Delete[0].ActorID)
}

func TestPersistHook_SetState(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Set state with a TTL
	actorRef := ref.ActorRef{ActorType: "myactor", ActorID: "actor1"}
	data := []byte(`{"key":"value"}`)

	err := p.SetState(t.Context(), actorRef, data, components.SetStateOpts{TTL: time.Hour})
	require.NoError(t, err)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify ActorState.Set
	require.Len(t, changes.ActorState.Set, 1, "Expected 1 state to be set")
	require.Equal(t, "myactor", changes.ActorState.Set[0].Key.ActorType)
	require.Equal(t, "actor1", changes.ActorState.Set[0].Key.ActorID)
	require.Equal(t, data, changes.ActorState.Set[0].Value.Data)
	require.NotNil(t, changes.ActorState.Set[0].Value.Expiration)
}

func TestPersistHook_DeleteState(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	actorRef := ref.ActorRef{ActorType: "myactor", ActorID: "actor1"}

	// First set state
	err := p.SetState(t.Context(), actorRef, []byte("data"), components.SetStateOpts{})
	require.NoError(t, err)

	mock.Reset()

	// Now delete it
	err = p.DeleteState(t.Context(), actorRef)
	require.NoError(t, err)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify ActorState.Delete
	require.Len(t, changes.ActorState.Delete, 1, "Expected 1 state to be deleted")
	require.Equal(t, "myactor", changes.ActorState.Delete[0].ActorType)
	require.Equal(t, "actor1", changes.ActorState.Delete[0].ActorID)
}

func TestPersistHook_SetAlarm(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Set a repeating alarm with data
	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	dueTime := p.Clock.Now().Add(time.Hour)
	req := components.SetAlarmReq{
		DueTime:  dueTime,
		Interval: "@every 1h",
		Data:     []byte("alarm-data"),
	}

	_, err := p.SetAlarm(t.Context(), alarmRef, req)
	require.NoError(t, err)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify Alarms.Set
	require.Len(t, changes.Alarms.Set, 1, "Expected 1 alarm to be set")
	alarm := changes.Alarms.Set[0].Value
	require.Equal(t, "myactor", alarm.ActorType)
	require.Equal(t, "actor1", alarm.ActorID)
	require.Equal(t, "reminder", alarm.Name)
	require.Equal(t, "@every 1h", alarm.Interval)
	require.Equal(t, []byte("alarm-data"), alarm.Data)
}

func TestPersistHook_DeleteAlarm(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	dueTime := p.Clock.Now().Add(time.Hour)

	// First set an alarm
	_, err := p.SetAlarm(t.Context(), alarmRef, components.SetAlarmReq{DueTime: dueTime})
	require.NoError(t, err)

	mock.Reset()

	// Now delete it
	err = p.DeleteAlarm(t.Context(), alarmRef)
	require.NoError(t, err)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify Alarms.Delete
	require.Len(t, changes.Alarms.Delete, 1, "Expected 1 alarm to be deleted")
	require.NotEmpty(t, changes.Alarms.Delete[0])
}

func TestPersistHook_FetchAndLeaseUpcomingAlarms(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host
	hostReq := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	hostRes, err := p.RegisterHost(t.Context(), hostReq)
	require.NoError(t, err)

	// Set an alarm that's due soon
	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	dueTime := p.Clock.Now().Add(5 * time.Second) // Due in 5 seconds (within fetch ahead interval)

	_, err = p.SetAlarm(t.Context(), alarmRef, components.SetAlarmReq{DueTime: dueTime})
	require.NoError(t, err)

	mock.Reset()

	// Fetch and lease upcoming alarms
	leases, err := p.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{
		Hosts: []string{hostRes.HostID},
	})
	require.NoError(t, err)
	require.Len(t, leases, 1)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify Alarms.Set (lease acquisition)
	require.Len(t, changes.Alarms.Set, 1, "Expected 1 alarm to be set with lease")
	require.NotNil(t, changes.Alarms.Set[0].Value.LeaseID)
	require.NotNil(t, changes.Alarms.Set[0].Value.LeaseExpiration)

	// Verify ActiveActors.Set (placement)
	require.Len(t, changes.ActiveActors.Set, 1, "Expected 1 active actor to be set")
	require.Equal(t, "myactor", changes.ActiveActors.Set[0].Value.ActorType)
	require.Equal(t, "actor1", changes.ActiveActors.Set[0].Value.ActorID)
	require.Equal(t, hostRes.HostID, changes.ActiveActors.Set[0].Value.HostID)
}

func TestPersistHook_GetLeasedAlarm_NoChanges(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host and set an alarm
	hostReq := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	hostRes, err := p.RegisterHost(t.Context(), hostReq)
	require.NoError(t, err)

	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	dueTime := p.Clock.Now().Add(5 * time.Second)

	_, err = p.SetAlarm(t.Context(), alarmRef, components.SetAlarmReq{DueTime: dueTime, Data: []byte("test-data")})
	require.NoError(t, err)

	// Fetch and lease
	leases, err := p.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{
		Hosts: []string{hostRes.HostID},
	})
	require.NoError(t, err)
	require.Len(t, leases, 1)

	mock.Reset()

	// Get the leased alarm - this should be read-only
	res, err := p.GetLeasedAlarm(t.Context(), leases[0])
	require.NoError(t, err)
	require.Equal(t, []byte("test-data"), res.Data)

	// Verify NO PersistChanges was called (read-only operation)
	calls := mock.GetCalls()
	require.Empty(t, calls, "Expected no PersistChanges call for read-only operation")
}

func TestPersistHook_RenewAlarmLeases(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host and set an alarm
	hostReq := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	hostRes, err := p.RegisterHost(t.Context(), hostReq)
	require.NoError(t, err)

	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	dueTime := p.Clock.Now().Add(5 * time.Second)

	_, err = p.SetAlarm(t.Context(), alarmRef, components.SetAlarmReq{DueTime: dueTime})
	require.NoError(t, err)

	// Fetch and lease
	leases, err := p.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{
		Hosts: []string{hostRes.HostID},
	})
	require.NoError(t, err)
	require.Len(t, leases, 1)

	mock.Reset()

	// Renew the leases
	res, err := p.RenewAlarmLeases(t.Context(), components.RenewAlarmLeasesReq{
		Hosts:  []string{hostRes.HostID},
		Leases: leases,
	})
	require.NoError(t, err)
	require.Len(t, res.Leases, 1)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify Alarms.Set (lease expiration update)
	require.Len(t, changes.Alarms.Set, 1, "Expected 1 alarm to be updated")
	require.NotNil(t, changes.Alarms.Set[0].Value.LeaseExpiration)
}

func TestPersistHook_ReleaseAlarmLease(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host and set an alarm
	hostReq := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	hostRes, err := p.RegisterHost(t.Context(), hostReq)
	require.NoError(t, err)

	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	dueTime := p.Clock.Now().Add(5 * time.Second)

	_, err = p.SetAlarm(t.Context(), alarmRef, components.SetAlarmReq{DueTime: dueTime})
	require.NoError(t, err)

	// Fetch and lease
	leases, err := p.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{
		Hosts: []string{hostRes.HostID},
	})
	require.NoError(t, err)
	require.Len(t, leases, 1)

	mock.Reset()

	// Release the lease
	err = p.ReleaseAlarmLease(t.Context(), leases[0])
	require.NoError(t, err)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify Alarms.Set (lease cleared)
	require.Len(t, changes.Alarms.Set, 1, "Expected 1 alarm to be updated")
	require.Nil(t, changes.Alarms.Set[0].Value.LeaseID)
	require.Nil(t, changes.Alarms.Set[0].Value.LeaseExpiration)
}

func TestPersistHook_UpdateLeasedAlarm(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host and set an alarm
	hostReq := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	hostRes, err := p.RegisterHost(t.Context(), hostReq)
	require.NoError(t, err)

	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	dueTime := p.Clock.Now().Add(5 * time.Second)

	_, err = p.SetAlarm(t.Context(), alarmRef, components.SetAlarmReq{DueTime: dueTime})
	require.NoError(t, err)

	// Fetch and lease
	leases, err := p.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{
		Hosts: []string{hostRes.HostID},
	})
	require.NoError(t, err)
	require.Len(t, leases, 1)

	mock.Reset()

	// Update the leased alarm
	newDueTime := p.Clock.Now().Add(2 * time.Hour)
	err = p.UpdateLeasedAlarm(t.Context(), leases[0], components.UpdateLeasedAlarmReq{
		DueTime:      newDueTime,
		RefreshLease: true,
	})
	require.NoError(t, err)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify Alarms.Set (due time + lease update)
	require.Len(t, changes.Alarms.Set, 1, "Expected 1 alarm to be updated")
	require.Equal(t, newDueTime, changes.Alarms.Set[0].Value.DueTime)
	require.NotNil(t, changes.Alarms.Set[0].Value.LeaseID)
	require.NotNil(t, changes.Alarms.Set[0].Value.LeaseExpiration)
}

func TestPersistHook_DeleteLeasedAlarm(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host and set an alarm
	hostReq := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	hostRes, err := p.RegisterHost(t.Context(), hostReq)
	require.NoError(t, err)

	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	dueTime := p.Clock.Now().Add(5 * time.Second)

	_, err = p.SetAlarm(t.Context(), alarmRef, components.SetAlarmReq{DueTime: dueTime})
	require.NoError(t, err)

	// Fetch and lease
	leases, err := p.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{
		Hosts: []string{hostRes.HostID},
	})
	require.NoError(t, err)
	require.Len(t, leases, 1)

	mock.Reset()

	// Delete the leased alarm
	err = p.DeleteLeasedAlarm(t.Context(), leases[0])
	require.NoError(t, err)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify Alarms.Delete
	require.Len(t, changes.Alarms.Delete, 1, "Expected 1 alarm to be deleted")
}

func TestPersistHook_LookupActor_NewPlacement(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host
	req := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	hostRes, err := p.RegisterHost(t.Context(), req)
	require.NoError(t, err)

	mock.Reset()

	// Lookup an actor (will create new placement)
	actorRef := ref.ActorRef{ActorType: "myactor", ActorID: "actor1"}
	lookupRes, err := p.LookupActor(t.Context(), actorRef, components.LookupActorOpts{})
	require.NoError(t, err)
	require.Equal(t, hostRes.HostID, lookupRes.HostID)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify ActiveActors.Set
	require.Len(t, changes.ActiveActors.Set, 1, "Expected 1 active actor to be set")
	require.Equal(t, "myactor", changes.ActiveActors.Set[0].Key.ActorType)
	require.Equal(t, "actor1", changes.ActiveActors.Set[0].Key.ActorID)
	require.Equal(t, hostRes.HostID, changes.ActiveActors.Set[0].Value.HostID)
}

func TestPersistHook_LookupActor_ExistingActor(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host
	req := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	hostRes, err := p.RegisterHost(t.Context(), req)
	require.NoError(t, err)

	// First lookup creates the placement
	actorRef := ref.ActorRef{ActorType: "myactor", ActorID: "actor1"}
	_, err = p.LookupActor(t.Context(), actorRef, components.LookupActorOpts{})
	require.NoError(t, err)

	mock.Reset()

	// Second lookup should return existing placement without persistence
	lookupRes, err := p.LookupActor(t.Context(), actorRef, components.LookupActorOpts{})
	require.NoError(t, err)
	require.Equal(t, hostRes.HostID, lookupRes.HostID)

	// Verify NO PersistChanges was called (existing actor)
	calls := mock.GetCalls()
	require.Empty(t, calls, "Expected no PersistChanges call for existing actor")
}

func TestPersistHook_RemoveActor(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host
	req := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	hostRes, err := p.RegisterHost(t.Context(), req)
	require.NoError(t, err)

	// Place an actor
	actorRef := ref.ActorRef{ActorType: "myactor", ActorID: "actor1"}
	_, err = p.LookupActor(t.Context(), actorRef, components.LookupActorOpts{})
	require.NoError(t, err)

	// Set an alarm with a lease
	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	dueTime := p.Clock.Now().Add(5 * time.Second)
	_, err = p.SetAlarm(t.Context(), alarmRef, components.SetAlarmReq{DueTime: dueTime})
	require.NoError(t, err)

	// Fetch and lease the alarm
	_, err = p.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{
		Hosts: []string{hostRes.HostID},
	})
	require.NoError(t, err)

	mock.Reset()

	// Remove the actor
	err = p.RemoveActor(t.Context(), actorRef, components.RemoveActorOpts{})
	require.NoError(t, err)

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	changes := calls[0]

	// Verify ActiveActors.Delete
	require.Len(t, changes.ActiveActors.Delete, 1, "Expected 1 active actor to be deleted")
	require.Equal(t, "myactor", changes.ActiveActors.Delete[0].ActorType)
	require.Equal(t, "actor1", changes.ActiveActors.Delete[0].ActorID)

	// Verify Alarms.Set (lease expiration cleared while preserving lease ID for self-halt finalization)
	require.Len(t, changes.Alarms.Set, 1, "Expected 1 alarm lease to be released")
	require.NotNil(t, changes.Alarms.Set[0].Value.LeaseID)
	require.Nil(t, changes.Alarms.Set[0].Value.LeaseExpiration)
}

func TestPersistHook_CleanupUnhealthyHosts(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host
	req := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	hostRes, err := p.RegisterHost(t.Context(), req)
	require.NoError(t, err)

	// Place an actor
	actorRef := ref.ActorRef{ActorType: "myactor", ActorID: "actor1"}
	_, err = p.LookupActor(t.Context(), actorRef, components.LookupActorOpts{})
	require.NoError(t, err)

	// Advance clock past health check deadline
	//nolint:forcetypeassert
	p.Clock.(*clocktesting.FakeClock).Sleep(p.Cfg.HostHealthCheckDeadline + time.Second)

	mock.Reset()

	// Call cleanup
	p.Mu.Lock()
	changes := internal.NewChanges()
	p.CleanupUnhealthyHosts(changes)
	if !changes.IsEmpty() {
		err := p.PersistHook.PersistChanges(t.Context(), changes)
		require.NoError(t, err)
	}
	changes.Release()
	p.Mu.Unlock()

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	persistedChanges := calls[0]

	// Verify Hosts.Delete
	require.Len(t, persistedChanges.Hosts.Delete, 1)
	require.Equal(t, hostRes.HostID, persistedChanges.Hosts.Delete[0])

	// Verify HostActorTypes.Delete
	require.Len(t, persistedChanges.HostActorTypes.Delete, 1)

	// Verify ActiveActors.Delete
	require.Len(t, persistedChanges.ActiveActors.Delete, 1)
}

func TestPersistHook_CleanupExpiredState(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Set state with TTL
	actorRef := ref.ActorRef{ActorType: "myactor", ActorID: "actor1"}
	err := p.SetState(t.Context(), actorRef, []byte("data"), components.SetStateOpts{TTL: time.Minute})
	require.NoError(t, err)

	// Advance clock past TTL
	//nolint:forcetypeassert
	p.Clock.(*clocktesting.FakeClock).Sleep(2 * time.Minute)

	mock.Reset()

	// Call cleanup
	p.StateMu.Lock()
	changes := internal.NewChanges()
	p.CleanupExpiredState(changes)
	if !changes.IsEmpty() {
		err := p.PersistHook.PersistChanges(t.Context(), changes)
		require.NoError(t, err)
	}
	changes.Release()
	p.StateMu.Unlock()

	// Verify PersistChanges was called
	calls := mock.GetCalls()
	require.Len(t, calls, 1, "Expected exactly 1 PersistChanges call")

	persistedChanges := calls[0]

	// Verify ActorState.Delete
	require.Len(t, persistedChanges.ActorState.Delete, 1)
	require.Equal(t, "myactor", persistedChanges.ActorState.Delete[0].ActorType)
	require.Equal(t, "actor1", persistedChanges.ActorState.Delete[0].ActorID)
}

func TestPersistHook_Rollback_SetState(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Configure mock to return error
	mock.ErrFunc = func() error {
		return errors.New("simulated persistence error")
	}

	// Try to set state
	actorRef := ref.ActorRef{ActorType: "myactor", ActorID: "actor1"}
	err := p.SetState(t.Context(), actorRef, []byte("data"), components.SetStateOpts{})

	// Should return the error from the persist hook
	require.ErrorContains(t, err, "simulated persistence error")

	// Verify state was not stored in memory
	_, err = p.GetState(t.Context(), actorRef)
	require.ErrorIs(t, err, components.ErrNoState)
}

func TestPersistHook_Rollback_RegisterHost(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Configure mock to return error
	mock.ErrFunc = func() error {
		return errors.New("simulated persistence error")
	}

	// Try to register a host
	req := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}

	_, err := p.RegisterHost(t.Context(), req)

	// Should return the error from the persist hook
	require.ErrorContains(t, err, "simulated persistence error")

	// Verify host was not stored in memory
	p.Mu.RLock()
	require.Empty(t, p.Hosts, "Host should have been rolled back")
	require.Empty(t, p.HostsByAddress, "HostsByAddress should have been rolled back")
	require.Empty(t, p.HostActorTypes, "HostActorTypes should have been rolled back")
	p.Mu.RUnlock()
}

func TestPersistHook_Rollback_SetAlarm(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Configure mock to return error
	mock.ErrFunc = func() error {
		return errors.New("simulated persistence error")
	}

	// Try to set an alarm
	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	dueTime := p.Clock.Now().Add(time.Hour)

	_, err := p.SetAlarm(t.Context(), alarmRef, components.SetAlarmReq{DueTime: dueTime})

	// Should return the error from the persist hook
	require.ErrorContains(t, err, "simulated persistence error")

	// Verify alarm was not stored in memory
	_, err = p.GetAlarm(t.Context(), alarmRef)
	require.ErrorIs(t, err, components.ErrNoAlarm)
}

func TestPersistHook_Rollback_SetAndLeaseAlarm(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Establish an eligible host before failing the combined alarm mutation
	hostRes, err := p.RegisterHost(t.Context(), components.RegisterHostReq{
		Address:            "localhost:8080",
		ExistingHostID:     "",
		JoinToken:          "",
		JoinTokenExpiresAt: time.Time{},
		ActorTypes: []components.ActorHostType{{
			ActorType:           "myactor",
			IdleTimeout:         time.Minute,
			ConcurrencyLimit:    0,
			DeactivationTimeout: 0,
			MaxAttempts:         0,
			InitialRetryDelay:   0,
		}},
	})
	require.NoError(t, err)
	mock.Reset()
	mock.ErrFunc = func() error {
		return errors.New("simulated persistence error")
	}

	// The alarm, placement, and lease are submitted as one persistence operation
	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	lease, err := p.SetAlarm(t.Context(), alarmRef, components.SetAlarmReq{
		DueTime:        p.Clock.Now().Add(time.Second),
		Kind:           components.AlarmKindAlarm,
		LeaseImmediate: []string{hostRes.HostID},
	})
	require.Error(t, err)
	require.Nil(t, lease)

	// The hook received the alarm and the placement in a single call
	calls := mock.GetCalls()
	require.Len(t, calls, 1)
	require.Len(t, calls[0].Alarms.Set, 1)
	require.Len(t, calls[0].ActiveActors.Set, 1)

	// A failed persistence operation leaves neither half of the combined mutation visible in memory
	_, err = p.GetAlarm(t.Context(), alarmRef)
	require.ErrorIs(t, err, components.ErrNoAlarm)
	p.Mu.RLock()
	_, active := p.ActiveActors[internal.NewActorKey(alarmRef.ActorType, alarmRef.ActorID)]
	p.Mu.RUnlock()
	require.False(t, active)
}

func TestPersistHook_Rollback_DispatchAndLeaseJob(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Establish an eligible host before failing the combined job mutation
	hostRes, err := p.RegisterHost(t.Context(), components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{{
			ActorType:   "myactor",
			IdleTimeout: time.Minute,
		}},
	})
	require.NoError(t, err)
	mock.Reset()
	mock.ErrFunc = func() error {
		return errors.New("simulated persistence error")
	}

	// The job, placement, and lease are submitted as one persistence operation
	jobRef := ref.NewAlarmRef("myactor", "actor1", "job-key")
	jobID, _, lease, err := p.DispatchJob(t.Context(), jobRef, components.SetAlarmReq{
		DueTime:        p.Clock.Now().Add(time.Second),
		Kind:           components.AlarmKindJob,
		JobMethod:      "process",
		LeaseImmediate: []string{hostRes.HostID},
	})
	require.Error(t, err)
	require.Empty(t, jobID)
	require.Nil(t, lease)

	// The hook received the leased job and the placement in a single call
	calls := mock.GetCalls()
	require.Len(t, calls, 1)
	require.Len(t, calls[0].Alarms.Set, 1)
	require.Len(t, calls[0].ActiveActors.Set, 1)
	require.NotNil(t, calls[0].Alarms.Set[0].Value.LeaseID)

	// A failed persistence operation leaves no part of the combined mutation visible
	jobs, err := p.ListJobs(t.Context(), jobRef.ActorType, jobRef.ActorID)
	require.NoError(t, err)
	require.Empty(t, jobs)
	p.Mu.RLock()
	_, active := p.ActiveActors[internal.NewActorKey(jobRef.ActorType, jobRef.ActorID)]
	p.Mu.RUnlock()
	require.False(t, active)

	// Retrying after persistence recovers creates the complete mutation once
	mock.Reset()
	mock.ErrFunc = nil
	jobID, _, lease, err = p.DispatchJob(t.Context(), jobRef, components.SetAlarmReq{
		DueTime:        p.Clock.Now().Add(time.Second),
		Kind:           components.AlarmKindJob,
		JobMethod:      "process",
		LeaseImmediate: []string{hostRes.HostID},
	})
	require.NoError(t, err)
	require.NotEmpty(t, jobID)
	require.NotNil(t, lease)
	require.Equal(t, jobID, lease.Key())
	_, err = p.GetLeasedAlarm(t.Context(), lease)
	require.NoError(t, err)
}

func TestPersistHook_Rollback_FetchAndLeaseUpcomingAlarms(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host (this should succeed)
	hostReq := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	hostRes, err := p.RegisterHost(t.Context(), hostReq)
	require.NoError(t, err)

	// Set an alarm (this should also succeed)
	alarmRef := ref.AlarmRef{ActorType: "myactor", ActorID: "actor1", Name: "reminder"}
	dueTime := p.Clock.Now().Add(5 * time.Second)
	_, err = p.SetAlarm(t.Context(), alarmRef, components.SetAlarmReq{DueTime: dueTime})
	require.NoError(t, err)

	// Now configure mock to return error
	mock.ErrFunc = func() error {
		return errors.New("simulated persistence error")
	}

	// Try to fetch and lease - should fail
	leases, err := p.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{
		Hosts: []string{hostRes.HostID},
	})

	// Should return the error from the persist hook
	require.ErrorContains(t, err, "simulated persistence error")
	require.Nil(t, leases)

	// Verify actor was not placed
	p.Mu.RLock()
	require.Empty(t, p.ActiveActors, "ActiveActors should have been rolled back")
	p.Mu.RUnlock()

	// Verify alarm lease was not set
	alarmRes, err := p.GetAlarm(t.Context(), alarmRef)
	require.NoError(t, err)
	require.Equal(t, dueTime, alarmRes.DueTime)

	// Reset mock error
	mock.ErrFunc = nil

	// Now fetch should work
	leases, err = p.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{
		Hosts: []string{hostRes.HostID},
	})
	require.NoError(t, err)
	require.Len(t, leases, 1)
}

func TestPersistHook_Rollback_LookupActor(t *testing.T) {
	p, mock := initProviderWithMockHook(t)

	// Register a host (this should succeed)
	hostReq := components.RegisterHostReq{
		Address: "localhost:8080",
		ActorTypes: []components.ActorHostType{
			{ActorType: "myactor", IdleTimeout: time.Minute},
		},
	}
	_, err := p.RegisterHost(t.Context(), hostReq)
	require.NoError(t, err)

	// Now configure mock to return error
	mock.ErrFunc = func() error {
		return errors.New("simulated persistence error")
	}

	// Try to lookup actor - should fail
	actorRef := ref.ActorRef{ActorType: "myactor", ActorID: "actor1"}
	_, err = p.LookupActor(t.Context(), actorRef, components.LookupActorOpts{})

	// Should return the error from the persist hook
	require.ErrorContains(t, err, "simulated persistence error")

	// Verify actor was not placed
	p.Mu.RLock()
	require.Empty(t, p.ActiveActors, "ActiveActors should have been rolled back")
	p.Mu.RUnlock()
}

func TestStandaloneSQLiteWorkflowEventPersistence(t *testing.T) {
	p := initSQLiteTestProvider(t)

	// A new provider over the same (single-connection) in-memory database loads everything persisted by the first one
	reload := func(t *testing.T) *internal.Provider {
		t.Helper()
		p2, err := NewStandaloneSQLiteBacked(slog.New(slog.DiscardHandler), StandaloneSQLiteOptions{
			DB:    p.db,
			Clock: p.Clock,
		}, comptesting.GetProviderConfig())
		require.NoError(t, err)
		err = p2.Init(t.Context())
		require.NoError(t, err)
		return p2.Provider
	}

	// countStored returns the number of event rows stored in the database for an actor
	countStored := func(t *testing.T, actorType string, actorID string) int {
		t.Helper()
		var n int
		err := p.db.QueryRowContext(t.Context(),
			"SELECT COUNT(*) FROM "+p.tablePrefix+"workflow_events WHERE actor_type = ? AND actor_id = ?",
			actorType, actorID,
		).Scan(&n)
		require.NoError(t, err)
		return n
	}

	testWorkflowEventPersistence(t, p.Provider, reload, countStored)
}

func TestStandalonePostgresWorkflowEventPersistence(t *testing.T) {
	p := initPostgresTestProvider(t)

	// A new provider over the same database and schema loads everything persisted by the first one
	reload := func(t *testing.T) *internal.Provider {
		t.Helper()
		p2, err := NewStandalonePostgresBacked(slog.New(slog.DiscardHandler), StandalonePostgresOptions{
			DB:    p.db,
			Clock: p.Clock,
		}, comptesting.GetProviderConfig())
		require.NoError(t, err)
		err = p2.Init(t.Context())
		require.NoError(t, err)
		return p2.Provider
	}

	// countStored returns the number of event rows stored in the database for an actor
	countStored := func(t *testing.T, actorType string, actorID string) int {
		t.Helper()
		var n int
		err := p.db.QueryRow(t.Context(),
			"SELECT COUNT(*) FROM "+p.tablePrefix+"workflow_events WHERE actor_type = $1 AND actor_id = $2",
			actorType, actorID,
		).Scan(&n)
		require.NoError(t, err)
		return n
	}

	testWorkflowEventPersistence(t, p.Provider, reload, countStored)
}

func TestStandaloneSQLitePayloadsKeptInDatabase(t *testing.T) {
	p := initSQLiteTestProvider(t)

	// A new provider over the same (single-connection) in-memory database loads what the first one persisted
	reload := func(t *testing.T) *internal.Provider {
		t.Helper()
		p2, err := NewStandaloneSQLiteBacked(slog.New(slog.DiscardHandler), StandaloneSQLiteOptions{
			DB:    p.db,
			Clock: p.Clock,
		}, comptesting.GetProviderConfig())
		require.NoError(t, err)
		err = p2.Init(t.Context())
		require.NoError(t, err)
		return p2.Provider
	}

	testPayloadsKeptInDatabase(t, p.Provider, reload)
}

func TestStandalonePostgresPayloadsKeptInDatabase(t *testing.T) {
	p := initPostgresTestProvider(t)

	// A new provider over the same database and schema loads what the first one persisted
	reload := func(t *testing.T) *internal.Provider {
		t.Helper()
		p2, err := NewStandalonePostgresBacked(slog.New(slog.DiscardHandler), StandalonePostgresOptions{
			DB:    p.db,
			Clock: p.Clock,
		}, comptesting.GetProviderConfig())
		require.NoError(t, err)
		err = p2.Init(t.Context())
		require.NoError(t, err)
		return p2.Provider
	}

	testPayloadsKeptInDatabase(t, p.Provider, reload)
}

func TestStandaloneMemoryKeepsPayloadsInMemory(t *testing.T) {
	p := initTestProvider(t)
	key := internal.NewActorKey("PayloadActor", "set")

	// Without a database, the data and the events have nowhere to live but memory
	err := p.SetState(t.Context(), ref.NewActorRef(key.ActorType, key.ActorID), []byte("state"), components.SetStateOpts{
		AppendEvents: []components.WorkflowEvent{{Seq: 1, Kind: "k", Data: []byte("event")}},
	})
	require.NoError(t, err)

	p.StateMu.RLock()
	defer p.StateMu.RUnlock()
	require.Contains(t, p.ActorState, key)
	assert.Equal(t, []byte("state"), p.ActorState[key].Data)
	assert.Len(t, p.WorkflowEvents[key], 1)
}

// testPayloadsKeptInDatabase verifies that a provider with a database keeps the data of actor state and workflow events only there, on every path that stores state, while still returning them
func testPayloadsKeptInDatabase(t *testing.T, p *internal.Provider, reload func(t *testing.T) *internal.Provider) {
	const actorType = "PayloadActor"
	ctx := t.Context()
	events := []components.WorkflowEvent{
		{Seq: 1, Time: time.UnixMilli(p.Clock.Now().UnixMilli()), Kind: "started", Data: []byte("event-1")},
		{Seq: 2, Time: time.UnixMilli(p.Clock.Now().UnixMilli()), Kind: "completed", Data: []byte("event-2")},
	}

	// requireNoPayloadsInMemory asserts the provider knows the actor has state, but holds neither its data nor any workflow event
	requireNoPayloadsInMemory := func(t *testing.T, prov *internal.Provider, actorID string) {
		t.Helper()
		prov.StateMu.RLock()
		defer prov.StateMu.RUnlock()
		key := internal.NewActorKey(actorType, actorID)
		require.Contains(t, prov.ActorState, key)
		assert.Nil(t, prov.ActorState[key].Data)
		assert.Empty(t, prov.WorkflowEvents)
	}

	// requireState asserts the provider returns the actor's data, both on its own and in a listing that includes data
	requireState := func(t *testing.T, prov *internal.Provider, actorID string, expect []byte) {
		t.Helper()
		data, err := prov.GetState(ctx, ref.NewActorRef(actorType, actorID))
		require.NoError(t, err)
		assert.Equal(t, expect, data)

		res, err := prov.ListStates(ctx, components.ListStatesReq{ActorType: actorType, IncludeData: true})
		require.NoError(t, err)
		listed := make(map[string][]byte, len(res.States))
		for _, st := range res.States {
			listed[st.ActorID] = st.Data
		}
		assert.Equal(t, expect, listed[actorID])
	}

	// requireEvents asserts the provider returns the actor's workflow events, comparing times as instants
	requireEvents := func(t *testing.T, prov *internal.Provider, actorID string) {
		t.Helper()
		res, err := prov.ListWorkflowEvents(ctx, components.ListWorkflowEventsReq{ActorType: actorType, ActorID: actorID})
		require.NoError(t, err)
		require.Len(t, res.Events, len(events))
		for i, ev := range res.Events {
			assert.Equal(t, events[i].Seq, ev.Seq)
			assert.Equal(t, events[i].Kind, ev.Kind)
			assert.Equal(t, events[i].Data, ev.Data)
			assert.Equal(t, events[i].Time.UnixMilli(), ev.Time.UnixMilli())
		}
	}

	t.Run("set state", func(t *testing.T) {
		err := p.SetState(ctx, ref.NewActorRef(actorType, "set"), []byte("state-set"), components.SetStateOpts{AppendEvents: events})
		require.NoError(t, err)

		requireState(t, p, "set", []byte("state-set"))
		requireEvents(t, p, "set")
		requireNoPayloadsInMemory(t, p, "set")
	})

	t.Run("initial state of a job", func(t *testing.T) {
		_, created, _, err := p.DispatchJob(ctx, ref.NewAlarmRef(actorType, "initial", "start"), components.SetAlarmReq{
			DueTime:      p.Clock.Now().Add(time.Hour),
			Kind:         components.AlarmKindJob,
			JobMethod:    "start",
			InitialState: &components.InitialState{Data: []byte("state-initial")},
		})
		require.NoError(t, err)
		require.True(t, created)

		requireState(t, p, "initial", []byte("state-initial"))
		requireNoPayloadsInMemory(t, p, "initial")
	})

	t.Run("restore", func(t *testing.T) {
		var buf bytes.Buffer
		err := p.Backup(ctx, &buf)
		require.NoError(t, err)

		// Change the state after the backup, so the restore has something to bring back
		err = p.SetState(ctx, ref.NewActorRef(actorType, "set"), []byte("changed"), components.SetStateOpts{})
		require.NoError(t, err)
		err = p.Restore(ctx, &buf)
		require.NoError(t, err)

		requireState(t, p, "set", []byte("state-set"))
		requireState(t, p, "initial", []byte("state-initial"))
		requireEvents(t, p, "set")
		requireNoPayloadsInMemory(t, p, "set")
		requireNoPayloadsInMemory(t, p, "initial")
	})

	t.Run("reload", func(t *testing.T) {
		p2 := reload(t)

		requireState(t, p2, "set", []byte("state-set"))
		requireState(t, p2, "initial", []byte("state-initial"))
		requireEvents(t, p2, "set")
		requireNoPayloadsInMemory(t, p2, "set")
		requireNoPayloadsInMemory(t, p2, "initial")
	})
}

// testWorkflowEventPersistence verifies that workflow events and job retention survive a reload from the database, and that every path removing state removes the persisted events too
func testWorkflowEventPersistence(t *testing.T, p *internal.Provider, reload func(t *testing.T) *internal.Provider, countStored func(t *testing.T, actorType string, actorID string) int) {
	const actorType = "EventActor"

	// Event times are whole milliseconds so they round-trip exactly on every backend
	baseTime := time.UnixMilli(p.Clock.Now().UnixMilli())
	makeEvents := func(from int64, to int64, kind string) []components.WorkflowEvent {
		res := make([]components.WorkflowEvent, 0, to-from+1)
		for seq := from; seq <= to; seq++ {
			res = append(res, components.WorkflowEvent{
				Seq:  seq,
				Time: baseTime.Add(time.Duration(seq) * time.Second),
				Kind: kind,
				Data: fmt.Appendf(nil, "%s-%d", kind, seq),
			})
		}
		return res
	}

	// listEvents returns all events for an actor, as seen by the given provider
	listEvents := func(t *testing.T, prov *internal.Provider, actorID string) []components.WorkflowEvent {
		t.Helper()
		res, err := prov.ListWorkflowEvents(t.Context(), components.ListWorkflowEventsReq{
			ActorType: actorType,
			ActorID:   actorID,
			Limit:     1000,
		})
		require.NoError(t, err)
		require.False(t, res.HasMore)
		return res.Events
	}

	// requireEvents asserts the events match the expected ones, comparing times as instants
	requireEvents := func(t *testing.T, expect []components.WorkflowEvent, actual []components.WorkflowEvent) {
		t.Helper()
		require.Len(t, actual, len(expect))
		for i := range expect {
			require.Equal(t, expect[i].Seq, actual[i].Seq)
			require.Equal(t, expect[i].Kind, actual[i].Kind)
			require.Equal(t, expect[i].Data, actual[i].Data)
			require.Equal(t, expect[i].Time.UnixMilli(), actual[i].Time.UnixMilli())
		}
	}

	// setState writes the actor's state and appends the given events in the same operation
	setState := func(t *testing.T, actorID string, ttl time.Duration, events []components.WorkflowEvent) {
		t.Helper()
		err := p.SetState(t.Context(), ref.NewActorRef(actorType, actorID), []byte("state-"+actorID), components.SetStateOpts{
			TTL:          ttl,
			AppendEvents: events,
		})
		require.NoError(t, err)
	}

	t.Run("appended events are persisted and reloaded", func(t *testing.T) {
		// Append events over two writes, then check both the stored rows and what a reloaded provider sees
		setState(t, "append", 0, makeEvents(1, 3, "a"))
		setState(t, "append", 0, makeEvents(4, 5, "a"))
		require.Equal(t, 5, countStored(t, actorType, "append"))

		requireEvents(t, makeEvents(1, 5, "a"), listEvents(t, reload(t), "append"))
	})

	t.Run("duplicate events are ignored", func(t *testing.T) {
		// Seqs 4 and 5 already exist, so only 6 is added and the stored copies of 4 and 5 are kept
		setState(t, "append", 0, append(makeEvents(4, 5, "dup"), makeEvents(6, 6, "a")...))
		require.Equal(t, 6, countStored(t, actorType, "append"))

		expect := makeEvents(1, 6, "a")
		requireEvents(t, expect, listEvents(t, p, "append"))
		requireEvents(t, expect, listEvents(t, reload(t), "append"))
	})

	t.Run("first event with seq 1 resets the history", func(t *testing.T) {
		// A write starting at seq 1 replaces the whole stored history with the new events
		setState(t, "append", 0, makeEvents(1, 2, "b"))
		require.Equal(t, 2, countStored(t, actorType, "append"))

		expect := makeEvents(1, 2, "b")
		requireEvents(t, expect, listEvents(t, p, "append"))
		requireEvents(t, expect, listEvents(t, reload(t), "append"))
	})

	t.Run("deleting state deletes persisted events", func(t *testing.T) {
		setState(t, "delete", 0, makeEvents(1, 3, "d"))
		require.Equal(t, 3, countStored(t, actorType, "delete"))

		// Deleting the state removes its events from both the database and memory
		err := p.DeleteState(t.Context(), ref.NewActorRef(actorType, "delete"))
		require.NoError(t, err)
		require.Equal(t, 0, countStored(t, actorType, "delete"))
		require.Empty(t, listEvents(t, p, "delete"))
		require.Empty(t, listEvents(t, reload(t), "delete"))
	})

	t.Run("expired state cleanup deletes persisted events", func(t *testing.T) {
		setState(t, "ttl", time.Minute, makeEvents(1, 3, "t"))
		require.Equal(t, 3, countStored(t, actorType, "ttl"))

		// Events are hidden as soon as the state expires, and removed from the database by the cleanup
		p.Clock.Sleep(2 * time.Minute)
		require.Empty(t, listEvents(t, p, "ttl"))

		err := p.CleanupExpired(t.Context())
		require.NoError(t, err)
		require.Equal(t, 0, countStored(t, actorType, "ttl"))
		require.Empty(t, listEvents(t, reload(t), "ttl"))
	})

	t.Run("job retention is persisted and reloaded", func(t *testing.T) {
		// Register a host with non-default retentions, then read them back from a reloaded provider
		res, err := p.RegisterHost(t.Context(), components.RegisterHostReq{
			Address: "10.0.0.9:8080",
			ActorTypes: []components.ActorHostType{
				{
					ActorType:                "RetentionActor",
					IdleTimeout:              5 * time.Minute,
					CompletedJobRetention:    90 * time.Second,
					DeadLetteredJobRetention: 36 * time.Hour,
				},
				{ActorType: "ForeverActor", CompletedJobRetention: time.Duration(-1), DeadLetteredJobRetention: time.Nanosecond},
			},
		})
		require.NoError(t, err)

		p2 := reload(t)
		p2.Mu.RLock()
		types := p2.HostActorTypes[res.HostID]
		p2.Mu.RUnlock()
		require.Len(t, types, 2)
		for _, typ := range types {
			if typ.ActorType == "ForeverActor" {
				require.Negative(t, typ.CompletedJobRetention)
				require.Positive(t, typ.DeadLetteredJobRetention)
			} else {
				require.Equal(t, 90*time.Second, typ.CompletedJobRetention)
				require.Equal(t, 36*time.Hour, typ.DeadLetteredJobRetention)
			}
		}

		// Restore refuses to run while a host is connected
		err = p.UnregisterHost(t.Context(), res.HostID, components.UnregisterHostOpts{})
		require.NoError(t, err)
	})

	t.Run("backup and restore include events", func(t *testing.T) {
		// Back up while the history has four events
		setState(t, "backup", 0, makeEvents(1, 4, "k"))

		var buf bytes.Buffer
		err := p.Backup(t.Context(), &buf)
		require.NoError(t, err)

		// Change the history after the backup, then restore it
		setState(t, "backup", 0, makeEvents(1, 1, "changed"))
		err = p.Restore(t.Context(), &buf)
		require.NoError(t, err)

		// The restored history is the backed-up one, in memory, in the database, and after a reload
		expect := makeEvents(1, 4, "k")
		requireEvents(t, expect, listEvents(t, p, "backup"))
		require.Equal(t, 4, countStored(t, actorType, "backup"))
		requireEvents(t, expect, listEvents(t, reload(t), "backup"))
	})
}

func TestStandaloneRestoreRefusesWhileExternalRuntimeActive(t *testing.T) {
	dbPath := t.TempDir() + "/standalone-owner.db"
	cfg := components.NewProviderConfig()

	s1, err := NewStandaloneSQLiteBacked(slog.New(slog.DiscardHandler), StandaloneSQLiteOptions{
		ConnectionString: dbPath,
	}, cfg)
	require.NoError(t, err)
	defer func() { _ = s1.Close() }()
	err = s1.Init(t.Context())
	require.NoError(t, err)

	err = s1.SetState(t.Context(), ref.NewActorRef("T", "a1"), []byte("live"), components.SetStateOpts{})
	require.NoError(t, err)

	var snap bytes.Buffer
	err = s1.Backup(t.Context(), &snap)
	require.NoError(t, err)

	runCtx, stopRun := context.WithCancel(t.Context())
	runDone := make(chan error, 1)
	go func() {
		runDone <- s1.Run(runCtx)
	}()
	require.Eventually(t, s1.Running.Load, 2*time.Second, 10*time.Millisecond)

	// Simulate an external CLI `francis restore` opening a second handle to the same database while s1 is running
	s2, err := NewStandaloneSQLiteBacked(slog.New(slog.DiscardHandler), StandaloneSQLiteOptions{
		ConnectionString: dbPath,
	}, cfg)
	require.NoError(t, err)
	defer func() { _ = s2.Close() }()
	err = s2.Init(t.Context())
	require.NoError(t, err)

	err = s2.Restore(t.Context(), bytes.NewReader(snap.Bytes()))
	require.ErrorIs(t, err, components.ErrStandaloneRuntimeActive)

	// Once the running standalone runtime exits cleanly, the external restore succeeds
	stopRun()
	runErr := <-runDone
	require.NoError(t, runErr)

	err = s2.Restore(t.Context(), bytes.NewReader(snap.Bytes()))
	require.NoError(t, err)
}

type failingFeatureFloorStore struct {
	internal.NoopPersistHook

	fail        bool
	saved       components.FeatureLevel
	savedLegacy bool
}

func (f *failingFeatureFloorStore) SaveFeatureFloor(_ context.Context, floor components.FeatureLevel, legacy bool) error {
	if f.fail {
		return errors.New("simulated persist failure")
	}
	f.saved = floor
	f.savedLegacy = legacy
	return nil
}

func TestStandaloneFeatureFloorRetriesFailedPersist(t *testing.T) {
	hook := &failingFeatureFloorStore{}
	p, err := internal.NewProvider(slog.New(slog.DiscardHandler), internal.ProviderOptions{
		CleanupInterval: -1,
		PersistHook:     hook,
	}, components.NewProviderConfig())
	require.NoError(t, err)
	err = p.Init(t.Context())
	require.NoError(t, err)

	// Register a TrustPQ host and a PQ host so the floor stays at 1
	// Neither is at level 0, so raises aren't held for the settle time
	blocker, err := p.RegisterHost(t.Context(), components.RegisterHostReq{
		Address:      "10.1.0.1:8080",
		FeatureLevel: featurelevels.TrustPQ(),
	})
	require.NoError(t, err)
	survivor, err := p.RegisterHost(t.Context(), components.RegisterHostReq{
		Address:      "10.1.0.2:8080",
		FeatureLevel: featurelevels.PQ(),
	})
	require.NoError(t, err)
	require.Equal(t, featurelevels.TrustPQ(), survivor.FeatureFloor)

	// Fail SaveFeatureFloor while unregistering the TrustPQ host: UnregisterHost succeeds, and the floor stays at 1 until the retry succeeds
	hook.fail = true
	err = p.UnregisterHost(t.Context(), blocker.HostID, components.UnregisterHostOpts{})
	require.NoError(t, err)

	res, err := p.UpdateActorHost(t.Context(), survivor.HostID, components.UpdateActorHostReq{
		UpdateLastHealthCheck: true,
		ReturnFeatureFloor:    true,
	})
	require.NoError(t, err)
	require.Equal(t, featurelevels.TrustPQ(), res.FeatureFloor)

	// Once persistence recovers, the next plain health check retries the failed raise and advances the floor
	hook.fail = false
	res, err = p.UpdateActorHost(t.Context(), survivor.HostID, components.UpdateActorHostReq{
		UpdateLastHealthCheck: true,
		ReturnFeatureFloor:    true,
	})
	require.NoError(t, err)
	require.Equal(t, featurelevels.PQ(), res.FeatureFloor)
	require.Equal(t, featurelevels.PQ(), hook.saved)
	require.False(t, hook.savedLegacy)
}

func TestStandaloneFeatureFloorPersistsLegacyFlag(t *testing.T) {
	hook := &failingFeatureFloorStore{}
	p, err := internal.NewProvider(slog.New(slog.DiscardHandler), internal.ProviderOptions{
		CleanupInterval: -1,
		PersistHook:     hook,
	}, components.NewProviderConfig())
	require.NoError(t, err)
	err = p.Init(t.Context())
	require.NoError(t, err)

	// Registering a level 0 host immediately persists the legacy flag
	_, err = p.RegisterHost(t.Context(), components.RegisterHostReq{Address: "10.1.0.1:8080", FeatureLevel: 0})
	require.NoError(t, err)
	require.True(t, hook.savedLegacy)
	require.Equal(t, components.FeatureLevel(0), hook.saved)

	// Restoring the legacy flag holds raises for the settle time even with no live level 0 member
	restarted, err := internal.NewProvider(slog.New(slog.DiscardHandler), internal.ProviderOptions{CleanupInterval: -1}, components.NewProviderConfig())
	require.NoError(t, err)
	err = restarted.Init(t.Context())
	require.NoError(t, err)
	restarted.SetFeatureFloor(hook.saved, hook.savedLegacy)
	res, err := restarted.RegisterHost(t.Context(), components.RegisterHostReq{Address: "10.1.0.2:8080", FeatureLevel: featurelevels.PQ()})
	require.NoError(t, err)
	require.Equal(t, components.FeatureLevel(0), res.FeatureFloor)
}
