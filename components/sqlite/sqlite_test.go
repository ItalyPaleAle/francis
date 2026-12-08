package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	sqltransactions "github.com/italypaleale/go-sql-utils/transactions/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/italypaleale/francis/components"
	comptesting "github.com/italypaleale/francis/components/testing"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/testutil"
)

// Runs the full test suite with a fast, in-memory database
func TestSQLiteProviderInMemory(t *testing.T) {
	// Connect to an in-memory database
	s := initTestProvider(t, testutil.SQLiteConnString(t))

	// Run the test suites
	suite := comptesting.NewSuite(s)
	t.Run("suite", suite.RunTests)
	t.Run("concurrency suite", suite.RunConcurrencyTests)
}

// Runs the full test suite with an on-disk database
// For SQLite, this makes a difference because of locking
func TestSQLiteProviderDisk(t *testing.T) {
	// Get a temporary file
	dbPath := filepath.Join(t.TempDir(), "sqlitetest.db")

	// Increase the timeout since the concurrent tests can take some time in a locked state
	s := initTestProvider(t, "file:"+dbPath+"?_pragma=busy_timeout(15000)")
	s.timeout = 20 * time.Second

	// Run the test suite
	suite := comptesting.NewSuite(s)
	t.Run("suite", suite.RunTests)
	t.Run("concurrency suite", suite.RunConcurrencyTests)
}

// TestSQLiteTimestampsStoredAsUnixMillis verifies the provider stores every time as an absolute unix-milliseconds instant, which is inherently UTC-correct
// The clock runs in a non-UTC location (see initTestProviderWithPrefix), so a wall-clock-derived value would be caught here
func TestSQLiteTimestampsStoredAsUnixMillis(t *testing.T) {
	s := initTestProvider(t, testutil.SQLiteConnString(t))

	// A due time expressed in a non-UTC zone (+05:30), whose absolute instant is unaffected by the location
	loc := time.FixedZone("plus0530", 5*60*60+30*60)
	dueTime := time.Date(2026, 3, 15, 12, 30, 45, 123000000, loc)

	aRef := ref.AlarmRef{
		ActorType: "TestActor",
		ActorID:   "utc-actor",
		Name:      "utc-alarm",
	}
	_, err := s.SetAlarm(t.Context(), aRef, components.SetAlarmReq{
		DueTime: dueTime,
	})
	require.NoError(t, err)

	// The stored integer must be the absolute unix-milliseconds instant, not a wall-clock-derived value
	var stored int64
	err = s.db.QueryRowContext(t.Context(),
		"SELECT alarm_due_time FROM "+s.tablePrefix+"alarms WHERE actor_type = ? AND actor_id = ? AND alarm_name = ?",
		aRef.ActorType, aRef.ActorID, aRef.Name,
	).Scan(&stored)
	require.NoError(t, err)
	require.Equal(t, dueTime.UnixMilli(), stored, "alarm_due_time must be stored as the absolute unix-milliseconds instant")

	// Reading back through the API must preserve the same instant
	got, err := s.GetAlarm(t.Context(), aRef)
	require.NoError(t, err)
	require.True(t, got.DueTime.Equal(dueTime), "instant must be preserved (got %s, want %s)", got.DueTime, dueTime)
}

func initTestProvider(t *testing.T, connString string) (p *SQLiteProvider) {
	return initTestProviderWithPrefix(t, connString, "")
}

func initTestProviderWithPrefix(t *testing.T, connString string, tablePrefix string) (p *SQLiteProvider) {
	// Start the clock in a deliberately non-UTC location (-07:00) so every time.Time carries a non-UTC location
	// Times are stored as absolute unix-milliseconds instants, which must remain UTC-correct regardless of the location
	clock := clocktesting.NewFakeClock(
		time.Now().In(time.FixedZone("test-nonutc", -7*60*60)),
	)
	h := comptesting.NewSlogClockHandler(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}), clock)
	log := slog.New(h)

	providerOpts := SQLiteProviderOptions{
		ConnectionString: connString,
		TablePrefix:      tablePrefix,

		// Disable automated cleanups in this test
		// We will run the cleanups manually
		CleanupInterval: -1,

		clock: clock,
	}
	providerConfig := comptesting.GetProviderConfig()

	// Create the provider
	s, err := NewSQLiteProvider(log, providerOpts, providerConfig)
	require.NoError(t, err, "Error creating provider")

	// Close the database connection when the test ends, or Windows refuses to remove an on-disk database that is still open
	t.Cleanup(func() {
		cleanupErr := s.Close()
		assert.NoError(t, cleanupErr)
	})

	// Init the provider
	err = s.Init(t.Context())
	require.NoError(t, err, "Error initializing provider")

	// Run the provider in background for side effects
	ctx := testutil.NewContextDoneNotifier(t.Context())
	go func() {
		err = s.Run(ctx)
		if err != nil {
			log.Error("Error running provider", slog.Any("error", err))
		}
	}()

	// Wait for Run to call <-ctx.Done()
	ctx.WaitForDone()

	return s
}

func (s *SQLiteProvider) CleanupExpired(ctx context.Context) error {
	err := s.clearExpiredAlarmLeases(ctx, s.db, s.clock.Now().UnixMilli())
	if err != nil {
		return err
	}
	return s.gc.CleanupExpired()
}

func (s *SQLiteProvider) Now() time.Time {
	return s.clock.Now()
}

func (s *SQLiteProvider) AdvanceClock(d time.Duration) error {
	s.clock.Sleep(d)
	return nil
}

// SetMaxHosts overrides the configured host limit
// This is used by the shared cluster-admission suite
func (s *SQLiteProvider) SetMaxHosts(n int) {
	s.cfg.MaxHosts = n
}

func (s *SQLiteProvider) Seed(ctx context.Context, spec comptesting.Spec) error {
	_, tErr := sqltransactions.ExecuteInTransaction(ctx, s.log, s.db, func(ctx context.Context, tx *sql.Tx) (z struct{}, err error) {
		now := s.clock.Now()

		// Truncate all data
		for _, tbl := range []string{"active_actors", "host_actor_types", "hosts", "consumed_join_tokens", "actor_state", "alarms", "runtimes"} {
			// Disable the "G202: SQL string concatenation" gosec warning, since there's no risk of SQL injection here
			// #nosec G202
			_, err = tx.ExecContext(ctx, "DELETE FROM "+s.tablePrefix+tbl)
			if err != nil {
				return z, fmt.Errorf("truncate '%s': %w", tbl, err)
			}
		}

		// Reset the cluster feature floor before inserting hosts
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = tx.ExecContext(ctx, `UPDATE `+s.tablePrefix+`cluster_config
		SET
			feature_floor = 0,
			feature_floor_dirty = 0,
			feature_floor_legacy = 0,
			feature_floor_pending = 0,
			feature_floor_pending_since = 0
		WHERE cluster_config_id = 1`)
		if err != nil {
			return z, fmt.Errorf("reset feature floor: %w", err)
		}
		s.floorDirty.Store(false)

		// Hosts
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		insHost, err := tx.PrepareContext(ctx,
			`INSERT INTO `+s.tablePrefix+`hosts (host_id, host_address, host_last_health_check, host_feature_level)
			VALUES (?, ?, ?, ?)`,
		)
		if err != nil {
			return z, fmt.Errorf("prep hosts: %w", err)
		}
		defer insHost.Close()
		for _, h := range spec.Hosts {
			hb := now.UnixMilli() - h.LastHealthAgo.Milliseconds()
			var level sql.NullInt64
			if h.FeatureLevel > 0 {
				level = sql.NullInt64{Int64: int64(h.FeatureLevel), Valid: true}
			}
			_, err = insHost.ExecContext(ctx, h.HostID, h.Address, hb, level)
			if err != nil {
				return z, fmt.Errorf("insert host '%s': %w", h.HostID, err)
			}
		}
		_ = insHost.Close()

		// Host actor types
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		insHat, err := tx.PrepareContext(ctx,
			`INSERT INTO `+s.tablePrefix+`host_actor_types (host_id, actor_type, actor_idle_timeout, actor_concurrency_limit)
			VALUES (?, ?, ?, ?)`,
		)
		if err != nil {
			return z, fmt.Errorf("prep host_actor_types: %w", err)
		}
		defer insHat.Close()
		for _, hat := range spec.HostActorTypes {
			_, err = insHat.ExecContext(ctx,
				hat.HostID,
				hat.ActorType,
				hat.ActorIdleTimeout.Milliseconds(),
				hat.ActorConcurrencyLimit,
			)
			if err != nil {
				return z, fmt.Errorf("insert host_actor_type '%s/%s': %w", hat.HostID, hat.ActorType, err)
			}
		}
		_ = insHat.Close()

		// Active actors
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		insAA, err := tx.PrepareContext(ctx,
			`INSERT INTO `+s.tablePrefix+`active_actors (actor_type, actor_id, host_id, actor_idle_timeout, actor_activation)
			VALUES (?, ?, ?, ?, ?)`,
		)
		if err != nil {
			return z, fmt.Errorf("prep active_actors: %w", err)
		}
		defer insAA.Close()
		for _, aa := range spec.ActiveActors {
			act := now.UnixMilli() - aa.ActivationAgo.Milliseconds()
			_, err = insAA.ExecContext(ctx,
				aa.ActorType, aa.ActorID, aa.HostID,
				aa.ActorIdleTimeout.Milliseconds(), act,
			)
			if err != nil {
				return z, fmt.Errorf("insert active_actor '%s/%s': %w", aa.ActorType, aa.ActorID, err)
			}
		}
		_ = insAA.Close()

		// Alarms
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		insAlarm, err := tx.PrepareContext(ctx,
			`INSERT INTO `+s.tablePrefix+`alarms (
				alarm_id, actor_type, actor_id, alarm_name, alarm_due_time,
				alarm_interval, alarm_ttl_time, alarm_data,
				alarm_lease_id, alarm_lease_expiration_time
			)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		)
		if err != nil {
			return z, fmt.Errorf("prep alarms: %w", err)
		}
		defer insAlarm.Close()
		for _, a := range spec.Alarms {
			due := now.UnixMilli() + a.DueIn.Milliseconds()

			var (
				ttl      *int64
				interval *string
			)
			if a.Interval != "" {
				interval = &a.Interval
			}
			if a.TTL > 0 {
				ttl = new(now.UnixMilli() + a.TTL.Milliseconds())
			}

			var (
				leaseID  *string
				leaseExp *int64
			)
			if a.LeaseTTL != nil {
				leaseExp = new(now.UnixMilli() + a.LeaseTTL.Milliseconds())
				leaseID = new(uuid.NewV4().String())
			}

			_, err = insAlarm.ExecContext(ctx,
				a.AlarmID, a.ActorType, a.ActorID, a.Name, due,
				interval, ttl, a.Data, leaseID, leaseExp,
			)
			if err != nil {
				return z, fmt.Errorf("insert alarm '%s': %w", a.AlarmID, err)
			}
		}
		_ = insAlarm.Close()

		return z, nil
	})

	return tErr
}

func (s *SQLiteProvider) GetAllActorState(ctx context.Context) (comptesting.ActorStateSpecCollection, error) {
	// Load every state row, including expired ones, so the suite can assert on exactly what is stored
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := s.db.QueryContext(ctx, "SELECT actor_type, actor_id, actor_state_data FROM "+s.tablePrefix+"actor_state")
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

	err = rows.Err()
	if err != nil {
		return nil, fmt.Errorf("rows error: %w", err)
	}

	return res, nil
}

func (s *SQLiteProvider) GetAllHosts(ctx context.Context) (comptesting.Spec, error) {
	return sqltransactions.ExecuteInTransaction(ctx, s.log, s.db, func(ctx context.Context, tx *sql.Tx) (res comptesting.Spec, err error) {
		// Load all hosts
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		rows, err := tx.QueryContext(ctx, "SELECT host_id, host_address, host_last_health_check FROM "+s.tablePrefix+"hosts")
		if err != nil {
			return res, fmt.Errorf("select hosts: %w", err)
		}

		res.Hosts = make([]comptesting.HostSpec, 0)
		for rows.Next() {
			var (
				r               comptesting.HostSpec
				lastHealthCheck int64
			)
			err = rows.Scan(&r.HostID, &r.Address, &lastHealthCheck)
			if err != nil {
				return res, fmt.Errorf("reading host row: %w", err)
			}
			r.LastHealthAgo = s.clock.Since(time.UnixMilli(lastHealthCheck))
			res.Hosts = append(res.Hosts, r)
		}
		rows.Close() //nolint:sqlclosecheck

		// Load all actor types
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		rows, err = tx.QueryContext(ctx, "SELECT host_id, actor_type, actor_idle_timeout, actor_concurrency_limit FROM "+s.tablePrefix+"host_actor_types")
		if err != nil {
			return res, fmt.Errorf("select host_actor_types: %w", err)
		}

		res.HostActorTypes = make([]comptesting.HostActorTypeSpec, 0)
		for rows.Next() {
			var (
				r           comptesting.HostActorTypeSpec
				idleTimeout int64
			)
			err = rows.Scan(&r.HostID, &r.ActorType, &idleTimeout, &r.ActorConcurrencyLimit)
			if err != nil {
				return res, fmt.Errorf("reading host_actor_types row: %w", err)
			}
			r.ActorIdleTimeout = time.Duration(idleTimeout) * time.Millisecond
			res.HostActorTypes = append(res.HostActorTypes, r)
		}
		rows.Close() //nolint:sqlclosecheck

		// Load all active actors
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		rows, err = tx.QueryContext(ctx, "SELECT actor_type, actor_id, host_id, actor_idle_timeout, actor_activation FROM "+s.tablePrefix+"active_actors")
		if err != nil {
			return res, fmt.Errorf("select active_actors: %w", err)
		}

		res.ActiveActors = make([]comptesting.ActiveActorSpec, 0)
		for rows.Next() {
			var (
				r                       comptesting.ActiveActorSpec
				idleTimeout, activation int64
			)
			err = rows.Scan(&r.ActorType, &r.ActorID, &r.HostID, &idleTimeout, &activation)
			if err != nil {
				return res, fmt.Errorf("reading active_actors row: %w", err)
			}
			r.ActorIdleTimeout = time.Duration(idleTimeout) * time.Millisecond
			r.ActivationAgo = s.clock.Since(time.UnixMilli(activation))
			res.ActiveActors = append(res.ActiveActors, r)
		}
		rows.Close() //nolint:sqlclosecheck

		// Load all alarms
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		rows, err = tx.QueryContext(ctx, "SELECT alarm_id, actor_type, actor_id, alarm_name, alarm_due_time, alarm_interval, alarm_ttl_time, alarm_data, alarm_lease_id, alarm_lease_expiration_time FROM "+s.tablePrefix+"alarms")
		if err != nil {
			return res, fmt.Errorf("select alarms: %w", err)
		}

		res.Alarms = make([]comptesting.AlarmSpec, 0)
		for rows.Next() {
			var (
				r             comptesting.AlarmSpec
				due           int64
				interval      *string
				ttl, leaseExp *int64
			)
			err = rows.Scan(&r.AlarmID, &r.ActorType, &r.ActorID, &r.Name, &due, &interval, &ttl, &r.Data, &r.LeaseID, &leaseExp)
			if err != nil {
				return res, fmt.Errorf("reading active_actors row: %w", err)
			}
			r.DueIn = time.UnixMilli(due).Sub(s.clock.Now())
			if interval != nil {
				r.Interval = *interval
			}
			if ttl != nil {
				r.TTL = time.Duration(*ttl) * time.Millisecond
			}
			if leaseExp != nil {
				r.LeaseExp = new(time.UnixMilli(*leaseExp))
			}
			res.Alarms = append(res.Alarms, r)
		}
		rows.Close() //nolint:sqlclosecheck

		return res, nil
	})
}

func TestHostGarbageCollection(t *testing.T) {
	// Connect to an in-memory database, but note it has a different name from the previous
	s := initTestProvider(t, "file:gctest?mode=memory")

	t.Run("garbage collector removes expired hosts", func(t *testing.T) {
		// Register multiple hosts at different times
		host1Req := components.RegisterHostReq{
			Address: "192.168.1.1:8080",
			ActorTypes: []components.ActorHostType{
				{ActorType: "TestActor1", IdleTimeout: 5 * time.Minute, ConcurrencyLimit: 5},
			},
		}
		host1Res, err := s.RegisterHost(t.Context(), host1Req)
		require.NoError(t, err)

		// Advance clock by 30 seconds
		_ = s.AdvanceClock(30 * time.Second) //nolint:errcheck

		host2Req := components.RegisterHostReq{
			Address: "192.168.1.2:8080",
			ActorTypes: []components.ActorHostType{
				{ActorType: "TestActor2", IdleTimeout: 5 * time.Minute, ConcurrencyLimit: 3},
			},
		}
		host2Res, err := s.RegisterHost(t.Context(), host2Req)
		require.NoError(t, err)

		// Advance clock by another 20 seconds (so host3 is 20s after host2)
		_ = s.AdvanceClock(20 * time.Second) //nolint:errcheck

		host3Req := components.RegisterHostReq{
			Address: "192.168.1.3:8080",
			ActorTypes: []components.ActorHostType{
				{ActorType: "TestActor3", IdleTimeout: 5 * time.Minute, ConcurrencyLimit: 2},
			},
		}
		host3Res, err := s.RegisterHost(t.Context(), host3Req)
		require.NoError(t, err)

		// Verify all hosts are initially present
		spec, err := s.GetAllHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, spec.Hosts, 3, "All hosts should be present initially")
		require.Len(t, spec.HostActorTypes, 3, "All host actor types should be present initially")

		// Advance clock to make only the first host expired (beyond 1 minute health check deadline)
		// Current state: Host1 at 50s, Host2 at 20s, Host3 at 0s
		// Advance by 15 seconds: Host1 at 65s (expired), Host2 at 35s (healthy), Host3 at 15s (healthy)
		_ = s.AdvanceClock(15 * time.Second) //nolint:errcheck

		// Run garbage collection
		err = s.CleanupExpired(t.Context())
		require.NoError(t, err)

		// Verify only host1 and its actor types are removed
		spec, err = s.GetAllHosts(t.Context())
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
		_ = s.AdvanceClock(30 * time.Second) //nolint:errcheck

		// Run garbage collection again
		err = s.CleanupExpired(t.Context())
		require.NoError(t, err)

		// Verify only host3 remains
		spec, err = s.GetAllHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, spec.Hosts, 1, "Only one host should remain")
		require.Len(t, spec.HostActorTypes, 1, "Only one host actor type should remain")

		// Verify host3 is the remaining one
		assert.Equal(t, host3Res.HostID, spec.Hosts[0].HostID, "Host3 should be the remaining host")
		assert.Equal(t, "TestActor3", spec.HostActorTypes[0].ActorType, "TestActor3 should be the remaining actor type")

		// Advance clock to make all hosts expired
		// Current state: Host3 at 45s
		// Advance by 20 seconds: Host3 at 65s (expired)
		_ = s.AdvanceClock(20 * time.Second) //nolint:errcheck

		// Run garbage collection one more time
		err = s.CleanupExpired(t.Context())
		require.NoError(t, err)

		// Verify all hosts are removed
		spec, err = s.GetAllHosts(t.Context())
		require.NoError(t, err)
		assert.Empty(t, spec.Hosts, "All hosts should be removed")
		assert.Empty(t, spec.HostActorTypes, "All host actor types should be removed")
	})
}

func TestTablePrefix(t *testing.T) {
	// schemaObjects returns the names of all tables and views in the database
	schemaObjects := func(t *testing.T, s *SQLiteProvider) []string {
		t.Helper()

		// Read the catalog directly so the check sees every object the migrations created, not just the ones the provider queries
		rows, err := s.db.QueryContext(t.Context(), "SELECT name FROM sqlite_master WHERE type IN ('table', 'view') ORDER BY name")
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

	t.Run("default prefix is francis", func(t *testing.T) {
		// An empty prefix option falls back to the default prefix
		s := initTestProvider(t, testutil.SQLiteConnString(t))
		assert.Equal(t, "francis_", s.tablePrefix)

		// The tables and views must exist under their prefixed names
		names := schemaObjects(t, s)
		assert.Contains(t, names, "francis_hosts")
		assert.Contains(t, names, "francis_alarms")
		assert.Contains(t, names, "francis_terminal_jobs")
		assert.Contains(t, names, "francis_host_active_actor_count")
		assert.Contains(t, names, "francis_metadata")
		// No object should exist under its bare, unprefixed name
		assert.NotContains(t, names, "hosts")
		assert.NotContains(t, names, "alarms")
	})

	t.Run("custom prefix", func(t *testing.T) {
		// The provider appends the separator to a custom prefix
		s := initTestProviderWithPrefix(t, testutil.SQLiteConnString(t), "myapp")
		assert.Equal(t, "myapp_", s.tablePrefix)

		// Every table and view must carry the custom prefix, with nothing left under the default one
		names := schemaObjects(t, s)
		for _, name := range names {
			assert.Truef(t, strings.HasPrefix(name, "myapp_"), "schema object %q is not prefixed", name)
		}
		assert.Contains(t, names, "myapp_hosts")
		assert.Contains(t, names, "myapp_alarms")
		assert.Contains(t, names, "myapp_metadata")
	})

	t.Run("custom prefix is functional end-to-end", func(t *testing.T) {
		s := initTestProviderWithPrefix(t, testutil.SQLiteConnString(t), "myapp")

		// Register a host and set an alarm, then read them back through the regular API
		hostRes, err := s.RegisterHost(t.Context(), components.RegisterHostReq{
			Address: "10.0.0.1:8080",
			ActorTypes: []components.ActorHostType{
				{ActorType: "TestActor", IdleTimeout: 5 * time.Minute},
			},
		})
		require.NoError(t, err)
		require.NotEmpty(t, hostRes.HostID)

		hosts, err := s.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 1)
		assert.Equal(t, "10.0.0.1:8080", hosts[0].Address)
	})
}

func TestGetInPlaceholders(t *testing.T) {
	t.Run("empty vals", func(t *testing.T) {
		vals := []string{}
		args := make([]any, 0)
		placeholders := getInPlaceholders(vals, args, 0)
		assert.Empty(t, placeholders)
		assert.Empty(t, args)
	})

	t.Run("args empty", func(t *testing.T) {
		vals := []string{"a", "b"}
		args := make([]any, 2)
		placeholders := getInPlaceholders(vals, args, 0)
		assert.Equal(t, "?,?", placeholders)
		assert.Equal(t, []any{"a", "b"}, args)
	})

	t.Run("append to args", func(t *testing.T) {
		vals := []string{"a", "b"}
		args := make([]any, 4)
		args[0] = "x"
		args[1] = "y"
		placeholders := getInPlaceholders(vals, args, 2)
		assert.Equal(t, "?,?", placeholders)
		assert.Equal(t, []any{"x", "y", "a", "b"}, args)
	})
}

func TestActiveHostsList_HostForActorType(t *testing.T) {
	t.Run("pick hosts at random", func(t *testing.T) {
		h1 := &activeHost{HostID: comptesting.SpecHostH1, ActorType: "typeA", Capacity: 10000}
		h2 := &activeHost{HostID: comptesting.SpecHostH2, ActorType: "typeA", Capacity: 10000}
		ahl := &activeHostsList{
			hosts: map[string]*activeHost{
				comptesting.SpecHostH1: h1,
				comptesting.SpecHostH2: h2,
			},
			capacities: map[string][]*activeHost{
				"typeA": {h1, h2},
			},
		}

		// Pick enough times that the distribution across the two hosts is observable
		observed := map[string]int{}
		for range 100 {
			host := ahl.HostForActorType("typeA")
			require.NotNil(t, host)
			observed[host.HostID]++
		}

		// Should be roughly 50/50, but we enforce at least 30 to leave some buffer for randomness
		assert.Len(t, observed, 2)
		assert.GreaterOrEqual(t, observed[comptesting.SpecHostH1], 30)
		assert.GreaterOrEqual(t, observed[comptesting.SpecHostH2], 30)
	})

	t.Run("single host capacity exhaustion", func(t *testing.T) {
		h1 := &activeHost{HostID: comptesting.SpecHostH1, ActorType: "typeA", Capacity: 3}
		ahl := &activeHostsList{
			hosts: map[string]*activeHost{
				comptesting.SpecHostH1: h1,
			},
			capacities: map[string][]*activeHost{
				"typeA": {h1},
			},
		}

		// First three calls should return the host ID
		// Fourth should be empty
		for range 3 {
			host := ahl.HostForActorType("typeA")
			require.NotNil(t, host)
			assert.Equal(t, comptesting.SpecHostH1, host.HostID)
		}
		assert.Nil(t, ahl.HostForActorType("typeA"))
	})

	t.Run("multiple hosts capacity exhaustion", func(t *testing.T) {
		h1 := &activeHost{HostID: comptesting.SpecHostH1, ActorType: "typeA", Capacity: 5}
		h2 := &activeHost{HostID: comptesting.SpecHostH2, ActorType: "typeA", Capacity: 10000}
		ahl := &activeHostsList{
			hosts: map[string]*activeHost{
				comptesting.SpecHostH1: h1,
				comptesting.SpecHostH2: h2,
			},
			capacities: map[string][]*activeHost{
				"typeA": {h1, h2},
			},
		}

		// Pick more times than H1 has capacity for
		observed := map[string]int{}
		for range 100 {
			host := ahl.HostForActorType("typeA")
			require.NotNil(t, host)
			observed[host.HostID]++
		}

		// Should have depleted all capacity in H1 (5), and the rest should be H2
		assert.Len(t, observed, 2)
		assert.Equal(t, 5, observed[comptesting.SpecHostH1])
		assert.Equal(t, 95, observed[comptesting.SpecHostH2])
	})

	t.Run("unsupported actor type", func(t *testing.T) {
		ahl := &activeHostsList{
			hosts:      map[string]*activeHost{},
			capacities: map[string][]*activeHost{},
		}
		assert.Nil(t, ahl.HostForActorType("missing"))
	})

	t.Run("zero capacity host", func(t *testing.T) {
		h1 := &activeHost{HostID: comptesting.SpecHostH1, ActorType: "typeA", Capacity: 0}
		ahl := &activeHostsList{
			hosts: map[string]*activeHost{
				comptesting.SpecHostH1: h1,
			},
			capacities: map[string][]*activeHost{
				"typeA": {h1},
			},
		}
		assert.Nil(t, ahl.HostForActorType("typeA"))
	})
}

// TestSQLiteWorkflowLabelIndexes verifies the migration's expression indexes exist and that a filtered listing actually uses them
//
// SQLite has no index for arbitrary JSON keys, but it does index expressions, and it only matches one when the query repeats the indexed expression verbatim
// That coupling is what this test protects: the migration and ListStates must keep spelling the same json_extract path
func TestSQLiteWorkflowLabelIndexes(t *testing.T) {
	newProvider := func(t *testing.T) *SQLiteProvider {
		t.Helper()

		// Create a quiet provider without background cleanups, since these tests only inspect the schema and query plans
		clock := clocktesting.NewFakeClock(time.Now())
		log := slog.New(slog.DiscardHandler)
		p, err := NewSQLiteProvider(log, SQLiteProviderOptions{
			ConnectionString: testutil.SQLiteConnString(t),
			CleanupInterval:  -1,
			clock:            clock,
		}, comptesting.GetProviderConfig())
		require.NoError(t, err)
		t.Cleanup(func() {
			cleanupErr := p.Close()
			assert.NoError(t, cleanupErr)
		})

		// Init runs the migrations that create the indexes under test
		err = p.Init(t.Context())
		require.NoError(t, err)
		return p
	}

	t.Run("the migration creates one index per label field", func(t *testing.T) {
		p := newProvider(t)

		// Read every index name from the catalog in one string, which is enough for substring checks
		var names string
		err := p.db.QueryRowContext(t.Context(),
			`SELECT coalesce(group_concat(name), '') FROM sqlite_master WHERE type = 'index'`,
		).Scan(&names)
		require.NoError(t, err)

		for _, field := range []string{components.WorkflowLabelStatus, components.WorkflowLabelVersion, components.WorkflowLabelParent} {
			assert.Contains(t, names, "francis_actor_state_wf_"+field+"_idx")
		}
	})

	t.Run("a filtered listing uses the index", func(t *testing.T) {
		p := newProvider(t)

		// Enough rows that the planner has a reason to prefer an index over walking the actor type
		for i := range 400 {
			id := fmt.Sprintf("actor-%03d", i)
			status := "running"
			if i == 7 {
				status = "completed"
			}
			err := p.SetState(t.Context(), ref.NewActorRef("W", id), []byte("data"), components.SetStateOpts{
				WorkflowLabels: &components.WorkflowLabels{Status: status, Version: 1},
			})
			require.NoError(t, err)
		}

		// Refresh the planner statistics so the plan reflects the rows just written
		_, err := p.db.ExecContext(t.Context(), "ANALYZE")
		require.NoError(t, err)

		// The listing must name the index in its plan, which is the whole point of indexing the field
		plan := queryPlan(t, p, "W", components.WorkflowLabelStatus, "completed")
		assert.Contains(t, plan, "francis_actor_state_wf_status_idx", "plan was: %s", plan)

		// And it must still return the right row
		res, err := p.ListStates(t.Context(), components.ListStatesReq{ActorType: "W", WorkflowLabels: &components.WorkflowLabels{Status: "completed"}})
		require.NoError(t, err)
		require.Len(t, res.States, 1)
		assert.Equal(t, "actor-007", res.States[0].ActorID)
	})
}

// queryPlan returns SQLite's plan for a label-filtered listing, in the same shape ListStates builds it
func queryPlan(t *testing.T, p *SQLiteProvider, actorType string, labelField string, labelValue string) string {
	t.Helper()

	// Ask SQLite to explain the listing query instead of running it
	// #nosec G202 -- the only concatenated values are the static table prefix and one of the closed set of label field names, not user input
	rows, err := p.db.QueryContext(t.Context(),
		`EXPLAIN QUERY PLAN
		SELECT actor_id, actor_state_data
		FROM `+p.tablePrefix+`actor_state
		WHERE
			actor_type = ?
			AND actor_id > ?
			AND (actor_state_expiration_time IS NULL OR actor_state_expiration_time > ?)
			AND workflow_labels IS NOT NULL
			AND `+workflowLabelExtract(labelField)+` = ?
		ORDER BY actor_id
		LIMIT ?`,
		actorType, "", p.clock.Now().UnixMilli(), labelValue, 101,
	)
	require.NoError(t, err)
	defer rows.Close()

	// Join the detail column of every plan step, which is where SQLite names the index it picked
	var plan strings.Builder
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		err = rows.Scan(&id, &parent, &notUsed, &detail)
		require.NoError(t, err)
		plan.WriteString(detail)
		plan.WriteString("; ")
	}
	err = rows.Err()
	require.NoError(t, err)
	return plan.String()
}

func TestPrefixSuccessor(t *testing.T) {
	tests := []struct {
		prefix    string
		want      string
		wantUpper bool
	}{
		{prefix: "", wantUpper: false},
		{prefix: "abc", want: "abd", wantUpper: true},
		{prefix: "francis.builtin.workflow.", want: "francis.builtin.workflow/", wantUpper: true},
		{prefix: "a\xff", want: "b", wantUpper: true},
		{prefix: "\xff\xff", wantUpper: false},
	}
	for _, tt := range tests {
		got, ok := prefixSuccessor(tt.prefix)
		assert.Equal(t, tt.wantUpper, ok, "prefix %q", tt.prefix)
		assert.Equal(t, tt.want, got, "prefix %q", tt.prefix)
	}
}

func TestSQLiteManagement(t *testing.T) {
	t.Run("the migration creates the created label index and a range listing uses it", func(t *testing.T) {
		p := initTestProvider(t, testutil.SQLiteConnString(t))

		// Enough rows that the planner has a reason to prefer the index over walking the actor type
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		for i := range 400 {
			err := p.SetState(t.Context(), ref.NewActorRef("W", fmt.Sprintf("actor-%03d", i)), []byte("data"), components.SetStateOpts{
				WorkflowLabels: &components.WorkflowLabels{Status: "running", Created: components.FormatWorkflowCreated(base.Add(time.Duration(i) * time.Hour))},
			})
			require.NoError(t, err)
		}

		// Refresh the planner statistics so the plan reflects the rows just written
		_, err := p.db.ExecContext(t.Context(), "ANALYZE")
		require.NoError(t, err)

		// The range query must name the created index in its plan
		// #nosec G202 -- the only concatenated values are the static table prefix and a fixed label field name, not user input
		rows, err := p.db.QueryContext(t.Context(),
			`EXPLAIN QUERY PLAN
			SELECT actor_id FROM `+p.tablePrefix+`actor_state
			WHERE actor_type = ? AND actor_id > ? AND workflow_labels IS NOT NULL
				AND `+workflowLabelExtract(components.WorkflowLabelCreated)+` >= ?
				AND `+workflowLabelExtract(components.WorkflowLabelCreated)+` < ?
			ORDER BY actor_id LIMIT 101`,
			"W", "", components.FormatWorkflowCreated(base.Add(10*time.Hour)), components.FormatWorkflowCreated(base.Add(12*time.Hour)),
		)
		require.NoError(t, err)
		defer rows.Close()
		var plan strings.Builder
		for rows.Next() {
			var id, parent, notUsed int
			var detail string
			err = rows.Scan(&id, &parent, &notUsed, &detail)
			require.NoError(t, err)
			plan.WriteString(detail)
			plan.WriteString("; ")
		}
		err = rows.Err()
		require.NoError(t, err)
		assert.Contains(t, plan.String(), "francis_actor_state_wf_created_idx")

		// The listing returns exactly the rows in the half-open range
		res, err := p.ListStates(t.Context(), components.ListStatesReq{
			ActorType:   "W",
			CreatedFrom: base.Add(10 * time.Hour),
			CreatedTo:   base.Add(12 * time.Hour),
		})
		require.NoError(t, err)
		require.Len(t, res.States, 2)
		assert.Equal(t, "actor-010", res.States[0].ActorID)
		assert.Equal(t, "actor-011", res.States[1].ActorID)
		require.NotNil(t, res.States[0].WorkflowLabels)
		assert.Equal(t, "running", res.States[0].WorkflowLabels.Status)
	})

	t.Run("overwriting state keeps its events and garbage collection removes them", func(t *testing.T) {
		p := initTestProvider(t, testutil.SQLiteConnString(t))
		aRef := ref.NewActorRef("W", "wf-1")

		countEvents := func() int {
			var n int
			// #nosec G202 -- the only concatenated value is the static table prefix, not user input
			err := p.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+p.tablePrefix+"workflow_events").Scan(&n)
			require.NoError(t, err)
			return n
		}

		// Write state with events, then overwrite it without events: the upsert must not fire the delete trigger
		err := p.SetState(t.Context(), aRef, []byte("v1"), components.SetStateOpts{
			TTL:          time.Minute,
			AppendEvents: []components.WorkflowEvent{{Seq: 1, Time: p.Now(), Kind: "start"}, {Seq: 2, Time: p.Now(), Kind: "step"}},
		})
		require.NoError(t, err)
		err = p.SetState(t.Context(), aRef, []byte("v2"), components.SetStateOpts{TTL: time.Minute})
		require.NoError(t, err)
		assert.Equal(t, 2, countEvents())

		// Once the state expires, the garbage collector's delete removes the events through the trigger
		err = p.AdvanceClock(2 * time.Minute)
		require.NoError(t, err)
		err = p.CleanupExpired(t.Context())
		require.NoError(t, err)
		assert.Equal(t, 0, countEvents())
	})

	t.Run("runtime membership follows the provider clock", func(t *testing.T) {
		p := initTestProvider(t, testutil.SQLiteConnString(t))

		// While the lease is live, the runtime ID cannot be claimed from another address
		_, err := p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{RuntimeID: "r1", Address: "a1", TTL: 10 * time.Second})
		require.NoError(t, err)
		_, err = p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{RuntimeID: "r1", Address: "a2", TTL: 10 * time.Second})
		require.ErrorIs(t, err, components.ErrRuntimeIDInUse)

		// After the lease expires, another address can take the ID, and the expired record is not listed
		err = p.AdvanceClock(11 * time.Second)
		require.NoError(t, err)
		list, err := p.ListRuntimes(t.Context())
		require.NoError(t, err)
		assert.Empty(t, list)
		_, err = p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{RuntimeID: "r1", Address: "a2", TTL: 10 * time.Second})
		require.NoError(t, err)

		// Unregistering from the wrong address is a no-op
		err = p.UnregisterRuntime(t.Context(), "r1", "a1")
		require.NoError(t, err)
		list, err = p.ListRuntimes(t.Context())
		require.NoError(t, err)
		require.Len(t, list, 1)
		assert.Equal(t, "a2", list[0].Address)
		// Times are stored with millisecond precision
		assert.WithinDuration(t, p.Now().Add(10*time.Second), list[0].ExpiresAt, time.Millisecond)
	})
}

func TestRuntimeMembershipSharedDatabase(t *testing.T) {
	// Two providers on the same database file stand in for two runtime replicas on the same machine
	connString := "file:" + filepath.Join(t.TempDir(), "shared.db") + "?_pragma=busy_timeout(5000)"
	a := initTestProvider(t, connString)
	b := initTestProvider(t, connString)

	// Register one runtime through each provider
	_, err := a.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{RuntimeID: "rt-a", Address: "127.0.0.1:7400", TTL: time.Minute})
	require.NoError(t, err)
	_, err = b.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{RuntimeID: "rt-b", Address: "127.0.0.1:7410", TTL: time.Minute})
	require.NoError(t, err)

	t.Run("each replica sees the other", func(t *testing.T) {
		for _, p := range []*SQLiteProvider{a, b} {
			runtimes, lErr := p.ListRuntimes(t.Context())
			require.NoError(t, lErr)
			require.Len(t, runtimes, 2)
			assert.Equal(t, "rt-a", runtimes[0].RuntimeID)
			assert.Equal(t, "127.0.0.1:7400", runtimes[0].Address)
			assert.Equal(t, "rt-b", runtimes[1].RuntimeID)
			assert.Equal(t, "127.0.0.1:7410", runtimes[1].Address)
		}
	})

	t.Run("a live runtime ID cannot be claimed from another address", func(t *testing.T) {
		_, rErr := b.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{RuntimeID: "rt-a", Address: "127.0.0.1:7410", TTL: time.Minute})
		require.ErrorIs(t, rErr, components.ErrRuntimeIDInUse)

		// Renewing from the same address still works
		_, rErr = a.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{RuntimeID: "rt-a", Address: "127.0.0.1:7400", TTL: time.Minute})
		require.NoError(t, rErr)
	})

	t.Run("unregistering is visible to the other replica", func(t *testing.T) {
		rErr := b.UnregisterRuntime(t.Context(), "rt-b", "127.0.0.1:7410")
		require.NoError(t, rErr)

		runtimes, rErr := a.ListRuntimes(t.Context())
		require.NoError(t, rErr)
		require.Len(t, runtimes, 1)
		assert.Equal(t, "rt-a", runtimes[0].RuntimeID)
	})
}

// SetFeatureFloor implements comptesting.LegacyReleaseWriter
func (s *SQLiteProvider) SetFeatureFloor(ctx context.Context, floor components.FeatureLevel) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.ExecContext(ctx, "UPDATE "+s.tablePrefix+"cluster_config SET feature_floor = ? WHERE cluster_config_id = 1", int(floor))
	return err
}

// InsertLegacyHost implements comptesting.LegacyReleaseWriter
func (s *SQLiteProvider) InsertLegacyHost(ctx context.Context, hostID string, address string) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO `+s.tablePrefix+`hosts (host_id, host_address, host_last_health_check) VALUES (?, ?, ?)`,
		hostID, address, s.clock.Now().UnixMilli(),
	)
	return mapFeatureLevelError(err)
}

// TouchLegacyHost implements comptesting.LegacyReleaseWriter
func (s *SQLiteProvider) TouchLegacyHost(ctx context.Context, hostID string) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.ExecContext(ctx,
		`UPDATE `+s.tablePrefix+`hosts SET host_last_health_check = ? WHERE host_id = ?`,
		s.clock.Now().UnixMilli(), hostID,
	)
	return mapFeatureLevelError(err)
}

// UpsertLegacyRuntime implements comptesting.LegacyReleaseWriter
func (s *SQLiteProvider) UpsertLegacyRuntime(ctx context.Context, runtimeID string, address string, ttl time.Duration) error {
	now := s.clock.Now()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO `+s.tablePrefix+`runtimes (runtime_id, runtime_address, runtime_last_heartbeat, runtime_expires_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT (runtime_id) DO UPDATE SET
			runtime_address = excluded.runtime_address,
			runtime_last_heartbeat = excluded.runtime_last_heartbeat,
			runtime_expires_at = excluded.runtime_expires_at`,
		runtimeID, address, now.UnixMilli(), now.Add(ttl).UnixMilli(),
	)
	return mapFeatureLevelError(err)
}

// DeleteLegacyHost implements comptesting.LegacyReleaseWriter
func (s *SQLiteProvider) DeleteLegacyHost(ctx context.Context, hostID string) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.ExecContext(ctx, `DELETE FROM `+s.tablePrefix+`hosts WHERE host_id = ?`, hostID)
	return err
}

// DeleteLegacyRuntime implements comptesting.LegacyReleaseWriter
func (s *SQLiteProvider) DeleteLegacyRuntime(ctx context.Context, runtimeID string, address string) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.ExecContext(ctx, `DELETE FROM `+s.tablePrefix+`runtimes WHERE runtime_id = ? AND runtime_address = ?`, runtimeID, address)
	return err
}
