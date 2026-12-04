package standalone

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"slices"
	"sync/atomic"
	"time"
	"uuid"

	sqlinstrument "github.com/italypaleale/go-sql-utils/instrument"
	postgresinstrument "github.com/italypaleale/go-sql-utils/instrument/postgres"
	"github.com/italypaleale/go-sql-utils/migrations"
	postgresmigrations "github.com/italypaleale/go-sql-utils/migrations/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"k8s.io/utils/clock"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/internal/eventsql"
	"github.com/italypaleale/francis/components/standalone/internal"
	"github.com/italypaleale/francis/internal/utils"
)

//go:embed migrations/postgres/*.sql
var postgresMigrations embed.FS

// StandalonePostgresBacked keeps working data in memory and persists changes to PostgreSQL
// Persisted state survives process restarts
type StandalonePostgresBacked struct {
	*internal.Provider

	instanceID string
	db         *pgxpool.Pool
	ownsDB     bool
	closed     atomic.Bool
	timeout    time.Duration
	log        *slog.Logger

	// Prepended to the name of a table or other schema objects to reference it in a query
	tablePrefix string
	// Prefix alone, without the schema
	namePrefix string
	// Schema containing the provider's objects (unquoted), or empty to rely on the connection's search_path
	schema string
}

// StandalonePostgresOptions contains options for creating a StandalonePostgresBacked provider
type StandalonePostgresOptions struct {
	components.ProviderOptions

	// ConnectionString allows the provider to establish and own a PostgreSQL connection pool
	ConnectionString string

	// DB is an existing caller-owned PostgreSQL connection pool
	// Either DB or ConnectionString is required
	DB *pgxpool.Pool

	// Timeout sets the limit for database queries
	// The default is 5 seconds
	Timeout time.Duration

	// Clock, used to pass a mock one for testing
	Clock clock.WithTicker

	// Interval at which to purge expired state from memory
	// Default is 5 minutes
	// Set to a negative value to disable
	CleanupInterval time.Duration

	// Prefix added to the name of every table (and other schema object) used by the provider
	// When set, tables are named "<prefix>_<table>", e.g. with prefix "francis" the hosts table is "francis_hosts"
	// Defaults to "francis" when empty
	TablePrefix string

	// Schema that contains every table and other schema objects used by the provider
	// The schema must already exist
	// When empty, objects are resolved using the connection's search_path
	Schema string

	// QueryLog controls optional SQL statement logging when this constructor opens the connection pool
	// Callers that pass DB are responsible for configuring its statement tracing and logging
	QueryLog components.QueryLogConfig

	// OperationLog is applied by the host and runtime provider factory
	// Direct callers of this low-level constructor can apply it explicitly with instrument.WrapProvider
	OperationLog components.OperationLogConfig
}

const defaultPostgresTimeout = 5 * time.Second

// NewStandalonePostgresBacked creates a new in-memory ActorProvider backed by PostgreSQL
func NewStandalonePostgresBacked(log *slog.Logger, opts StandalonePostgresOptions, providerConfig components.ProviderConfig) (*StandalonePostgresBacked, error) {
	if opts.DB == nil && opts.ConnectionString == "" {
		return nil, errors.New("DB or ConnectionString is required")
	}

	timeout := opts.Timeout
	if timeout == 0 {
		timeout = defaultPostgresTimeout
	}

	s := &StandalonePostgresBacked{
		instanceID: uuid.NewV7().String(),
		db:         opts.DB,
		timeout:    timeout,
		log:        log,
		namePrefix: resolveTablePrefix(opts.TablePrefix),
		schema:     opts.Schema,
	}

	// Queries qualify every object with the schema, because the search_path can't be changed on a connection that may be shared with the app
	s.tablePrefix = s.namePrefix
	if s.schema != "" {
		s.tablePrefix = pgx.Identifier{s.schema}.Sanitize() + "." + s.namePrefix
	}

	// Open an instrumented pool when the caller supplied a connection string
	if s.db == nil {
		cfg, err := pgxpool.ParseConfig(opts.ConnectionString)
		if err != nil {
			return nil, fmt.Errorf("connection string for Postgres is not valid: %w", err)
		}
		cfg.ConnConfig.Tracer = postgresinstrument.NewTracer(&sqlinstrument.Options{
			Log:               log,
			QueryLog:          opts.QueryLog.Enabled,
			IncludeParameters: opts.QueryLog.IncludeParameters,
			SlowThreshold:     opts.QueryLog.SlowThreshold,
		}, cfg.ConnConfig.Tracer)

		connCtx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		s.db, err = pgxpool.NewWithConfig(connCtx, cfg)
		if err != nil {
			return nil, fmt.Errorf("failed to connect to Postgres database: %w", err)
		}
		s.ownsDB = true
	}

	// Create the core provider with this as the persistence hook
	p, err := internal.NewProvider(log, internal.ProviderOptions{
		ProviderOptions: opts.ProviderOptions,
		Clock:           opts.Clock,
		CleanupInterval: opts.CleanupInterval,
		PersistHook:     s,
	}, providerConfig)
	if err != nil {
		if s.ownsDB {
			s.db.Close()
		}
		return nil, err
	}
	s.Provider = p

	return s, nil
}

// Close releases the connection pool established by this provider
func (s *StandalonePostgresBacked) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	if !s.ownsDB || s.db == nil {
		return nil
	}

	// Close only an internally-created pool because injected pools remain caller-owned
	s.db.Close()
	return nil
}

func (s *StandalonePostgresBacked) Init(ctx context.Context) error {
	// Run migrations
	err := s.runMigrations(ctx)
	if err != nil {
		return fmt.Errorf("failed to run migrations: %w", err)
	}

	// Load all data from DB into memory
	err = s.loadFromDB(ctx)
	if err != nil {
		return fmt.Errorf("failed to load data from database: %w", err)
	}

	// Load the cluster feature floor, which must survive restarts because it never decreases
	err = s.loadFeatureFloor(ctx)
	if err != nil {
		return err
	}

	return nil
}

func (s *StandalonePostgresBacked) runMigrations(ctx context.Context) error {
	m := postgresmigrations.Migrations{
		DB:                s.db,
		MetadataTableName: s.tablePrefix + "metadata",
		MetadataKey:       "migrations-version",
	}

	// Get all migration scripts
	entries, err := postgresMigrations.ReadDir("migrations/postgres")
	if err != nil {
		return fmt.Errorf("error while loading migration scripts: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		names = append(names, e.Name())
	}
	slices.Sort(names)

	migrationFns := make([]migrations.MigrationFn, len(names))
	for i, name := range names {
		data, err := postgresMigrations.ReadFile(path.Join("migrations/postgres", name))
		if err != nil {
			return fmt.Errorf("error reading migration script '%s': %w", name, err)
		}

		// Apply the table prefix to the script's "%s" and "%p" placeholders
		script := applyTablePrefix(string(data), s.tablePrefix, s.namePrefix)

		migrationFns[i] = func(ctx context.Context) error {
			s.log.InfoContext(ctx, "Performing Postgres database migration", slog.String("migration", name))
			_, err := m.DB.Exec(ctx, script)
			if err != nil {
				return fmt.Errorf("failed to perform migration '%s': %w", name, err)
			}
			return nil
		}
	}

	// Execute the migrations
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	return m.Perform(queryCtx, migrationFns, s.log)
}

// Run executes the standalone provider while maintaining a database owner lease so external CLI restores refuse to split-brain a running runtime
func (s *StandalonePostgresBacked) Run(ctx context.Context) error {
	err := s.writeOwnerLease(ctx)
	if err != nil {
		s.log.WarnContext(ctx, "Failed to write standalone owner lease", slog.Any("error", err))
	}
	defer s.clearOwnerLease()

	leaseCtx, stopLease := context.WithCancel(ctx)
	leaseDone := make(chan struct{})
	go func() {
		defer close(leaseDone)
		ticker := s.Clock.NewTicker(standaloneOwnerLeaseRenew)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C():
				rErr := s.writeOwnerLease(leaseCtx)
				if rErr != nil && leaseCtx.Err() == nil {
					s.log.WarnContext(leaseCtx, "Failed to renew standalone owner lease", slog.Any("error", rErr))
				}
			case <-leaseCtx.Done():
				return
			}
		}
	}()

	err = s.Provider.Run(ctx)
	stopLease()
	<-leaseDone
	return err
}

func (s *StandalonePostgresBacked) writeOwnerLease(ctx context.Context) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.Exec(queryCtx,
		`INSERT INTO `+s.tablePrefix+`metadata (key, value)
		VALUES ($1, $2 || '|' || ((EXTRACT(EPOCH FROM (now() AT TIME ZONE 'utc')) * 1000)::bigint + $3)::text)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
		standaloneOwnerLeaseMetadataKey, s.instanceID, standaloneOwnerLeaseTTL.Milliseconds(),
	)
	return err
}

func (s *StandalonePostgresBacked) clearOwnerLease() {
	queryCtx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, _ = s.db.Exec(queryCtx,
		`DELETE FROM `+s.tablePrefix+`metadata WHERE key = $1 AND value LIKE $2`,
		standaloneOwnerLeaseMetadataKey, s.instanceID+"|%",
	)
}

func (s *StandalonePostgresBacked) loadFromDB(ctx context.Context) error {
	s.Mu.Lock()
	defer s.Mu.Unlock()

	s.StateMu.Lock()
	defer s.StateMu.Unlock()

	// Read all tables inside one read-only transaction
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return fmt.Errorf("failed to begin read transaction: %w", err)
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(ctx, s.timeout)
		_ = tx.Rollback(rollbackCtx)
		cancel()
	}()

	// Load hosts
	err = s.loadHosts(ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to load hosts: %w", err)
	}

	// Load host actor types
	err = s.loadHostActorTypes(ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to load host actor types: %w", err)
	}

	// Load active actors
	err = s.loadActiveActors(ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to load active actors: %w", err)
	}

	// Load alarms
	err = s.loadAlarms(ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to load alarms: %w", err)
	}

	// Load dead jobs
	err = s.loadTerminalJobs(ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to load dead jobs: %w", err)
	}

	// Load actor state
	err = s.loadActorState(ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to load actor state: %w", err)
	}

	// Load workflow events
	err = s.loadWorkflowEvents(ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to load workflow events: %w", err)
	}

	// Load consumed join tokens
	err = s.loadConsumedJoinTokens(ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to load consumed join tokens: %w", err)
	}

	return nil
}

func (s *StandalonePostgresBacked) loadHosts(ctx context.Context, tx pgx.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.Query(queryCtx, "SELECT host_id, host_address, host_last_health_check FROM "+s.tablePrefix+"hosts")
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var h internal.Host
		err = rows.Scan(&h.ID, &h.Address, &h.LastHealthCheck)
		if err != nil {
			return err
		}
		s.Hosts[h.ID] = &h
		s.HostsByAddress[h.Address] = h.ID
	}

	err = rows.Err()
	if err != nil {
		return err
	}

	return nil
}

func (s *StandalonePostgresBacked) loadHostActorTypes(ctx context.Context, tx pgx.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.Query(queryCtx, "SELECT host_id, actor_type, actor_idle_timeout, actor_concurrency_limit, actor_completed_job_retention, actor_dead_lettered_job_retention FROM "+s.tablePrefix+"host_actor_types")
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			hat                  internal.HostActorType
			idleTimeoutMs        int64
			completedRetentionMs int64
			deadRetentionMs      int64
		)
		err = rows.Scan(&hat.HostID, &hat.ActorType, &idleTimeoutMs, &hat.ConcurrencyLimit, &completedRetentionMs, &deadRetentionMs)
		if err != nil {
			return err
		}

		hat.IdleTimeout = time.Duration(idleTimeoutMs) * time.Millisecond
		hat.CompletedJobRetention = time.Duration(completedRetentionMs) * time.Millisecond
		hat.DeadLetteredJobRetention = time.Duration(deadRetentionMs) * time.Millisecond
		if s.HostActorTypes[hat.HostID] == nil {
			s.HostActorTypes[hat.HostID] = make([]*internal.HostActorType, 0)
		}
		s.HostActorTypes[hat.HostID] = append(s.HostActorTypes[hat.HostID], &hat)
	}

	err = rows.Err()
	if err != nil {
		return err
	}

	return nil
}

func (s *StandalonePostgresBacked) loadActiveActors(ctx context.Context, tx pgx.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.Query(queryCtx, "SELECT actor_type, actor_id, host_id, actor_idle_timeout, actor_activation FROM "+s.tablePrefix+"active_actors")
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			aa            internal.ActiveActor
			idleTimeoutMs int64
		)
		err = rows.Scan(&aa.ActorType, &aa.ActorID, &aa.HostID, &idleTimeoutMs, &aa.Activation)
		if err != nil {
			return err
		}
		aa.IdleTimeout = time.Duration(idleTimeoutMs) * time.Millisecond
		key := internal.NewActorKey(aa.ActorType, aa.ActorID)
		s.ActiveActors[key] = &aa
	}

	err = rows.Err()
	if err != nil {
		return err
	}

	return nil
}

func (s *StandalonePostgresBacked) loadAlarms(ctx context.Context, tx pgx.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.Query(queryCtx, `
		SELECT
			alarm_id, actor_type, actor_id, alarm_name, alarm_due_time,
			alarm_interval, alarm_cron, alarm_ttl_time, alarm_data,
			alarm_lease_id, alarm_lease_expiration_time, alarm_kind, job_method
		FROM `+s.tablePrefix+`alarms
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			a         internal.Alarm
			interval  *string
			cron      *string
			ttl       *time.Time
			data      []byte
			leaseID   *string
			leaseExp  *time.Time
			kind      *string
			jobMethod *string
		)

		err = rows.Scan(
			&a.ID, &a.ActorType, &a.ActorID, &a.Name, &a.DueTime,
			&interval, &cron, &ttl, &data, &leaseID, &leaseExp, &kind, &jobMethod,
		)
		if err != nil {
			return err
		}

		if interval != nil {
			a.Interval = *interval
		}
		if cron != nil {
			a.Cron = *cron
		}
		if ttl != nil {
			a.TTL = ttl
		}
		if len(data) > 0 {
			a.Data = data
		}
		if leaseID != nil {
			a.LeaseID = leaseID
		}
		if leaseExp != nil {
			a.LeaseExpiration = leaseExp
		}
		if kind != nil {
			a.Kind = *kind
		}
		if jobMethod != nil {
			a.JobMethod = *jobMethod
		}

		key := a.GetAlarmKey()
		s.Alarms[key] = &a
		s.AlarmsByID[a.ID] = &a
	}

	err = rows.Err()
	if err != nil {
		return err
	}

	return nil
}

func (s *StandalonePostgresBacked) loadTerminalJobs(ctx context.Context, tx pgx.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.Query(queryCtx, `
		SELECT
			job_id, actor_type, actor_id, job_method, job_data,
			job_status, attempts, last_error, ended_at, original_due, job_interval, job_cron, expiration_time
		FROM `+s.tablePrefix+`terminal_jobs
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			d         internal.TerminalJob
			data      []byte
			lastError *string
			interval  *string
			cron      *string
			exp       *time.Time
		)

		err = rows.Scan(
			&d.JobID, &d.ActorType, &d.ActorID, &d.Method, &data,
			&d.Status, &d.Attempts, &lastError, &d.EndedAt, &d.OriginalDue, &interval, &cron, &exp,
		)
		if err != nil {
			return err
		}

		if len(data) > 0 {
			d.Data = data
		}
		if lastError != nil {
			d.LastError = *lastError
		}
		if interval != nil {
			d.Interval = *interval
		}
		if cron != nil {
			d.Cron = *cron
		}
		if exp != nil {
			d.Expiration = new(*exp)
		}

		s.TerminalJobs[d.JobID] = &d
	}

	err = rows.Err()
	if err != nil {
		return err
	}

	return nil
}

func (s *StandalonePostgresBacked) loadActorState(ctx context.Context, tx pgx.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.Query(queryCtx, "SELECT actor_type, actor_id, actor_state_data, actor_state_expiration_time, workflow_labels FROM "+s.tablePrefix+"actor_state")
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			actorType, actorID string
			data               []byte
			exp                *time.Time
			labels             sql.NullString
		)

		err = rows.Scan(&actorType, &actorID, &data, &exp, &labels)
		if err != nil {
			return err
		}

		entry := &internal.StateEntry{
			Data:           data,
			Expiration:     exp,
			WorkflowLabels: decodeWorkflowLabels(labels),
		}

		key := internal.NewActorKey(actorType, actorID)
		s.ActorState[key] = entry
	}

	err = rows.Err()
	if err != nil {
		return err
	}

	return nil
}

func (s *StandalonePostgresBacked) loadWorkflowEvents(ctx context.Context, tx pgx.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// Rows are read in sequence order, so each actor's history is appended already sorted
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.Query(queryCtx, "SELECT actor_type, actor_id, event_seq, event_time, event_kind, event_data FROM "+s.tablePrefix+"workflow_events ORDER BY actor_type, actor_id, event_seq")
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			actorType, actorID string
			ev                 components.WorkflowEvent
		)

		err = rows.Scan(&actorType, &actorID, &ev.Seq, &ev.Time, &ev.Kind, &ev.Data)
		if err != nil {
			return err
		}

		key := internal.NewActorKey(actorType, actorID)
		s.WorkflowEvents[key] = append(s.WorkflowEvents[key], ev)
	}

	err = rows.Err()
	if err != nil {
		return err
	}

	return nil
}

// PersistChanges implements PersistHook.
func (s *StandalonePostgresBacked) PersistChanges(ctx context.Context, changes *internal.Changes) error {
	if changes.IsEmpty() {
		return nil
	}

	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	tx, err := s.db.Begin(queryCtx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	var committed bool
	defer func() {
		if committed {
			return
		}
		rollbackCtx, rollbackCancel := context.WithTimeout(ctx, s.timeout)
		rollbackErr := tx.Rollback(rollbackCtx)
		rollbackCancel()
		if rollbackErr != nil {
			s.log.WarnContext(ctx, "Error while rolling back transaction", slog.Any("error", rollbackErr))
		}
	}()

	err = s.applyChangesToTx(queryCtx, tx, changes)
	if err != nil {
		return err
	}

	err = tx.Commit(queryCtx)
	if err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	// Set committed to true to prevent a rollback
	committed = true

	return nil
}

func (s *StandalonePostgresBacked) applyChangesToTx(ctx context.Context, tx pgx.Tx, changes *internal.Changes) error {
	// Process host changes
	err := s.persistHostChanges(ctx, tx, changes)
	if err != nil {
		return err
	}

	// Process host actor type changes
	err = s.persistHostActorTypeChanges(ctx, tx, changes)
	if err != nil {
		return err
	}

	// Process active actor changes
	err = s.persistActiveActorChanges(ctx, tx, changes)
	if err != nil {
		return err
	}

	// Process alarm changes
	err = s.persistAlarmChanges(ctx, tx, changes)
	if err != nil {
		return err
	}

	// Process dead job changes
	err = s.persistTerminalJobChanges(ctx, tx, changes)
	if err != nil {
		return err
	}

	// Process actor state changes
	err = s.persistActorStateChanges(ctx, tx, changes)
	if err != nil {
		return err
	}

	// Process workflow event changes
	err = s.persistWorkflowEventChanges(ctx, tx, changes)
	if err != nil {
		return err
	}

	// Process consumed join token changes
	return s.persistConsumedJoinTokenChanges(ctx, tx, changes)
}

type postgresRestoreTx struct {
	s  *StandalonePostgresBacked
	tx pgx.Tx
}

func (r *postgresRestoreTx) PersistBatch(ctx context.Context, changes *internal.Changes) error {
	return r.s.applyChangesToTx(ctx, r.tx, changes)
}

func (r *postgresRestoreTx) Commit(ctx context.Context) error {
	err := r.tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("failed to commit restore transaction: %w", err)
	}

	return nil
}

func (r *postgresRestoreTx) Rollback(ctx context.Context) {
	rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.s.timeout)
	_ = r.tx.Rollback(rollbackCtx)
	cancel()
}

// BeginRestore opens a single rollback-safe transaction for Restore, refusing when another standalone runtime owns the database and wiping persistent tables in bulk
func (s *StandalonePostgresBacked) BeginRestore(ctx context.Context) (internal.RestoreTx, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to begin restore transaction: %w", err)
	}

	var (
		leaseVal string
		nowMs    int64
	)
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err = tx.QueryRow(ctx,
		`SELECT value, (EXTRACT(EPOCH FROM (now() AT TIME ZONE 'utc')) * 1000)::bigint
		FROM `+s.tablePrefix+`metadata
		WHERE key = $1
		FOR UPDATE`,
		standaloneOwnerLeaseMetadataKey,
	).Scan(&leaseVal, &nowMs)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.timeout)
		_ = tx.Rollback(rollbackCtx)
		cancel()
		return nil, fmt.Errorf("failed to check standalone owner lease: %w", err)
	}
	if err == nil {
		ownerID, expMs, ok := parseOwnerLeaseValue(leaseVal)
		if ok && ownerID != s.instanceID && expMs >= nowMs {
			rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.timeout)
			_ = tx.Rollback(rollbackCtx)
			cancel()
			return nil, components.ErrStandaloneRuntimeActive
		}
	}

	for _, table := range []string{"workflow_events", "actor_state", "terminal_jobs", "alarms"} {
		// #nosec G202 -- the only concatenated values are static table prefixes and table names, not user input
		_, err = tx.Exec(ctx, "DELETE FROM "+s.tablePrefix+table)
		if err != nil {
			rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.timeout)
			_ = tx.Rollback(rollbackCtx)
			cancel()
			return nil, fmt.Errorf("failed to wipe table %s: %w", table, err)
		}
	}

	return &postgresRestoreTx{s: s, tx: tx}, nil
}

func (s *StandalonePostgresBacked) loadConsumedJoinTokens(ctx context.Context, tx pgx.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	nowUTC := s.Clock.Now().UTC()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.Query(queryCtx, "SELECT join_token, expires_at FROM "+s.tablePrefix+"consumed_join_tokens WHERE expires_at >= $1", nowUTC)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			token     string
			expiresAt time.Time
		)
		err = rows.Scan(&token, &expiresAt)
		if err != nil {
			return err
		}
		s.ConsumedJoinTokens[token] = expiresAt.UTC()
	}

	return rows.Err()
}

func (s *StandalonePostgresBacked) persistConsumedJoinTokenChanges(ctx context.Context, tx pgx.Tx, changes *internal.Changes) error {
	for _, token := range changes.ConsumedJoinTokens.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx, "DELETE FROM "+s.tablePrefix+"consumed_join_tokens WHERE join_token = $1", token)
		if err != nil {
			return fmt.Errorf("failed to delete consumed join token: %w", err)
		}
	}

	for _, jtc := range changes.ConsumedJoinTokens.Set {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx,
			`INSERT INTO `+s.tablePrefix+`consumed_join_tokens (join_token, expires_at)
			VALUES ($1, $2)
			ON CONFLICT (join_token) DO UPDATE SET expires_at = EXCLUDED.expires_at`,
			jtc.Token, jtc.ExpiresAt.UTC(),
		)
		if err != nil {
			return fmt.Errorf("failed to persist consumed join token: %w", err)
		}
	}

	return nil
}

func (s *StandalonePostgresBacked) persistHostChanges(ctx context.Context, tx pgx.Tx, changes *internal.Changes) error {
	// Deletes
	for _, hostID := range changes.Hosts.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx, "DELETE FROM "+s.tablePrefix+"hosts WHERE host_id = $1", hostID)
		if err != nil {
			return fmt.Errorf("failed to delete host %s: %w", hostID, err)
		}
	}

	// Upserts
	for _, hc := range changes.Hosts.Set {
		h := hc.Value
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx,
			`INSERT INTO `+s.tablePrefix+`hosts (host_id, host_address, host_last_health_check)
			VALUES ($1, $2, $3)
			ON CONFLICT(host_id) DO UPDATE SET
				host_address = EXCLUDED.host_address,
				host_last_health_check = EXCLUDED.host_last_health_check`,
			h.ID, h.Address, h.LastHealthCheck.UTC(),
		)
		if err != nil {
			return fmt.Errorf("failed to upsert host %s: %w", h.ID, err)
		}
	}

	return nil
}

func (s *StandalonePostgresBacked) persistHostActorTypeChanges(ctx context.Context, tx pgx.Tx, changes *internal.Changes) error {
	// Deletes
	for _, key := range changes.HostActorTypes.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx,
			"DELETE FROM "+s.tablePrefix+"host_actor_types WHERE host_id = $1 AND actor_type = $2",
			key.HostID, key.ActorType,
		)
		if err != nil {
			return fmt.Errorf("failed to delete host actor type: %w", err)
		}
	}

	// Upserts
	for _, hat := range changes.HostActorTypes.Set {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx,
			`INSERT INTO `+s.tablePrefix+`host_actor_types (
				host_id, actor_type, actor_idle_timeout, actor_concurrency_limit, actor_completed_job_retention, actor_dead_lettered_job_retention)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT(host_id, actor_type) DO UPDATE SET
				actor_idle_timeout = EXCLUDED.actor_idle_timeout,
				actor_concurrency_limit = EXCLUDED.actor_concurrency_limit,
				actor_completed_job_retention = EXCLUDED.actor_completed_job_retention,
				actor_dead_lettered_job_retention = EXCLUDED.actor_dead_lettered_job_retention`,
			hat.HostID, hat.ActorType, hat.IdleTimeout.Milliseconds(), hat.ConcurrencyLimit,
			utils.RetentionMilliseconds(hat.CompletedJobRetention), utils.RetentionMilliseconds(hat.DeadLetteredJobRetention),
		)
		if err != nil {
			return fmt.Errorf("failed to upsert host actor type: %w", err)
		}
	}

	return nil
}

func (s *StandalonePostgresBacked) persistActiveActorChanges(ctx context.Context, tx pgx.Tx, changes *internal.Changes) error {
	// Deletes
	for _, key := range changes.ActiveActors.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx,
			"DELETE FROM "+s.tablePrefix+"active_actors WHERE actor_type = $1 AND actor_id = $2",
			key.ActorType, key.ActorID,
		)
		if err != nil {
			return fmt.Errorf("failed to delete active actor: %w", err)
		}
	}

	// Upserts
	for _, aac := range changes.ActiveActors.Set {
		aa := aac.Value
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx,
			`INSERT INTO `+s.tablePrefix+`active_actors (actor_type, actor_id, host_id, actor_idle_timeout, actor_activation)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT(actor_type, actor_id) DO UPDATE SET
				host_id = EXCLUDED.host_id,
				actor_idle_timeout = EXCLUDED.actor_idle_timeout,
				actor_activation = EXCLUDED.actor_activation`,
			aa.ActorType, aa.ActorID, aa.HostID, aa.IdleTimeout.Milliseconds(), aa.Activation.UTC(),
		)
		if err != nil {
			return fmt.Errorf("failed to upsert active actor: %w", err)
		}
	}

	return nil
}

func (s *StandalonePostgresBacked) persistAlarmChanges(ctx context.Context, tx pgx.Tx, changes *internal.Changes) error {
	// Deletes
	for _, alarmID := range changes.Alarms.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx, "DELETE FROM "+s.tablePrefix+"alarms WHERE alarm_id = $1", alarmID)
		if err != nil {
			return fmt.Errorf("failed to delete alarm %s: %w", alarmID, err)
		}
	}

	// Upserts
	for _, ac := range changes.Alarms.Set {
		a := ac.Value
		var (
			intervalVal, leaseIDVal any
			ttlVal, leaseExpVal     any
			cronVal, jobMethodVal   any
		)

		if a.Interval != "" {
			intervalVal = a.Interval
		}
		if a.Cron != "" {
			cronVal = a.Cron
		}
		if a.TTL != nil {
			ttlVal = a.TTL.UTC()
		}
		if a.LeaseID != nil {
			leaseIDVal = *a.LeaseID
		}
		if a.LeaseExpiration != nil {
			leaseExpVal = a.LeaseExpiration.UTC()
		}
		kind := a.Kind
		if kind == "" {
			kind = "alarm"
		}
		if a.JobMethod != "" {
			jobMethodVal = a.JobMethod
		}

		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx,
			`INSERT INTO `+s.tablePrefix+`alarms (
				alarm_id, actor_type, actor_id, alarm_name, alarm_due_time,
			    alarm_interval, alarm_cron, alarm_ttl_time, alarm_data,
			    alarm_lease_id, alarm_lease_expiration_time, alarm_kind, job_method)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
			ON CONFLICT(alarm_id) DO UPDATE SET
				actor_type = EXCLUDED.actor_type,
				actor_id = EXCLUDED.actor_id,
				alarm_name = EXCLUDED.alarm_name,
				alarm_due_time = EXCLUDED.alarm_due_time,
			    alarm_interval = EXCLUDED.alarm_interval,
				alarm_cron = EXCLUDED.alarm_cron,
				alarm_ttl_time = EXCLUDED.alarm_ttl_time,
				alarm_data = EXCLUDED.alarm_data,
			    alarm_lease_id = EXCLUDED.alarm_lease_id,
				alarm_lease_expiration_time = EXCLUDED.alarm_lease_expiration_time,
				alarm_kind = EXCLUDED.alarm_kind,
				job_method = EXCLUDED.job_method`,
			a.ID, a.ActorType, a.ActorID, a.Name, a.DueTime.UTC(),
			intervalVal, cronVal, ttlVal, a.Data, leaseIDVal, leaseExpVal, kind, jobMethodVal,
		)
		if err != nil {
			return fmt.Errorf("failed to upsert alarm %s: %w", a.ID, err)
		}
	}

	return nil
}

func (s *StandalonePostgresBacked) persistTerminalJobChanges(ctx context.Context, tx pgx.Tx, changes *internal.Changes) error {
	// Deletes
	for _, jobID := range changes.TerminalJobs.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx, "DELETE FROM "+s.tablePrefix+"terminal_jobs WHERE job_id = $1", jobID)
		if err != nil {
			return fmt.Errorf("failed to delete terminal job %s: %w", jobID, err)
		}
	}

	// Upserts
	for _, dc := range changes.TerminalJobs.Set {
		d := dc.Value
		var (
			lastErrorVal         any
			intervalVal, cronVal any
		)
		if d.LastError != "" {
			lastErrorVal = d.LastError
		}
		if d.Interval != "" {
			intervalVal = d.Interval
		}
		if d.Cron != "" {
			cronVal = d.Cron
		}

		var expVal any
		if d.Expiration != nil {
			expVal = d.Expiration.UTC()
		}

		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx,
			`INSERT INTO `+s.tablePrefix+`terminal_jobs (
				job_id, actor_type, actor_id, job_method, job_data,
				job_status, attempts, last_error, ended_at, original_due, job_interval, job_cron, expiration_time)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
			ON CONFLICT(job_id) DO UPDATE SET
				actor_type = EXCLUDED.actor_type,
				actor_id = EXCLUDED.actor_id,
				job_method = EXCLUDED.job_method,
				job_data = EXCLUDED.job_data,
				job_status = EXCLUDED.job_status,
				attempts = EXCLUDED.attempts,
				last_error = EXCLUDED.last_error,
				ended_at = EXCLUDED.ended_at,
				original_due = EXCLUDED.original_due,
				job_interval = EXCLUDED.job_interval,
				job_cron = EXCLUDED.job_cron,
				expiration_time = EXCLUDED.expiration_time`,
			d.JobID, d.ActorType, d.ActorID, d.Method, d.Data,
			d.Status, d.Attempts, lastErrorVal, d.EndedAt.UTC(), d.OriginalDue.UTC(), intervalVal, cronVal, expVal,
		)
		if err != nil {
			return fmt.Errorf("failed to upsert terminal job %s: %w", d.JobID, err)
		}
	}

	return nil
}

func (s *StandalonePostgresBacked) persistActorStateChanges(ctx context.Context, tx pgx.Tx, changes *internal.Changes) error {
	// Deletes
	for _, key := range changes.ActorState.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx,
			"DELETE FROM "+s.tablePrefix+"actor_state WHERE actor_type = $1 AND actor_id = $2",
			key.ActorType, key.ActorID,
		)
		if err != nil {
			return fmt.Errorf("failed to delete actor state: %w", err)
		}

		// Workflow events never outlive the state they belong to
		err = s.deleteWorkflowEvents(ctx, tx, key)
		if err != nil {
			return err
		}
	}

	// Upserts
	for _, asc := range changes.ActorState.Set {
		key := asc.Key
		entry := asc.Value
		var expVal any
		if entry.Expiration != nil {
			expVal = entry.Expiration.UTC()
		}

		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.Exec(ctx,
			`INSERT INTO `+s.tablePrefix+`actor_state (actor_type, actor_id, actor_state_data, actor_state_expiration_time, workflow_labels)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT(actor_type, actor_id) DO UPDATE SET
				actor_state_data = EXCLUDED.actor_state_data,
				actor_state_expiration_time = EXCLUDED.actor_state_expiration_time,
				workflow_labels = EXCLUDED.workflow_labels`,
			key.ActorType, key.ActorID, entry.Data, expVal, encodeWorkflowLabels(entry.WorkflowLabels),
		)
		if err != nil {
			return fmt.Errorf("failed to upsert actor state: %w", err)
		}
	}

	return nil
}

func (s *StandalonePostgresBacked) persistWorkflowEventChanges(ctx context.Context, tx pgx.Tx, changes *internal.Changes) error {
	// Resets remove an actor's whole history, and run before the inserts that start the new one
	for _, key := range changes.WorkflowEvents.Reset {
		err := s.deleteWorkflowEvents(ctx, tx, key)
		if err != nil {
			return err
		}
	}

	// Inserts ignore events whose sequence number is already stored, so a retried write never duplicates them
	// Each actor's events are written in bulk rather than one statement per event, since a wide fan-out appends many of them at once
	for _, wc := range changes.WorkflowEvents.Insert {
		err := eventsql.InsertPostgres(ctx, tx, s.tablePrefix+"workflow_events", wc.Key.ActorType, wc.Key.ActorID, wc.Events)
		if err != nil {
			return fmt.Errorf("failed to insert workflow events: %w", err)
		}
	}

	return nil
}

// deleteWorkflowEvents removes every workflow event of an actor
func (s *StandalonePostgresBacked) deleteWorkflowEvents(ctx context.Context, tx pgx.Tx, key internal.ActorKey) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := tx.Exec(ctx,
		"DELETE FROM "+s.tablePrefix+"workflow_events WHERE actor_type = $1 AND actor_id = $2",
		key.ActorType, key.ActorID,
	)
	if err != nil {
		return fmt.Errorf("failed to delete workflow events: %w", err)
	}

	return nil
}
