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
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"uuid"

	sqlinstrument "github.com/italypaleale/go-sql-utils/instrument"
	sqliteinstrument "github.com/italypaleale/go-sql-utils/instrument/sqlite"
	"github.com/italypaleale/go-sql-utils/migrations"
	sqlitemigrations "github.com/italypaleale/go-sql-utils/migrations/sqlite"
	gosqlsqlite "github.com/italypaleale/go-sql-utils/sqlite"
	"k8s.io/utils/clock"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/internal/eventsql"
	"github.com/italypaleale/francis/components/standalone/internal"
	"github.com/italypaleale/francis/internal/utils"
)

//go:embed migrations/sqlite/*.sql
var sqliteMigrations embed.FS

// StandaloneSQLiteBacked keeps working data in memory and persists changes to SQLite
// Persisted state survives process restarts
type StandaloneSQLiteBacked struct {
	*internal.Provider

	instanceID  string
	db          *sql.DB
	ownsDB      bool
	closed      atomic.Bool
	timeout     time.Duration
	log         *slog.Logger
	tablePrefix string
}

// StandaloneSQLiteOptions contains options for creating a StandaloneSQLiteBacked provider
type StandaloneSQLiteOptions struct {
	components.ProviderOptions

	// ConnectionString allows the provider to establish and own a SQLite database connection
	ConnectionString string

	// DB is an existing caller-owned SQL database connection
	// Either DB or ConnectionString is required
	DB *sql.DB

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

	// QueryLog controls optional SQL statement logging when this constructor opens the database connection
	// Callers that pass DB are responsible for configuring its statement tracing and logging
	QueryLog components.QueryLogConfig

	// OperationLog is applied by the host and runtime provider factory
	// Direct callers of this low-level constructor can apply it explicitly with instrument.WrapProvider
	OperationLog components.OperationLogConfig
}

const defaultSQLiteTimeout = 5 * time.Second

// NewStandaloneSQLiteBacked creates a new in-memory ActorProvider backed by SQLite
func NewStandaloneSQLiteBacked(log *slog.Logger, opts StandaloneSQLiteOptions, providerConfig components.ProviderConfig) (*StandaloneSQLiteBacked, error) {
	if opts.DB == nil && opts.ConnectionString == "" {
		return nil, errors.New("DB or ConnectionString is required")
	}

	timeout := opts.Timeout
	if timeout == 0 {
		timeout = defaultSQLiteTimeout
	}

	s := &StandaloneSQLiteBacked{
		instanceID:  uuid.NewV7().String(),
		db:          opts.DB,
		timeout:     timeout,
		log:         log,
		tablePrefix: resolveTablePrefix(opts.TablePrefix),
	}

	// Open an instrumented connection when the caller supplied a connection string
	if s.db == nil {
		connector, err := gosqlsqlite.NewConnector(gosqlsqlite.ConnectOpts{
			ConnString: opts.ConnectionString,
			Logger:     log,
		})
		if err != nil {
			return nil, fmt.Errorf("connection string for SQLite is not valid: %w", err)
		}

		s.db, err = sqliteinstrument.Open(connector, &sqlinstrument.Options{
			Log:               log,
			QueryLog:          opts.QueryLog.Enabled,
			IncludeParameters: opts.QueryLog.IncludeParameters,
			SlowThreshold:     opts.QueryLog.SlowThreshold,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to open SQLite database: %w", err)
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
			_ = s.db.Close()
		}
		return nil, err
	}
	s.Provider = p

	return s, nil
}

// Close releases the database connection established by this provider
func (s *StandaloneSQLiteBacked) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	if !s.ownsDB || s.db == nil {
		return nil
	}

	// Close only an internally-created connection because injected connections remain caller-owned
	err := s.db.Close()
	if err != nil {
		return fmt.Errorf("failed to close SQLite database: %w", err)
	}

	return nil
}

func (s *StandaloneSQLiteBacked) Init(ctx context.Context) error {
	// Validate the foreign-key setting before migrations and persistence rely on it
	err := s.validateConnection(ctx)
	if err != nil {
		return err
	}

	// Run migrations
	err = s.runMigrations(ctx)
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

func (s *StandaloneSQLiteBacked) validateConnection(ctx context.Context) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var fk bool
	err := s.db.QueryRowContext(queryCtx, "PRAGMA foreign_keys").Scan(&fk)
	if err != nil {
		return fmt.Errorf("error checking pragma foreign_keys: %w", err)
	}
	if !fk {
		return errors.New("SQLite is running with foreign keys disabled, which is not supported")
	}
	return nil
}

func (s *StandaloneSQLiteBacked) runMigrations(ctx context.Context) error {
	m := sqlitemigrations.Migrations{
		Pool:              s.db,
		MetadataTableName: s.tablePrefix + "metadata",
		MetadataKey:       "migrations-version",
	}

	// Get all migration scripts
	entries, err := sqliteMigrations.ReadDir("migrations/sqlite")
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
		data, err := sqliteMigrations.ReadFile(path.Join("migrations/sqlite", name))
		if err != nil {
			return fmt.Errorf("error reading migration script '%s': %w", name, err)
		}

		// Apply the table prefix to the script's "%s" placeholders
		script := applyTablePrefix(string(data), s.tablePrefix, s.tablePrefix)

		migrationFns[i] = func(ctx context.Context) error {
			s.log.InfoContext(ctx, "Performing SQLite database migration", slog.String("migration", name))
			_, err := m.GetConn().ExecContext(ctx, script)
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

const (
	standaloneOwnerLeaseMetadataKey = "standalone-owner-lease"
	standaloneOwnerLeaseTTL         = 30 * time.Second
	standaloneOwnerLeaseRenew       = 10 * time.Second
)

// Run executes the standalone provider while maintaining a database owner lease so external CLI restores refuse to split-brain a running runtime
func (s *StandaloneSQLiteBacked) Run(ctx context.Context) error {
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

	runErr := s.Provider.Run(ctx)
	stopLease()
	<-leaseDone
	return runErr
}

func (s *StandaloneSQLiteBacked) writeOwnerLease(ctx context.Context) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	expMs := s.Clock.Now().Add(standaloneOwnerLeaseTTL).UnixMilli()
	val := s.instanceID + "|" + strconv.FormatInt(expMs, 10)
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.ExecContext(queryCtx,
		`INSERT INTO `+s.tablePrefix+`metadata (key, value) VALUES (?, ?)
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`,
		standaloneOwnerLeaseMetadataKey, val,
	)
	return err
}

func (s *StandaloneSQLiteBacked) clearOwnerLease() {
	queryCtx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, _ = s.db.ExecContext(queryCtx,
		`DELETE FROM `+s.tablePrefix+`metadata WHERE key = ? AND value LIKE ?`,
		standaloneOwnerLeaseMetadataKey, s.instanceID+"|%",
	)
}

func parseOwnerLeaseValue(val string) (ownerID string, expiresMs int64, ok bool) {
	ownerID, rawExp, found := strings.Cut(val, "|")
	if !found || ownerID == "" {
		return "", 0, false
	}

	exp, err := strconv.ParseInt(rawExp, 10, 64)
	if err != nil {
		return "", 0, false
	}

	return ownerID, exp, true
}

func (s *StandaloneSQLiteBacked) loadFromDB(ctx context.Context) error {
	s.Mu.Lock()
	defer s.Mu.Unlock()

	s.StateMu.Lock()
	defer s.StateMu.Unlock()

	// Read all tables inside one read-only transaction
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{
		ReadOnly: true,
	})
	if err != nil {
		return fmt.Errorf("failed to begin read transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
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

func (s *StandaloneSQLiteBacked) loadHosts(ctx context.Context, tx *sql.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.QueryContext(queryCtx, "SELECT host_id, host_address, host_last_health_check FROM "+s.tablePrefix+"hosts")
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			h             internal.Host
			healthCheckMs int64
		)
		err = rows.Scan(&h.ID, &h.Address, &healthCheckMs)
		if err != nil {
			return err
		}
		h.LastHealthCheck = time.UnixMilli(healthCheckMs)
		s.Hosts[h.ID] = &h
		s.HostsByAddress[h.Address] = h.ID
	}

	err = rows.Err()
	if err != nil {
		return err
	}

	return nil
}

func (s *StandaloneSQLiteBacked) loadHostActorTypes(ctx context.Context, tx *sql.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.QueryContext(queryCtx, "SELECT host_id, actor_type, actor_idle_timeout, actor_concurrency_limit, actor_completed_job_retention, actor_dead_lettered_job_retention FROM "+s.tablePrefix+"host_actor_types")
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

func (s *StandaloneSQLiteBacked) loadActiveActors(ctx context.Context, tx *sql.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.QueryContext(queryCtx, "SELECT actor_type, actor_id, host_id, actor_idle_timeout, actor_activation FROM "+s.tablePrefix+"active_actors")
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			aa                          internal.ActiveActor
			idleTimeoutMs, activationMs int64
		)
		err = rows.Scan(&aa.ActorType, &aa.ActorID, &aa.HostID, &idleTimeoutMs, &activationMs)
		if err != nil {
			return err
		}
		aa.IdleTimeout = time.Duration(idleTimeoutMs) * time.Millisecond
		aa.Activation = time.UnixMilli(activationMs)
		key := internal.NewActorKey(aa.ActorType, aa.ActorID)
		s.ActiveActors[key] = &aa
	}

	err = rows.Err()
	if err != nil {
		return err
	}

	return nil
}

func (s *StandaloneSQLiteBacked) loadAlarms(ctx context.Context, tx *sql.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.QueryContext(queryCtx, `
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
			a          internal.Alarm
			dueTimeMs  int64
			interval   sql.NullString
			cron       sql.NullString
			ttlMs      sql.NullInt64
			data       []byte
			leaseID    sql.NullString
			leaseExpMs sql.NullInt64
			kind       sql.NullString
			jobMethod  sql.NullString
		)

		err = rows.Scan(
			&a.ID, &a.ActorType, &a.ActorID, &a.Name, &dueTimeMs,
			&interval, &cron, &ttlMs, &data, &leaseID, &leaseExpMs, &kind, &jobMethod,
		)
		if err != nil {
			return err
		}

		a.DueTime = time.UnixMilli(dueTimeMs)
		if interval.Valid {
			a.Interval = interval.String
		}
		if cron.Valid {
			a.Cron = cron.String
		}
		if ttlMs.Valid {
			a.TTL = new(time.UnixMilli(ttlMs.Int64))
		}
		if len(data) > 0 {
			a.Data = data
		}
		if leaseID.Valid {
			a.LeaseID = &leaseID.String
		}
		if leaseExpMs.Valid {
			a.LeaseExpiration = new(time.UnixMilli(leaseExpMs.Int64))
		}
		if kind.Valid {
			a.Kind = kind.String
		}
		if jobMethod.Valid {
			a.JobMethod = jobMethod.String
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

func (s *StandaloneSQLiteBacked) loadTerminalJobs(ctx context.Context, tx *sql.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.QueryContext(queryCtx, `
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
			d          internal.TerminalJob
			data       []byte
			lastError  sql.NullString
			endedAtMs  int64
			originalMs int64
			interval   sql.NullString
			cron       sql.NullString
			expMs      sql.NullInt64
		)

		err = rows.Scan(
			&d.JobID, &d.ActorType, &d.ActorID, &d.Method, &data,
			&d.Status, &d.Attempts, &lastError, &endedAtMs,
			&originalMs, &interval, &cron, &expMs,
		)
		if err != nil {
			return err
		}

		if len(data) > 0 {
			d.Data = data
		}
		if lastError.Valid {
			d.LastError = lastError.String
		}
		d.EndedAt = time.UnixMilli(endedAtMs)
		d.OriginalDue = time.UnixMilli(originalMs)
		if interval.Valid {
			d.Interval = interval.String
		}
		if cron.Valid {
			d.Cron = cron.String
		}
		if expMs.Valid {
			d.Expiration = new(time.UnixMilli(expMs.Int64))
		}

		s.TerminalJobs[d.JobID] = &d
	}

	err = rows.Err()
	if err != nil {
		return err
	}

	return nil
}

func (s *StandaloneSQLiteBacked) loadActorState(ctx context.Context, tx *sql.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.QueryContext(queryCtx, "SELECT actor_type, actor_id, actor_state_data, actor_state_expiration_time, workflow_labels FROM "+s.tablePrefix+"actor_state")
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			actorType, actorID string
			data               []byte
			expMs              sql.NullInt64
			labels             sql.NullString
		)

		err = rows.Scan(&actorType, &actorID, &data, &expMs, &labels)
		if err != nil {
			return err
		}

		entry := &internal.StateEntry{
			Data:           data,
			WorkflowLabels: decodeWorkflowLabels(labels),
		}
		if expMs.Valid {
			t := time.UnixMilli(expMs.Int64)
			entry.Expiration = &t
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

func (s *StandaloneSQLiteBacked) loadWorkflowEvents(ctx context.Context, tx *sql.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// Rows are read in sequence order, so each actor's history is appended already sorted
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.QueryContext(queryCtx, "SELECT actor_type, actor_id, event_seq, event_time, event_kind, event_data FROM "+s.tablePrefix+"workflow_events ORDER BY actor_type, actor_id, event_seq")
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			actorType string
			actorID   string
			ev        components.WorkflowEvent
			timeMs    int64
		)

		err = rows.Scan(&actorType, &actorID, &ev.Seq, &timeMs, &ev.Kind, &ev.Data)
		if err != nil {
			return err
		}
		ev.Time = time.UnixMilli(timeMs)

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
func (s *StandaloneSQLiteBacked) PersistChanges(ctx context.Context, changes *internal.Changes) error {
	if changes.IsEmpty() {
		return nil
	}

	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	tx, err := s.db.BeginTx(queryCtx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	var committed bool
	defer func() {
		if committed {
			return
		}
		rollbackErr := tx.Rollback()
		if rollbackErr != nil {
			s.log.WarnContext(ctx, "Error while rolling back transaction", slog.Any("error", rollbackErr))
		}
	}()

	err = s.applyChangesToTx(queryCtx, tx, changes)
	if err != nil {
		return err
	}

	err = tx.Commit()
	if err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	// Set committed to true to prevent a rollback
	committed = true

	return nil
}

func (s *StandaloneSQLiteBacked) applyChangesToTx(ctx context.Context, tx *sql.Tx, changes *internal.Changes) error {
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

type sqliteRestoreTx struct {
	s  *StandaloneSQLiteBacked
	tx *sql.Tx
}

func (r *sqliteRestoreTx) PersistBatch(ctx context.Context, changes *internal.Changes) error {
	return r.s.applyChangesToTx(ctx, r.tx, changes)
}

func (r *sqliteRestoreTx) Commit(_ context.Context) error {
	err := r.tx.Commit()
	if err != nil {
		return fmt.Errorf("failed to commit restore transaction: %w", err)
	}
	return nil
}

func (r *sqliteRestoreTx) Rollback(_ context.Context) {
	_ = r.tx.Rollback()
}

// BeginRestore opens a single rollback-safe transaction for Restore, refusing when another standalone runtime owns the database and wiping persistent tables in bulk
func (s *StandaloneSQLiteBacked) BeginRestore(ctx context.Context) (internal.RestoreTx, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to begin restore transaction: %w", err)
	}

	var leaseVal string
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err = tx.QueryRowContext(ctx,
		`SELECT value FROM `+s.tablePrefix+`metadata WHERE key = ?`,
		standaloneOwnerLeaseMetadataKey,
	).Scan(&leaseVal)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		_ = tx.Rollback()
		return nil, fmt.Errorf("failed to check standalone owner lease: %w", err)
	}
	if err == nil {
		ownerID, expMs, ok := parseOwnerLeaseValue(leaseVal)
		if ok && ownerID != s.instanceID && expMs >= s.Clock.Now().UnixMilli() {
			_ = tx.Rollback()
			return nil, components.ErrStandaloneRuntimeActive
		}
	}

	for _, table := range []string{"workflow_events", "actor_state", "terminal_jobs", "alarms"} {
		// #nosec G202 -- the only concatenated values are static table prefixes and table names, not user input
		_, err = tx.ExecContext(ctx, "DELETE FROM "+s.tablePrefix+table)
		if err != nil {
			_ = tx.Rollback()
			return nil, fmt.Errorf("failed to wipe table %s: %w", table, err)
		}
	}

	return &sqliteRestoreTx{s: s, tx: tx}, nil
}

func (s *StandaloneSQLiteBacked) loadConsumedJoinTokens(ctx context.Context, tx *sql.Tx) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	nowMs := s.Clock.Now().UnixMilli()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := tx.QueryContext(queryCtx, "SELECT join_token, expires_at FROM "+s.tablePrefix+"consumed_join_tokens WHERE expires_at >= ?", nowMs)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			token     string
			expiresMs int64
		)
		err = rows.Scan(&token, &expiresMs)
		if err != nil {
			return err
		}
		s.ConsumedJoinTokens[token] = time.UnixMilli(expiresMs).UTC()
	}

	return rows.Err()
}

func (s *StandaloneSQLiteBacked) persistConsumedJoinTokenChanges(ctx context.Context, tx *sql.Tx, changes *internal.Changes) error {
	for _, token := range changes.ConsumedJoinTokens.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx, "DELETE FROM "+s.tablePrefix+"consumed_join_tokens WHERE join_token = ?", token)
		if err != nil {
			return fmt.Errorf("failed to delete consumed join token: %w", err)
		}
	}

	for _, jtc := range changes.ConsumedJoinTokens.Set {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx,
			`REPLACE INTO `+s.tablePrefix+`consumed_join_tokens (join_token, expires_at) VALUES (?, ?)`,
			jtc.Token, jtc.ExpiresAt.UnixMilli(),
		)
		if err != nil {
			return fmt.Errorf("failed to persist consumed join token: %w", err)
		}
	}

	return nil
}

func (s *StandaloneSQLiteBacked) persistHostChanges(ctx context.Context, tx *sql.Tx, changes *internal.Changes) error {
	// Deletes
	for _, hostID := range changes.Hosts.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx, "DELETE FROM "+s.tablePrefix+"hosts WHERE host_id = ?", hostID)
		if err != nil {
			return fmt.Errorf("failed to delete host %s: %w", hostID, err)
		}
	}

	// Upserts
	for _, hc := range changes.Hosts.Set {
		h := hc.Value
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx,
			`REPLACE INTO `+s.tablePrefix+`hosts (host_id, host_address, host_last_health_check) VALUES (?, ?, ?)`,
			h.ID, h.Address, h.LastHealthCheck.UnixMilli(),
		)
		if err != nil {
			return fmt.Errorf("failed to upsert host %s: %w", h.ID, err)
		}
	}

	return nil
}

func (s *StandaloneSQLiteBacked) persistHostActorTypeChanges(ctx context.Context, tx *sql.Tx, changes *internal.Changes) error {
	// Deletes
	for _, key := range changes.HostActorTypes.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx,
			"DELETE FROM "+s.tablePrefix+"host_actor_types WHERE host_id = ? AND actor_type = ?",
			key.HostID, key.ActorType,
		)
		if err != nil {
			return fmt.Errorf("failed to delete host actor type: %w", err)
		}
	}

	// Upserts
	for _, hat := range changes.HostActorTypes.Set {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx,
			`REPLACE INTO `+s.tablePrefix+`host_actor_types (
				host_id, actor_type, actor_idle_timeout, actor_concurrency_limit, actor_completed_job_retention, actor_dead_lettered_job_retention
			) VALUES (?, ?, ?, ?, ?, ?)`,
			hat.HostID, hat.ActorType, hat.IdleTimeout.Milliseconds(), hat.ConcurrencyLimit,
			utils.RetentionMilliseconds(hat.CompletedJobRetention), utils.RetentionMilliseconds(hat.DeadLetteredJobRetention),
		)
		if err != nil {
			return fmt.Errorf("failed to upsert host actor type: %w", err)
		}
	}

	return nil
}

func (s *StandaloneSQLiteBacked) persistActiveActorChanges(ctx context.Context, tx *sql.Tx, changes *internal.Changes) error {
	// Deletes
	for _, key := range changes.ActiveActors.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx,
			"DELETE FROM "+s.tablePrefix+"active_actors WHERE actor_type = ? AND actor_id = ?",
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
		_, err := tx.ExecContext(ctx,
			`REPLACE INTO `+s.tablePrefix+`active_actors (actor_type, actor_id, host_id, actor_idle_timeout, actor_activation) VALUES (?, ?, ?, ?, ?)`,
			aa.ActorType, aa.ActorID, aa.HostID, aa.IdleTimeout.Milliseconds(), aa.Activation.UnixMilli(),
		)
		if err != nil {
			return fmt.Errorf("failed to upsert active actor: %w", err)
		}
	}

	return nil
}

func (s *StandaloneSQLiteBacked) persistAlarmChanges(ctx context.Context, tx *sql.Tx, changes *internal.Changes) error {
	// Deletes
	for _, alarmID := range changes.Alarms.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx, "DELETE FROM "+s.tablePrefix+"alarms WHERE alarm_id = ?", alarmID)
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
			ttlVal = a.TTL.UnixMilli()
		}
		if a.LeaseID != nil {
			leaseIDVal = *a.LeaseID
		}
		if a.LeaseExpiration != nil {
			leaseExpVal = a.LeaseExpiration.UnixMilli()
		}
		kind := a.Kind
		if kind == "" {
			kind = "alarm"
		}
		if a.JobMethod != "" {
			jobMethodVal = a.JobMethod
		}

		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx,
			`REPLACE INTO `+s.tablePrefix+`alarms (
				alarm_id, actor_type, actor_id, alarm_name, alarm_due_time,
			    alarm_interval, alarm_cron, alarm_ttl_time, alarm_data,
			    alarm_lease_id, alarm_lease_expiration_time, alarm_kind, job_method
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			a.ID, a.ActorType, a.ActorID, a.Name, a.DueTime.UnixMilli(),
			intervalVal, cronVal, ttlVal, a.Data, leaseIDVal, leaseExpVal, kind, jobMethodVal,
		)
		if err != nil {
			return fmt.Errorf("failed to upsert alarm %s: %w", a.ID, err)
		}
	}

	return nil
}

func (s *StandaloneSQLiteBacked) persistTerminalJobChanges(ctx context.Context, tx *sql.Tx, changes *internal.Changes) error {
	// Deletes
	for _, jobID := range changes.TerminalJobs.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx, "DELETE FROM "+s.tablePrefix+"terminal_jobs WHERE job_id = ?", jobID)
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
			expVal = d.Expiration.UnixMilli()
		}

		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx,
			`REPLACE INTO `+s.tablePrefix+`terminal_jobs (
				job_id, actor_type, actor_id, job_method, job_data,
				job_status, attempts, last_error, ended_at, original_due, job_interval, job_cron, expiration_time
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			d.JobID, d.ActorType, d.ActorID, d.Method, d.Data,
			d.Status, d.Attempts, lastErrorVal, d.EndedAt.UnixMilli(), d.OriginalDue.UnixMilli(), intervalVal, cronVal, expVal,
		)
		if err != nil {
			return fmt.Errorf("failed to upsert terminal job %s: %w", d.JobID, err)
		}
	}

	return nil
}

func (s *StandaloneSQLiteBacked) persistActorStateChanges(ctx context.Context, tx *sql.Tx, changes *internal.Changes) error {
	// Deletes
	for _, key := range changes.ActorState.Delete {
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx,
			"DELETE FROM "+s.tablePrefix+"actor_state WHERE actor_type = ? AND actor_id = ?",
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
			expVal = entry.Expiration.UnixMilli()
		}

		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err := tx.ExecContext(ctx,
			`REPLACE INTO `+s.tablePrefix+`actor_state (actor_type, actor_id, actor_state_data, actor_state_expiration_time, workflow_labels) VALUES (?, ?, ?, ?, ?)`,
			key.ActorType, key.ActorID, entry.Data, expVal, encodeWorkflowLabels(entry.WorkflowLabels),
		)
		if err != nil {
			return fmt.Errorf("failed to upsert actor state: %w", err)
		}
	}

	return nil
}

func (s *StandaloneSQLiteBacked) persistWorkflowEventChanges(ctx context.Context, tx *sql.Tx, changes *internal.Changes) error {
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
		err := eventsql.InsertSQLite(ctx, tx, 0, s.tablePrefix+"workflow_events", wc.Key.ActorType, wc.Key.ActorID, wc.Events)
		if err != nil {
			return fmt.Errorf("failed to insert workflow events: %w", err)
		}
	}

	return nil
}

// deleteWorkflowEvents removes every workflow event of an actor
func (s *StandaloneSQLiteBacked) deleteWorkflowEvents(ctx context.Context, tx *sql.Tx, key internal.ActorKey) error {
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := tx.ExecContext(ctx,
		"DELETE FROM "+s.tablePrefix+"workflow_events WHERE actor_type = ? AND actor_id = ?",
		key.ActorType, key.ActorID,
	)
	if err != nil {
		return fmt.Errorf("failed to delete workflow events: %w", err)
	}
	return nil
}
