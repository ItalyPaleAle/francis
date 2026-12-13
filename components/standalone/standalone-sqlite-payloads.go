package standalone

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/standalone/internal"
	"github.com/italypaleale/francis/internal/backup"
)

// sqlitePayloadStore reads the data of actor state and workflow events, which the provider keeps only in SQLite
// It's a separate type so the methods don't become part of the provider's API, where they would bypass the expiration checks of the core
type sqlitePayloadStore struct {
	s *StandaloneSQLiteBacked
}

// GetStateData implements internal.PayloadStore
func (ps *sqlitePayloadStore) GetStateData(ctx context.Context, key internal.ActorKey) ([]byte, error) {
	queryCtx, cancel := context.WithTimeout(ctx, ps.s.timeout)
	defer cancel()

	var data []byte
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := ps.s.db.
		QueryRowContext(queryCtx,
			"SELECT actor_state_data FROM "+ps.s.tablePrefix+"actor_state WHERE actor_type = ? AND actor_id = ?",
			key.ActorType, key.ActorID,
		).
		Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, components.ErrNoState
	} else if err != nil {
		return nil, fmt.Errorf("error reading actor state: %w", err)
	}

	return data, nil
}

// GetStatesData implements internal.PayloadStore
func (ps *sqlitePayloadStore) GetStatesData(ctx context.Context, actorType string, actorIDs []string) (map[string][]byte, error) {
	res := make(map[string][]byte, len(actorIDs))
	if len(actorIDs) == 0 {
		return res, nil
	}

	// Select the whole page with one statement
	// A page has at most components.MaxListStatesLimit actors, so the bound parameters stay well below SQLite's limit
	var q strings.Builder
	q.Grow(len(actorIDs)*2 + 128)
	q.WriteString("SELECT actor_id, actor_state_data FROM ")
	q.WriteString(ps.s.tablePrefix)
	q.WriteString("actor_state WHERE actor_type = ? AND actor_id IN (")
	args := make([]any, 0, len(actorIDs)+1)
	args = append(args, actorType)
	for i, actorID := range actorIDs {
		if i > 0 {
			q.WriteByte(',')
		}
		q.WriteByte('?')
		args = append(args, actorID)
	}
	q.WriteByte(')')

	queryCtx, cancel := context.WithTimeout(ctx, ps.s.timeout)
	defer cancel()
	rows, err := ps.s.db.QueryContext(queryCtx, q.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("error querying actor state: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			actorID string
			data    []byte
		)
		err = rows.Scan(&actorID, &data)
		if err != nil {
			return nil, fmt.Errorf("error scanning actor state: %w", err)
		}
		res[actorID] = data
	}

	err = rows.Err()
	if err != nil {
		return nil, fmt.Errorf("error reading actor state: %w", err)
	}

	return res, nil
}

// ListWorkflowEvents implements internal.PayloadStore
func (ps *sqlitePayloadStore) ListWorkflowEvents(ctx context.Context, key internal.ActorKey, afterSeq int64, limit int) ([]components.WorkflowEvent, bool, error) {
	// One row past the limit tells whether more follow
	queryCtx, cancel := context.WithTimeout(ctx, ps.s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := ps.s.db.QueryContext(queryCtx,
		`SELECT event_seq, event_time, event_kind, event_data
		FROM `+ps.s.tablePrefix+`workflow_events
		WHERE
			actor_type = ?
			AND actor_id = ?
			AND event_seq > ?
		ORDER BY event_seq
		LIMIT ?`,
		key.ActorType, key.ActorID, afterSeq, limit+1,
	)
	if err != nil {
		return nil, false, fmt.Errorf("error querying workflow events: %w", err)
	}
	defer rows.Close()

	events := make([]components.WorkflowEvent, 0, limit)
	hasMore := false
	for rows.Next() {
		if len(events) == limit {
			hasMore = true
			break
		}

		var (
			ev     components.WorkflowEvent
			timeMs int64
		)
		err = rows.Scan(&ev.Seq, &timeMs, &ev.Kind, &ev.Data)
		if err != nil {
			return nil, false, fmt.Errorf("error scanning workflow event: %w", err)
		}
		ev.Time = time.UnixMilli(timeMs)
		events = append(events, ev)
	}

	err = rows.Err()
	if err != nil {
		return nil, false, fmt.Errorf("error reading workflow events: %w", err)
	}

	return events, hasMore, nil
}

// BeginPayloadSnapshot implements internal.PayloadStore
func (ps *sqlitePayloadStore) BeginPayloadSnapshot(ctx context.Context) (internal.PayloadSnapshot, error) {
	// The transaction stays open for the whole backup, so it's bound to ctx rather than to a query timeout
	tx, err := ps.s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("failed to begin read transaction: %w", err)
	}

	// SQLite takes a read transaction's snapshot at its first read rather than at BEGIN, so something is read now, while the caller keeps writers out
	queryCtx, cancel := context.WithTimeout(ctx, ps.s.timeout)
	defer cancel()
	var n int
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err = tx.QueryRowContext(queryCtx, "SELECT COUNT(*) FROM (SELECT 1 FROM "+ps.s.tablePrefix+"actor_state LIMIT 1)").Scan(&n)
	if err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("failed to start read transaction: %w", err)
	}

	return &sqlitePayloadSnapshot{s: ps.s, tx: tx}, nil
}

// sqlitePayloadSnapshot reads the actor state and workflow events for a backup from a read-only SQLite transaction
type sqlitePayloadSnapshot struct {
	s  *StandaloneSQLiteBacked
	tx *sql.Tx
}

// WriteStates implements internal.PayloadSnapshot
func (r *sqlitePayloadSnapshot) WriteStates(ctx context.Context, now time.Time, bw *backup.Writer) error {
	// The expiration check matches StateEntry.IsExpired, which treats state as live until the instant it expires
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := r.tx.QueryContext(ctx,
		`SELECT actor_type, actor_id, actor_state_data, actor_state_expiration_time, workflow_labels
		FROM `+r.s.tablePrefix+`actor_state
		WHERE actor_state_expiration_time IS NULL OR actor_state_expiration_time >= ?`,
		now.UnixMilli(),
	)
	if err != nil {
		return fmt.Errorf("failed to query actor state: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			rec    backup.StateRecord
			expMs  sql.NullInt64
			labels sql.NullString
		)
		err = rows.Scan(&rec.ActorType, &rec.ActorID, &rec.Data, &expMs, &labels)
		if err != nil {
			return fmt.Errorf("failed to scan actor state row: %w", err)
		}
		if expMs.Valid {
			rec.Expiration = new(time.UnixMilli(expMs.Int64).UTC())
		}
		rec.WorkflowLabels = decodeWorkflowLabels(labels)

		err = bw.WriteState(&rec)
		if err != nil {
			return err
		}
	}

	return rows.Err()
}

// WriteWorkflowEvents implements internal.PayloadSnapshot
func (r *sqlitePayloadSnapshot) WriteWorkflowEvents(ctx context.Context, now time.Time, bw *backup.Writer) error {
	// Only the events of the state rows written by WriteStates are included, using the same expiration check
	// #nosec G202 -- the only concatenated values are static table prefixes, not user input
	rows, err := r.tx.QueryContext(ctx,
		`SELECT e.actor_type, e.actor_id, e.event_seq, e.event_time, e.event_kind, e.event_data
		FROM `+r.s.tablePrefix+`workflow_events AS e
		JOIN `+r.s.tablePrefix+`actor_state AS st ON
			st.actor_type = e.actor_type
			AND st.actor_id = e.actor_id
		WHERE st.actor_state_expiration_time IS NULL OR st.actor_state_expiration_time >= ?
		ORDER BY e.actor_type, e.actor_id, e.event_seq`,
		now.UnixMilli(),
	)
	if err != nil {
		return fmt.Errorf("failed to query workflow events: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			rec    backup.WorkflowEventRecord
			timeMs int64
		)
		err = rows.Scan(&rec.ActorType, &rec.ActorID, &rec.Seq, &timeMs, &rec.Kind, &rec.Data)
		if err != nil {
			return fmt.Errorf("failed to scan workflow event row: %w", err)
		}
		rec.Time = time.UnixMilli(timeMs).UTC()

		err = bw.WriteWorkflowEvent(&rec)
		if err != nil {
			return err
		}
	}

	return rows.Err()
}

// Close implements internal.PayloadSnapshot
func (r *sqlitePayloadSnapshot) Close(_ context.Context) {
	// The transaction only read, so rolling it back just releases the snapshot
	_ = r.tx.Rollback()
}
