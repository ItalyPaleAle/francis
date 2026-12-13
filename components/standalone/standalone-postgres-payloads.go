package standalone

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/standalone/internal"
	"github.com/italypaleale/francis/internal/backup"
)

// postgresPayloadStore reads the data of actor state and workflow events, which the provider keeps only in PostgreSQL
// It's a separate type so the methods don't become part of the provider's API, where they would bypass the expiration checks of the core
type postgresPayloadStore struct {
	s *StandalonePostgresBacked
}

// GetStateData implements internal.PayloadStore
func (ps *postgresPayloadStore) GetStateData(ctx context.Context, key internal.ActorKey) ([]byte, error) {
	queryCtx, cancel := context.WithTimeout(ctx, ps.s.timeout)
	defer cancel()

	var data []byte
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := ps.s.db.
		QueryRow(queryCtx,
			"SELECT actor_state_data FROM "+ps.s.tablePrefix+"actor_state WHERE actor_type = $1 AND actor_id = $2",
			key.ActorType, key.ActorID,
		).
		Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, components.ErrNoState
	} else if err != nil {
		return nil, fmt.Errorf("error reading actor state: %w", err)
	}

	return data, nil
}

// GetStatesData implements internal.PayloadStore
func (ps *postgresPayloadStore) GetStatesData(ctx context.Context, actorType string, actorIDs []string) (map[string][]byte, error) {
	res := make(map[string][]byte, len(actorIDs))
	if len(actorIDs) == 0 {
		return res, nil
	}

	// The actor IDs travel as one array parameter, so the whole page is selected with one statement
	queryCtx, cancel := context.WithTimeout(ctx, ps.s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := ps.s.db.Query(queryCtx,
		"SELECT actor_id, actor_state_data FROM "+ps.s.tablePrefix+"actor_state WHERE actor_type = $1 AND actor_id = ANY($2)",
		actorType, actorIDs,
	)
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
func (ps *postgresPayloadStore) ListWorkflowEvents(ctx context.Context, key internal.ActorKey, afterSeq int64, limit int) ([]components.WorkflowEvent, bool, error) {
	// One row past the limit tells whether more follow
	queryCtx, cancel := context.WithTimeout(ctx, ps.s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := ps.s.db.Query(queryCtx,
		`SELECT event_seq, event_time, event_kind, event_data
		FROM `+ps.s.tablePrefix+`workflow_events
		WHERE
			actor_type = $1
			AND actor_id = $2
			AND event_seq > $3
		ORDER BY event_seq
		LIMIT $4`,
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

		var ev components.WorkflowEvent
		err = rows.Scan(&ev.Seq, &ev.Time, &ev.Kind, &ev.Data)
		if err != nil {
			return nil, false, fmt.Errorf("error scanning workflow event: %w", err)
		}
		events = append(events, ev)
	}

	err = rows.Err()
	if err != nil {
		return nil, false, fmt.Errorf("error reading workflow events: %w", err)
	}

	return events, hasMore, nil
}

// BeginPayloadSnapshot implements internal.PayloadStore
func (ps *postgresPayloadStore) BeginPayloadSnapshot(ctx context.Context) (internal.PayloadSnapshot, error) {
	// A repeatable-read transaction reads every query from the same snapshot, and stays open for the whole backup
	tx, err := ps.s.db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to begin read transaction: %w", err)
	}

	// PostgreSQL takes the snapshot at the transaction's first query rather than at BEGIN, so a query runs now, while the caller keeps writers out
	queryCtx, cancel := context.WithTimeout(ctx, ps.s.timeout)
	defer cancel()
	_, err = tx.Exec(queryCtx, "SELECT 1")
	if err != nil {
		snap := &postgresPayloadSnapshot{s: ps.s, tx: tx}
		snap.Close(ctx)
		return nil, fmt.Errorf("failed to start read transaction: %w", err)
	}

	return &postgresPayloadSnapshot{s: ps.s, tx: tx}, nil
}

// postgresPayloadSnapshot reads the actor state and workflow events for a backup from a read-only, repeatable-read PostgreSQL transaction
type postgresPayloadSnapshot struct {
	s  *StandalonePostgresBacked
	tx pgx.Tx
}

// WriteStates implements internal.PayloadSnapshot
func (r *postgresPayloadSnapshot) WriteStates(ctx context.Context, now time.Time, bw *backup.Writer) error {
	// The expiration check matches StateEntry.IsExpired, which treats state as live until the instant it expires
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := r.tx.Query(ctx,
		`SELECT actor_type, actor_id, actor_state_data, actor_state_expiration_time, workflow_labels
		FROM `+r.s.tablePrefix+`actor_state
		WHERE actor_state_expiration_time IS NULL OR actor_state_expiration_time >= $1`,
		now.UTC(),
	)
	if err != nil {
		return fmt.Errorf("failed to query actor state: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			rec    backup.StateRecord
			exp    *time.Time
			labels sql.NullString
		)
		err = rows.Scan(&rec.ActorType, &rec.ActorID, &rec.Data, &exp, &labels)
		if err != nil {
			return fmt.Errorf("failed to scan actor state row: %w", err)
		}
		if exp != nil {
			rec.Expiration = new(exp.UTC())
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
func (r *postgresPayloadSnapshot) WriteWorkflowEvents(ctx context.Context, now time.Time, bw *backup.Writer) error {
	// Only the events of the state rows written by WriteStates are included, using the same expiration check
	// #nosec G202 -- the only concatenated values are static table prefixes, not user input
	rows, err := r.tx.Query(ctx,
		`SELECT e.actor_type, e.actor_id, e.event_seq, e.event_time, e.event_kind, e.event_data
		FROM `+r.s.tablePrefix+`workflow_events AS e
		JOIN `+r.s.tablePrefix+`actor_state AS st ON
			st.actor_type = e.actor_type
			AND st.actor_id = e.actor_id
		WHERE st.actor_state_expiration_time IS NULL OR st.actor_state_expiration_time >= $1
		ORDER BY e.actor_type, e.actor_id, e.event_seq`,
		now.UTC(),
	)
	if err != nil {
		return fmt.Errorf("failed to query workflow events: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var rec backup.WorkflowEventRecord
		err = rows.Scan(&rec.ActorType, &rec.ActorID, &rec.Seq, &rec.Time, &rec.Kind, &rec.Data)
		if err != nil {
			return fmt.Errorf("failed to scan workflow event row: %w", err)
		}
		rec.Time = rec.Time.UTC()

		err = bw.WriteWorkflowEvent(&rec)
		if err != nil {
			return err
		}
	}

	return rows.Err()
}

// Close implements internal.PayloadSnapshot
func (r *postgresPayloadSnapshot) Close(ctx context.Context) {
	// The transaction only read, so rolling it back just releases the snapshot
	// It must be released even when ctx was canceled, otherwise the connection would stay out of the pool
	rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.s.timeout)
	_ = r.tx.Rollback(rollbackCtx)
	cancel()
}
