package internal

import (
	"slices"
	"time"

	"github.com/italypaleale/francis/components"
)

type Host struct {
	ID              string
	Address         string
	LastHealthCheck time.Time

	// SessionID, RuntimeID, Draining and DrainToken are kept in memory only, since a standalone provider serves a single runtime whose sessions all end when it restarts
	// A host that reconnects after a restart reattaches, which sets them all again
	SessionID  string
	RuntimeID  string
	Draining   bool
	DrainToken string

	// FeatureLevel is kept in memory only, like the session: a host loaded from the backing store after a restart counts as the baseline level 0 until it reattaches
	FeatureLevel components.FeatureLevel
}

// Clone creates a deep copy of the Host
func (h *Host) Clone() *Host {
	return &Host{
		ID:              h.ID,
		Address:         h.Address,
		LastHealthCheck: h.LastHealthCheck,
		SessionID:       h.SessionID,
		RuntimeID:       h.RuntimeID,
		Draining:        h.Draining,
		DrainToken:      h.DrainToken,
		FeatureLevel:    h.FeatureLevel,
	}
}

type HostActorType struct {
	HostID                   string
	ActorType                string
	IdleTimeout              time.Duration
	ConcurrencyLimit         int32
	CompletedJobRetention    time.Duration
	DeadLetteredJobRetention time.Duration
}

// NewHostActorType builds the in-memory record of an actor type a host registered
func NewHostActorType(hostID string, at components.ActorHostType) *HostActorType {
	return &HostActorType{
		HostID:                   hostID,
		ActorType:                at.ActorType,
		IdleTimeout:              at.IdleTimeout,
		ConcurrencyLimit:         at.ConcurrencyLimit,
		CompletedJobRetention:    at.CompletedJobRetention,
		DeadLetteredJobRetention: at.DeadLetteredJobRetention,
	}
}

// Clone creates a deep copy of the HostActorType
func (h *HostActorType) Clone() *HostActorType {
	return &HostActorType{
		HostID:                   h.HostID,
		ActorType:                h.ActorType,
		IdleTimeout:              h.IdleTimeout,
		ConcurrencyLimit:         h.ConcurrencyLimit,
		CompletedJobRetention:    h.CompletedJobRetention,
		DeadLetteredJobRetention: h.DeadLetteredJobRetention,
	}
}

type ActorKey struct {
	ActorType string
	ActorID   string
}

func NewActorKey(actorType string, actorID string) ActorKey {
	return ActorKey{
		ActorType: actorType,
		ActorID:   actorID,
	}
}

type ActiveActor struct {
	ActorType   string
	ActorID     string
	HostID      string
	IdleTimeout time.Duration
	Activation  time.Time
}

// Clone creates a deep copy of the ActiveActor
func (a *ActiveActor) Clone() *ActiveActor {
	return &ActiveActor{
		ActorType:   a.ActorType,
		ActorID:     a.ActorID,
		HostID:      a.HostID,
		IdleTimeout: a.IdleTimeout,
		Activation:  a.Activation,
	}
}

type AlarmKey struct {
	Kind      string
	ActorType string
	ActorID   string
	Name      string
}

func NewAlarmKey(actorType string, actorID string, name string) AlarmKey {
	return AlarmKey{
		Kind:      string(components.AlarmKindAlarm),
		ActorType: actorType,
		ActorID:   actorID,
		Name:      name,
	}
}

func NewJobAlarmKey(actorType string, actorID string, name string) AlarmKey {
	return AlarmKey{
		Kind:      string(components.AlarmKindJob),
		ActorType: actorType,
		ActorID:   actorID,
		Name:      name,
	}
}

type Alarm struct {
	ID              string
	ActorType       string
	ActorID         string
	Name            string
	DueTime         time.Time
	Interval        string
	Cron            string
	TTL             *time.Time
	Data            []byte
	LeaseID         *string
	LeaseExpiration *time.Time

	// Kind discriminates a plain alarm ("alarm") from a dispatched job ("job")
	// An empty value is treated as a plain alarm
	Kind string
	// JobMethod is the job handler method, set only for jobs
	JobMethod string
}

func (a *Alarm) LeaseValid(now time.Time) bool {
	return a.LeaseID != nil && a.LeaseExpiration != nil && !a.LeaseExpiration.Before(now)
}

func (a *Alarm) GetActorKey() ActorKey {
	return ActorKey{
		ActorType: a.ActorType,
		ActorID:   a.ActorID,
	}
}

func (a *Alarm) GetAlarmKey() AlarmKey {
	kind := a.Kind
	if kind == "" {
		kind = string(components.AlarmKindAlarm)
	}

	return AlarmKey{
		Kind:      kind,
		ActorType: a.ActorType,
		ActorID:   a.ActorID,
		Name:      a.Name,
	}
}

func (a *Alarm) EqualProperties(b AlarmProperties) bool {
	return a.DueTime.Equal(b.DueTime) &&
		a.Interval == b.Interval &&
		((a.TTL == nil && b.TTL == nil) || (a.TTL != nil && b.TTL != nil && a.TTL.Equal(*b.TTL))) &&
		((a.Data == nil && b.Data == nil) || (a.Data != nil && b.Data != nil && slices.Equal(a.Data, b.Data)))
}

// HasValidLease returns true if the alarm has a valid lease matching the given lease ID
func (a *Alarm) HasValidLease(leaseID any, now time.Time) bool {
	return a.LeaseID != nil && *a.LeaseID == leaseID && a.LeaseExpiration != nil && !a.LeaseExpiration.Before(now)
}

// CanFinalize reports whether an execution holding this lease may finalize the occurrence, by completing, dead-lettering, or deleting it
// Deactivating an actor clears LeaseExpiration while preserving LeaseID, so only the interrupted execution (whose LeaseID still matches and whose DueTime still matches the occurrence) can finalize after a self-halt, while stale expired leases cannot match an unleased row after ReleaseAlarmLease
func (a *Alarm) CanFinalize(leaseID any, dueTime time.Time, now time.Time) bool {
	if a.LeaseID == nil || *a.LeaseID != leaseID {
		return false
	}

	return (a.LeaseExpiration != nil && !a.LeaseExpiration.Before(now)) ||
		(a.LeaseExpiration == nil && a.DueTime.Equal(dueTime))
}

// Clone creates a deep copy of the Alarm.
func (a *Alarm) Clone() *Alarm {
	clone := &Alarm{
		ID:        a.ID,
		ActorType: a.ActorType,
		ActorID:   a.ActorID,
		Name:      a.Name,
		DueTime:   a.DueTime,
		Interval:  a.Interval,
		Cron:      a.Cron,
		Kind:      a.Kind,
		JobMethod: a.JobMethod,
	}
	if a.TTL != nil {
		clone.TTL = a.TTL
	}
	if a.Data != nil {
		clone.Data = make([]byte, len(a.Data))
		copy(clone.Data, a.Data)
	}
	if a.LeaseID != nil {
		clone.LeaseID = a.LeaseID
	}
	if a.LeaseExpiration != nil {
		clone.LeaseExpiration = a.LeaseExpiration
	}
	return clone
}

// TerminalJob is a job that ended, either by completing or by exhausting its retries
// Expiration is nil when the record is kept until something removes it
type TerminalJob struct {
	JobID       string
	ActorType   string
	ActorID     string
	Method      string
	Data        []byte
	Status      string
	Attempts    int
	LastError   string
	EndedAt     time.Time
	OriginalDue time.Time
	Interval    string
	Cron        string
	Expiration  *time.Time
}

// HasExpired reports whether the record's retention has elapsed, so it reads as gone even before the collector removes it
func (d *TerminalJob) HasExpired(now time.Time) bool {
	return d.Expiration != nil && d.Expiration.Before(now)
}

func (d *TerminalJob) GetActorKey() ActorKey {
	return ActorKey{
		ActorType: d.ActorType,
		ActorID:   d.ActorID,
	}
}

// Clone creates a deep copy of the TerminalJob.
func (d *TerminalJob) Clone() *TerminalJob {
	clone := &TerminalJob{
		JobID:       d.JobID,
		ActorType:   d.ActorType,
		ActorID:     d.ActorID,
		Method:      d.Method,
		Status:      d.Status,
		Attempts:    d.Attempts,
		LastError:   d.LastError,
		EndedAt:     d.EndedAt,
		OriginalDue: d.OriginalDue,
		Interval:    d.Interval,
		Cron:        d.Cron,
	}
	if d.Expiration != nil {
		clone.Expiration = new(*d.Expiration)
	}
	if d.Data != nil {
		clone.Data = make([]byte, len(d.Data))
		copy(clone.Data, d.Data)
	}
	return clone
}

type AlarmProperties struct {
	DueTime  time.Time
	Interval string
	TTL      *time.Time
	Data     []byte
}

type StateEntry struct {
	Data       []byte
	Expiration *time.Time
	// WorkflowLabels is the workflow engine's label object for this row, nil for a row that has none
	WorkflowLabels *components.WorkflowLabels
}

// MatchesWorkflowLabels returns true when the entry's labels match every field the filter sets
func (s *StateEntry) MatchesWorkflowLabels(want *components.WorkflowLabels) bool {
	// A nil filter matches every entry
	if want == nil || want.IsZero() {
		return true
	}
	if s.WorkflowLabels == nil {
		return false
	}

	got := *s.WorkflowLabels
	switch {
	case want.Status != "" && want.Status != got.Status:
		return false
	case want.Version != 0 && want.Version != got.Version:
		return false
	case want.Parent != "" && want.Parent != got.Parent:
		return false
	}
	return true
}

// MatchesCreatedRange returns true when the entry's created label falls within [from, to), where an empty bound is not applied
// Bounds are formatted with components.FormatWorkflowCreated, whose fixed-width UTC values compare chronologically as strings
func (s *StateEntry) MatchesCreatedRange(from string, to string) bool {
	// Without bounds every entry matches, including one with no labels
	if from == "" && to == "" {
		return true
	}
	if s.WorkflowLabels == nil || s.WorkflowLabels.Created == "" {
		return false
	}

	created := s.WorkflowLabels.Created
	if from != "" && created < from {
		return false
	}
	if to != "" && created >= to {
		return false
	}
	return true
}

// IsExpired returns true if the state has an expiration and it's in the past
func (s *StateEntry) IsExpired(now time.Time) bool {
	return s.Expiration != nil && now.After(*s.Expiration)
}

// Clone creates a deep copy of the StateEntry.
func (s *StateEntry) Clone() *StateEntry {
	clone := &StateEntry{}
	if s.Data != nil {
		clone.Data = make([]byte, len(s.Data))
		copy(clone.Data, s.Data)
	}
	if s.Expiration != nil {
		clone.Expiration = s.Expiration
	}
	if s.WorkflowLabels != nil {
		clone.WorkflowLabels = new(*s.WorkflowLabels)
	}
	return clone
}

// HostActorTypeKey uniquely identifies a host actor type.
type HostActorTypeKey struct {
	HostID    string
	ActorType string
}
