package internal

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/utils/clock"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/clusterstate"
	"github.com/italypaleale/francis/internal/featurelevel"
)

// Provider is the internal core provider.
// It stores all data in memory and calls the PersistHook for each mutation.
type Provider struct {
	Cfg             components.ProviderConfig
	Running         atomic.Bool
	Log             *slog.Logger
	Clock           clock.WithTicker
	CleanupInterval time.Duration
	Mu              sync.RWMutex // Lock for Hosts, HostsByAddress, HostActorTypes, ActiveActors, Alarms, AlarmsByID
	StateMu         sync.RWMutex // Lock for ActorState and WorkflowEvents

	// writeMu and stateWriteMu serialize writers (mutations):
	// - writeMu for the Mu domain (hosts/actors/alarms)
	// - stateWriteMu for the StateMu domain (state)
	// Writers hold these for the whole "compute change set -> persist -> apply" sequence
	// This keeps the RWMutex (Mu/StateMu) off the persistence I/O path so readers can proceed while a write is being persisted, while still guaranteeing that no other writer can alter the state being persisted
	writeMu      sync.Mutex
	stateWriteMu sync.Mutex

	// Persistence hook
	PersistHook PersistHook

	// payloads reads the data of actor state and workflow events from the backing store, and is nil when the core keeps them in memory
	payloads PayloadStore

	// In-memory data
	Hosts              map[string]*Host            // host_id -> host
	HostsByAddress     map[string]string           // address -> host_id
	HostActorTypes     map[string][]*HostActorType // host_id -> actor types
	ActiveActors       map[ActorKey]*ActiveActor   // actor_type/actor_id -> active actor
	Alarms             map[AlarmKey]*Alarm         // actor_type/actor_id/alarm_name -> alarm
	AlarmsByID         map[string]*Alarm           // alarm_id -> alarm
	TerminalJobs       map[string]*TerminalJob     // job_id -> dead job
	ConsumedJoinTokens map[string]time.Time        // join_token -> expires_at
	// ActorState holds the state of each actor
	// When the provider has a PayloadStore, the entries hold no data, which is read from the backing store instead
	ActorState map[ActorKey]*StateEntry // actor_type/actor_id -> state
	// WorkflowEvents holds each actor's workflow events sorted by sequence number, and belongs to the StateMu domain because it lives and dies with the actor's state
	// It stays empty when the provider has a PayloadStore, which reads the events from the backing store instead
	// A slice stored here is never modified within its length: an append writes past it or into a new slice, so a snapshot taken under the read lock stays valid after the lock is released
	WorkflowEvents map[ActorKey][]components.WorkflowEvent

	// runtimes is the membership of runtime replicas, kept in memory only since a standalone provider serves a single runtime
	runtimesMu sync.Mutex
	runtimes   map[string]components.RuntimeInfo

	// Cluster is the single-row cluster-admission state (host limit and exclusive-access lease)
	// It is guarded by Mu, like the rest of the host domain, so host registration reads it atomically with the host maps
	Cluster clusterstate.State

	// floorState tracks the cluster feature floor and any pending raise, guarded by Mu and mutated only under writeMu
	// FeatureFloorStore persists Floor and Legacy and restores them via SetFeatureFloor
	// Pending is not persisted and resets on restart
	floorState featurelevel.FloorState

	// floorDirty records that persisting a feature floor raise failed and must be retried on the next health check or membership renewal
	floorDirty atomic.Bool
}

// DefaultCleanupInterval is the default interval at which the provider purges expired state.
const DefaultCleanupInterval = 5 * time.Minute

// ProviderOptions contains options for creating the internal provider.
type ProviderOptions struct {
	components.ProviderOptions

	// Clock, used to pass a mock one for testing
	Clock clock.WithTicker

	// Interval at which to purge expired state from memory
	// Default is 5 minutes
	// Set to a negative value to disable
	CleanupInterval time.Duration

	// PersistHook is called after each mutation to persist changes.
	PersistHook PersistHook

	// PayloadStore reads the data of actor state and workflow events back from the backing store the PersistHook writes to
	// When it's set, the core doesn't keep that data in memory, and reads it through the store instead
	PayloadStore PayloadStore
}

// NewProvider creates a new internal provider.
func NewProvider(log *slog.Logger, opts ProviderOptions, providerConfig components.ProviderConfig) (*Provider, error) {
	err := providerConfig.Validate()
	if err != nil {
		return nil, err
	}

	cleanupInterval := opts.CleanupInterval
	if cleanupInterval == 0 {
		// Zero value means default
		cleanupInterval = DefaultCleanupInterval
	} else if cleanupInterval < 0 {
		// Negative value disables cleanup
		cleanupInterval = 0
	}

	persistHook := opts.PersistHook
	if persistHook == nil {
		persistHook = &NoopPersistHook{}
	}

	p := &Provider{
		Cfg:             providerConfig,
		Log:             log,
		Clock:           opts.Clock,
		CleanupInterval: cleanupInterval,
		PersistHook:     persistHook,
		payloads:        opts.PayloadStore,

		Hosts:              make(map[string]*Host),
		HostsByAddress:     make(map[string]string),
		HostActorTypes:     make(map[string][]*HostActorType),
		ActiveActors:       make(map[ActorKey]*ActiveActor),
		Alarms:             make(map[AlarmKey]*Alarm),
		AlarmsByID:         make(map[string]*Alarm),
		TerminalJobs:       make(map[string]*TerminalJob),
		ConsumedJoinTokens: make(map[string]time.Time),
		ActorState:         make(map[ActorKey]*StateEntry),
		WorkflowEvents:     make(map[ActorKey][]components.WorkflowEvent),
		runtimes:           make(map[string]components.RuntimeInfo),
	}

	if p.Clock == nil {
		p.Clock = clock.RealClock{}
	}

	return p, nil
}

func (p *Provider) Init(ctx context.Context) error {
	// Nothing to initialize for the base provider
	return nil
}

func (p *Provider) Run(ctx context.Context) error {
	if !p.Running.CompareAndSwap(false, true) {
		return components.ErrAlreadyRunning
	}
	defer p.Running.Store(false)

	// Start the cleanup loop if enabled
	if p.CleanupInterval > 0 {
		go p.stateCleanupLoop(ctx)
	}

	// Wait for the context to be canceled
	<-ctx.Done()

	return nil
}

// Close releases the resources owned by the in-memory provider core
func (p *Provider) Close() error {
	// The core keeps all data in memory while persistence wrappers manage their own database resources
	return nil
}

// stateCleanupLoop periodically purges expired state from memory.
func (p *Provider) stateCleanupLoop(ctx context.Context) {
	ticker := p.Clock.NewTicker(p.CleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
			p.runCleanup(ctx)
		}
	}
}

// runCleanup runs the cleanup for unhealthy hosts and expired state
func (p *Provider) runCleanup(ctx context.Context) {
	err := p.CleanupExpired(ctx)
	if err != nil {
		// Errors are logged
		p.Log.Error("Failed to perform cleanup", "error", err)
	}
}

// CleanupExpired performs garbage collection of unhealthy hosts and expired state, persisting the changes before applying them in memory
//
// Unlike the per-request operations, CleanupExpired holds the map lock across the whole compute+persist+apply sequence (rather than releasing it during persistence)
// This keeps the snapshot it computed valid through apply, so it cannot act on stale data
// The latency-sensitive per-request operations still keep persistence off the lock
func (p *Provider) CleanupExpired(ctx context.Context) error {
	// Clean up unhealthy hosts (Mu domain)
	err := p.cleanupDomain(ctx, &p.writeMu, &p.Mu, p.CleanupUnhealthyHosts)
	if err != nil {
		return fmt.Errorf("failed to clean up unhealthy hosts: %w", err)
	}

	// Clean up terminal jobs whose retention has elapsed (Mu domain, where the jobs live)
	err = p.cleanupDomain(ctx, &p.writeMu, &p.Mu, p.CleanupExpiredTerminalJobs)
	if err != nil {
		return fmt.Errorf("failed to clean up expired terminal jobs: %w", err)
	}

	// Clean up expired consumed join tokens (Mu domain)
	err = p.cleanupDomain(ctx, &p.writeMu, &p.Mu, p.CleanupExpiredJoinTokens)
	if err != nil {
		return fmt.Errorf("failed to clean up expired join tokens: %w", err)
	}

	// Clean up expired state (StateMu domain)
	err = p.cleanupDomain(ctx, &p.stateWriteMu, &p.StateMu, p.CleanupExpiredState)
	if err != nil {
		return fmt.Errorf("failed to clean up expired state: %w", err)
	}

	// Drop runtime memberships whose lease expired, which live in memory only
	p.cleanupExpiredRuntimes()

	return nil
}

// cleanupDomain computes, persists, and applies a cleanup change set atomically while holding the domain's write mutex and map lock
func (p *Provider) cleanupDomain(ctx context.Context, writeMu *sync.Mutex, lock *sync.RWMutex, compute func(changes *Changes) func()) error {
	writeMu.Lock()
	defer writeMu.Unlock()
	lock.Lock()
	defer lock.Unlock()

	changes := NewChanges()
	defer changes.Release()

	// Compute the changes to apply
	// This is an in-memory operation
	apply := compute(changes)
	if changes.IsEmpty() {
		return nil
	}

	// Persist the changes to the DB
	err := p.PersistHook.PersistChanges(ctx, changes)
	if err != nil {
		return fmt.Errorf("error persisting changes: %w", err)
	}

	// Apply the changes in-memory
	// This can't fail
	apply()

	return nil
}

// persistThenApply persists the change set and, only if persistence succeeds, applies the in-memory mutation under the given lock
//
// This implements the "persist before apply" strategy: the backing store is updated first, and memory is touched only after a successful commit
// As a result the in-memory state and the backing store cannot diverge, and there is nothing to roll back on failure
//
// The caller must hold the domain write mutex (writeMu or stateWriteMu) for the whole compute+persist+apply sequence, and must not be holding lock when calling this
// apply must not fail and is a no-op when there are no changes
func (p *Provider) persistThenApply(ctx context.Context, lock *sync.RWMutex, changes *Changes, apply func()) error {
	if changes.IsEmpty() {
		return nil
	}

	// Persist changes in the DB
	err := p.PersistHook.PersistChanges(ctx, changes)
	if err != nil {
		return fmt.Errorf("error persisting changes: %w", err)
	}

	// Apply the changes in-memory
	lock.Lock()
	// This can't fail
	apply()
	lock.Unlock()

	return nil
}

func (p *Provider) HealthCheckPolicy() *components.HealthCheckPolicy {
	return p.Cfg.HealthCheckPolicy()
}

func (p *Provider) RenewLeaseInterval() time.Duration {
	// The recommended interval is the bigger of: the lease duration less 10s, or half of the lease duration
	if p.Cfg.AlarmsLeaseDuration < 20*time.Second {
		return p.Cfg.AlarmsLeaseDuration / 2
	}

	return p.Cfg.AlarmsLeaseDuration - 10*time.Second
}

// IsHostHealthy checks if a host is healthy based on its last health check time.
// Must be called while holding at least a read lock.
func (p *Provider) IsHostHealthy(h *Host) bool {
	return p.Clock.Since(h.LastHealthCheck) < p.Cfg.HostHealthCheckDeadline
}

// CleanupUnhealthyHosts computes the changes needed to remove unhealthy hosts and their
// associated data, recording them in changes
// It returns an apply function that performs the in-memory deletions
// Must be called while holding at least a read lock on Mu
// apply must be called while holding the Mu write lock (after the changes have been persisted)
func (p *Provider) CleanupUnhealthyHosts(changes *Changes) (apply func()) {
	var (
		deleteHostIDs   []string
		deleteAddresses []string
		deleteActors    []ActorKey
	)

	for id, h := range p.Hosts {
		if p.IsHostHealthy(h) {
			continue
		}

		deleteHostIDs = append(deleteHostIDs, id)
		deleteAddresses = append(deleteAddresses, h.Address)
		changes.Hosts.Delete = append(changes.Hosts.Delete, id)

		// Delete host actor types
		for _, hat := range p.HostActorTypes[id] {
			changes.HostActorTypes.Delete = append(changes.HostActorTypes.Delete, HostActorTypeKey{
				HostID:    hat.HostID,
				ActorType: hat.ActorType,
			})
		}

		// Remove active actors on this host
		for key, actor := range p.ActiveActors {
			if actor.HostID != id {
				continue
			}

			deleteActors = append(deleteActors, key)
			changes.ActiveActors.Delete = append(changes.ActiveActors.Delete, key)
		}
	}

	clearLeasesApply := p.stageClearActorAlarmLeases(deleteActors, nil, changes)

	// Return the function that applies the changes in-memory
	return func() {
		for i, id := range deleteHostIDs {
			delete(p.Hosts, id)
			delete(p.HostsByAddress, deleteAddresses[i])
			delete(p.HostActorTypes, id)
		}
		for _, key := range deleteActors {
			delete(p.ActiveActors, key)
		}
		clearLeasesApply()
	}
}

// stageClearActorAlarmLeases stages lease removals for every live leased alarm belonging to actors, skipping any alarm IDs in skipAlarmIDs
// Expired leases keep their lease ID so a stale execution cannot finalize an occurrence whose lease already expired
// Must be called while holding at least a read lock on Mu, and the returned apply function must run under the Mu write lock
func (p *Provider) stageClearActorAlarmLeases(actors []ActorKey, skipAlarmIDs map[string]struct{}, changes *Changes) func() {
	if len(actors) == 0 {
		return func() {}
	}

	now := p.Clock.Now()
	actorSet := make(map[ActorKey]struct{}, len(actors))
	for _, key := range actors {
		actorSet[key] = struct{}{}
	}

	type alarmUpdate struct {
		key     AlarmKey
		updated *Alarm
	}
	var updates []alarmUpdate

	for k, a := range p.Alarms {
		if !a.LeaseValid(now) {
			continue
		}

		_, match := actorSet[a.GetActorKey()]
		if !match {
			continue
		}

		if skipAlarmIDs != nil {
			_, skip := skipAlarmIDs[a.ID]
			if skip {
				continue
			}
		}

		// Preserve LeaseID while clearing LeaseExpiration so only the interrupted execution can finalize after a self-halt
		updated := a.Clone()
		updated.LeaseExpiration = nil
		updates = append(updates, alarmUpdate{key: k, updated: updated})
		changes.Alarms.Set = append(changes.Alarms.Set, AlarmChange{Key: updated.ID, Value: updated})
	}

	if len(updates) == 0 {
		return func() {}
	}

	return func() {
		for _, au := range updates {
			p.Alarms[au.key] = au.updated
			p.AlarmsByID[au.updated.ID] = au.updated
		}
	}
}

// CleanupExpiredState computes the changes needed to remove expired state, recording them in changes
// It returns an apply function that performs the in-memory deletions
// Must be called while holding at least a read lock on StateMu
// apply must be called while holding the StateMu write lock (after the changes have been persisted)
func (p *Provider) CleanupExpiredState(changes *Changes) (apply func()) {
	now := p.Clock.Now()

	var deleteKeys []ActorKey
	for key, state := range p.ActorState {
		if state.IsExpired(now) {
			deleteKeys = append(deleteKeys, key)
			changes.ActorState.Delete = append(changes.ActorState.Delete, key)
		}
	}

	// Return the function that applies the changes in-memory
	return func() {
		for _, key := range deleteKeys {
			p.deleteStateEntry(key)
		}
	}
}

// deleteStateEntry removes an actor's state from memory together with its workflow events, which never outlive the state they belong to
// The persistence hook removes the events of every deleted state row in the same way
// Must be called while holding the StateMu write lock
func (p *Provider) deleteStateEntry(key ActorKey) {
	delete(p.ActorState, key)
	delete(p.WorkflowEvents, key)
}

// CleanupExpiredTerminalJobs removes the terminal-job records whose retention has elapsed, and returns the function that applies the removal in memory.
// Must be called while holding the Mu write lock.
func (p *Provider) CleanupExpiredTerminalJobs(changes *Changes) (apply func()) {
	now := p.Clock.Now()

	var deleteIDs []string
	for jobID, d := range p.TerminalJobs {
		if d.HasExpired(now) {
			deleteIDs = append(deleteIDs, jobID)
			changes.TerminalJobs.Delete = append(changes.TerminalJobs.Delete, jobID)
		}
	}

	// Return the function that applies the changes in-memory
	return func() {
		for _, jobID := range deleteIDs {
			delete(p.TerminalJobs, jobID)
		}
	}
}

// CleanupExpiredJoinTokens removes consumed join tokens whose expiry has elapsed
// Must be called while holding the Mu write lock
func (p *Provider) CleanupExpiredJoinTokens(changes *Changes) (apply func()) {
	nowUTC := p.Clock.Now().UTC()

	var deleteTokens []string
	for token, exp := range p.ConsumedJoinTokens {
		if exp.Before(nowUTC) {
			deleteTokens = append(deleteTokens, token)
			changes.ConsumedJoinTokens.Delete = append(changes.ConsumedJoinTokens.Delete, token)
		}
	}

	return func() {
		for _, token := range deleteTokens {
			delete(p.ConsumedJoinTokens, token)
		}
	}
}

// CountActiveActorsOnHost counts actors of a specific type on a host.
// Must be called while holding at least a read lock.
func (p *Provider) CountActiveActorsOnHost(hostID, actorType string) int {
	count := 0
	for _, actor := range p.ActiveActors {
		if actor.HostID == hostID && actor.ActorType == actorType {
			count++
		}
	}
	return count
}
