package actorcore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alphadose/haxmap"
	"github.com/italypaleale/go-kit/eventqueue"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/utils/clock"

	"github.com/italypaleale/francis/actor"
	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/tracing"
	"github.com/italypaleale/francis/internal/types"
	"github.com/italypaleale/francis/protocol"
)

const (
	// defaultActorsMapSize is the initial size of the active actors map
	// Must be a power of 2
	defaultActorsMapSize = 128
	// actorBusyReEnqueueInterval extends the idle time of an actor that is busy when selected for deactivation
	actorBusyReEnqueueInterval = 10 * time.Second
)

// ErrActorTypeAlreadyRegistered is returned by RegisterActor when the actor type is already registered on this host
// Registering a type twice would replace its factory and configuration, so the second registration is rejected instead
var ErrActorTypeAlreadyRegistered = errors.New("actor type is already registered on this host")

// RemoveActorFunc removes an actor from the placement store when it is deactivated on this host
// In local mode this calls the provider directly
// In remote mode it notifies the runtime
type RemoveActorFunc func(ctx context.Context, r ref.ActorRef) error

// Options configures a Manager
type Options struct {
	// Service is passed to actor factories so actors can call back into the host
	Service *actor.Service
	// RemoveActor removes an actor from the placement store on deactivation
	RemoveActor RemoveActorFunc
	// Logger is the slog logger
	Logger *slog.Logger
	// Clock, overridable for testing
	Clock clock.WithTicker
	// ProviderRequestTimeout bounds calls made during deactivation
	ProviderRequestTimeout time.Duration
	// ShutdownGracePeriod bounds how long a halted actor's in-flight call is allowed to drain
	ShutdownGracePeriod time.Duration
}

// Manager owns the lifecycle of the actors active on a host: activation, turn-based invocation, idle deactivation, and halting
// It is shared by the local and remote host implementations
type Manager struct {
	service                *actor.Service
	removeActor            RemoveActorFunc
	log                    *slog.Logger
	clock                  clock.WithTicker
	providerRequestTimeout time.Duration
	shutdownGracePeriod    time.Duration

	started    atomic.Bool
	draining   atomic.Bool
	abandoning atomic.Int32

	// ActorFactories holds the factory for each registered actor type, keyed by actor type
	ActorFactories map[string]actor.Factory
	// ActorsConfig holds the configuration for each registered actor type, keyed by actor type
	ActorsConfig map[string]components.ActorHostType
	// capacityGroups holds one strict, host-local concurrency semaphore per capacity group, keyed by group name
	capacityGroups map[string]*capacitySemaphore
	// actorTypeCapacityGroup maps an actor type to the capacity group it belongs to, for the types that opted into one
	actorTypeCapacityGroup map[string]string
	// actorTypeLockMode holds the lock mode of each registered actor type, which is stamped onto every actor instance the type activates
	// It is kept separate from ActorsConfig because that struct is the placement store's view of an actor type, and the lock mode is purely host-local
	actorTypeLockMode map[string]LockMode
	// singletons holds the singleton actor types registered before start, whose singleton instance BootstrapSingletons bootstraps once the host is ready
	singletons []singletonRegistration
	// Actors holds the actors currently active on this host, keyed by "actorType/actorID"
	Actors *haxmap.Map[string, *ActiveActor]
	// IdleProcessor schedules actors for deactivation when they become idle
	IdleProcessor *eventqueue.Processor[string, *ActiveActor]

	// createLock serializes the creation of new active actors so concurrent cold-start invocations of the same actor produce a single instance
	createLock sync.Mutex

	// workflowDefinitions are the definitions served by the built-in actors registered on this host, reported by host snapshots
	workflowDefinitions []protocol.WorkflowDefinitionInfo

	// forceHalt is closed by HaltAllWithin when its timeout expires, cutting the in-flight calls of halting actors short
	forceHalt     chan struct{}
	forceHaltOnce sync.Once

	// inflightMu guards inflightCalls
	inflightMu sync.Mutex
	// inflightCalls coalesces concurrent peer requests that carry the same RequestID so a retry arriving while the first execution is still in progress shares the result rather than running the actor a second time
	inflightCalls map[string]*inflightCall
}

// NewManager returns a Manager ready to register actors
func NewManager(opts Options) *Manager {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Clock == nil {
		opts.Clock = &clock.RealClock{}
	}

	return &Manager{
		service:                opts.Service,
		removeActor:            opts.RemoveActor,
		log:                    opts.Logger,
		clock:                  opts.Clock,
		providerRequestTimeout: opts.ProviderRequestTimeout,
		shutdownGracePeriod:    opts.ShutdownGracePeriod,
		ActorFactories:         map[string]actor.Factory{},
		ActorsConfig:           map[string]components.ActorHostType{},
		capacityGroups:         map[string]*capacitySemaphore{},
		actorTypeCapacityGroup: map[string]string{},
		actorTypeLockMode:      map[string]LockMode{},
		Actors:                 haxmap.New[string, *ActiveActor](defaultActorsMapSize),
		forceHalt:              make(chan struct{}),
		inflightCalls:          map[string]*inflightCall{},
	}
}

// SetLogger replaces the logger, used once the host has learned its ID
func (m *Manager) SetLogger(log *slog.Logger) {
	m.log = log
}

// CheckRegistration returns the error RegisterActor would return for a duplicate type or invalid options, without registering anything
// Callers that register several types together use it to reject the whole batch before registering any of them
func (m *Manager) CheckRegistration(actorType string, opts RegisterActorOptions) error {
	_, exists := m.ActorsConfig[actorType]
	if exists {
		return fmt.Errorf("%w: %q", ErrActorTypeAlreadyRegistered, actorType)
	}

	// Validate applies defaults to opts, which is a copy here, so the caller's options are left untouched
	return opts.Validate()
}

// RegisterActor registers a factory and configuration for an actor type
// It must be called before Start, and returns ErrActorTypeAlreadyRegistered if the type was already registered
func (m *Manager) RegisterActor(actorType string, factory actor.Factory, opts RegisterActorOptions) error {
	if m.started.Load() {
		return errors.New("cannot call RegisterActor after the host has started")
	}

	// Reject a duplicate before touching any state, so the first registration stays intact
	_, exists := m.ActorsConfig[actorType]
	if exists {
		return fmt.Errorf("%w: %q", ErrActorTypeAlreadyRegistered, actorType)
	}

	// Validate also applies the option defaults, so it must run on the options that are recorded
	err := opts.Validate()
	if err != nil {
		return err
	}

	// Enroll the type in its capacity group, if one was configured, so its executions are gated on this host
	// This runs before the type is recorded, so a rejected group leaves no partial registration behind
	if opts.CapacityGroup != "" {
		err = m.registerCapacityGroup(actorType, opts.CapacityGroup, opts.CapacityGroupLimit)
		if err != nil {
			return err
		}
	}

	// #nosec G115 -- We have validated in opts.Validate that this is <= MaxInt32
	concurrencyLimit := int32(opts.ConcurrencyLimit)

	m.ActorsConfig[actorType] = components.ActorHostType{
		ActorType:                actorType,
		IdleTimeout:              opts.IdleTimeout,
		ConcurrencyLimit:         concurrencyLimit,
		DeactivationTimeout:      opts.DeactivationTimeout,
		MaxAttempts:              opts.MaxAttempts,
		InitialRetryDelay:        opts.InitialRetryDelay,
		CompletedJobRetention:    opts.CompletedJobRetention,
		DeadLetteredJobRetention: opts.DeadLetteredJobRetention,
	}
	m.ActorFactories[actorType] = factory
	m.actorTypeLockMode[actorType] = opts.LockMode

	return nil
}

// registerCapacityGroup enrolls an actor type into a host-local capacity group, creating the group's semaphore on first use
// Every type sharing a group must agree on the limit, since they all draw from the same budget
func (m *Manager) registerCapacityGroup(actorType string, group string, limit int) error {
	existing, ok := m.capacityGroups[group]
	if ok {
		if existing.limit != limit {
			return fmt.Errorf("actor type %q joins capacity group %q with limit %d, but the group was already declared with limit %d", actorType, group, limit, existing.limit)
		}
	} else {
		m.capacityGroups[group] = newCapacitySemaphore(limit)
	}

	m.actorTypeCapacityGroup[actorType] = group
	return nil
}

// TryAcquireCapacity reserves a capacity-group slot for one execution of the given actor type, without blocking
// It returns admitted=true (with a release function to call once the execution finishes) when the type is ungated or a slot was free, and admitted=false when the type's group is full and the caller should decline the work so it re-routes to another host
func (m *Manager) TryAcquireCapacity(actorType string) (release func(), admitted bool) {
	// A type that opted into no group is never gated
	group, ok := m.actorTypeCapacityGroup[actorType]
	if !ok {
		return func() {}, true
	}

	sem := m.capacityGroups[group]
	if !sem.tryAcquire() {
		return nil, false
	}

	return sem.release, true
}

// ActorConfig returns the configuration for an actor type
func (m *Manager) ActorConfig(actorType string) (components.ActorHostType, bool) {
	cfg, ok := m.ActorsConfig[actorType]
	return cfg, ok
}

// RegisteredActorTypes returns the configuration of all registered actor types
func (m *Manager) RegisteredActorTypes() []components.ActorHostType {
	list := make([]components.ActorHostType, len(m.ActorsConfig))
	var i int
	for _, ac := range m.ActorsConfig {
		list[i] = ac
		i++
	}
	return list
}

// Start creates the idle actor processor and marks the manager started so no more actor types can be registered
func (m *Manager) Start() {
	m.started.Store(true)
	m.draining.Store(false)
	m.IdleProcessor = eventqueue.NewProcessor(eventqueue.Options[string, *ActiveActor]{
		Clock:     m.clock,
		ExecuteFn: m.HandleIdleActor,
	})
}

// Close stops the idle actor processor
func (m *Manager) Close() {
	if m.IdleProcessor != nil {
		_ = m.IdleProcessor.Close()
	}
}

// LockAndInvoke gets or creates the actor, acquires its exclusive (write) turn-based lock, and runs fn with the actor instance
func (m *Manager) LockAndInvoke(parentCtx context.Context, r ref.ActorRef, fn func(ctx context.Context, act *ActiveActor) (any, error)) (any, error) {
	// Get the actor, which may create it
	act, err := m.getOrCreateActor(parentCtx, r)
	if err != nil {
		return nil, err
	}

	return m.lockAndInvokeActor(parentCtx, act, false, fn)
}

// LockAndInvokeActive runs fn against an actor's exclusive (write) lock only if it is already active on this host
// It never activates the actor, returning actor.ErrActorNotActive when the actor is not active, so active-only invocations can be honored authoritatively here
func (m *Manager) LockAndInvokeActive(parentCtx context.Context, r ref.ActorRef, fn func(ctx context.Context, act *ActiveActor) (any, error)) (any, error) {
	// Only proceed if the actor is already active
	act, ok := m.Actors.Get(r.String())
	if !ok || act == nil {
		return nil, actor.ErrActorNotActive
	}

	return m.lockAndInvokeActor(parentCtx, act, false, fn)
}

// LockAndPeek gets or creates the actor, acquires its shared (read) turn-based lock, and runs fn with the actor instance
// Unlike LockAndInvoke, concurrent LockAndPeek calls against the same actor can run at the same time, as long as no LockAndInvoke call is in progress
func (m *Manager) LockAndPeek(parentCtx context.Context, r ref.ActorRef, fn func(ctx context.Context, act *ActiveActor) (any, error)) (any, error) {
	// Get the actor, which may create it
	act, err := m.getOrCreateActor(parentCtx, r)
	if err != nil {
		return nil, err
	}

	return m.lockAndInvokeActor(parentCtx, act, true, fn)
}

// LockAndPeekActive runs fn against an actor's shared (read) lock only if it is already active on this host
// It never activates the actor, returning actor.ErrActorNotActive when the actor is not active, so active-only invocations can be honored authoritatively here
func (m *Manager) LockAndPeekActive(parentCtx context.Context, r ref.ActorRef, fn func(ctx context.Context, act *ActiveActor) (any, error)) (any, error) {
	// Only proceed if the actor is already active
	act, ok := m.Actors.Get(r.String())
	if !ok || act == nil {
		return nil, actor.ErrActorNotActive
	}

	return m.lockAndInvokeActor(parentCtx, act, true, fn)
}

// lockAndInvokeActor acquires the actor's turn-based lock and runs fn, canceling the call if the actor is halted mid-flight
// readOnly selects the shared (read) lock used by Peek
func (m *Manager) lockAndInvokeActor(parentCtx context.Context, act *ActiveActor, readOnly bool, fn func(ctx context.Context, act *ActiveActor) (any, error)) (any, error) {
	// Refuse a new turn once the host's shutdown or abandon barrier is established
	if m.draining.Load() || m.abandoning.Load() > 0 || act.abandoned.Load() {
		return nil, actor.ErrActorHalted
	}

	sharedLock := act.LockMode() == LockModeShared

	// A shared-mode actor synchronizes itself and mutates its own state, so none of its invocations are read-only and a Peek has no meaning against it
	if sharedLock && readOnly {
		return nil, ErrActorMethodUnsupported
	}

	// Determine the methods to use
	// A shared-mode actor takes the shared lock for every invocation and never the exclusive one
	acquire := act.Lock
	release := act.Unlock
	if readOnly || sharedLock {
		acquire = act.RLock
		release = act.RUnlock
	}

	// Create a context for this request, which allows us to stop it in-flight if needed
	ctx, cancel := context.WithCancelCause(parentCtx)
	defer cancel(nil)

	// Span the wait for the actor's turn, which is where a busy actor serializes concurrent callers
	lockCtx, lockSpan := tracing.Start(ctx, "actor.lock",
		trace.WithAttributes(tracing.ActorRef(act.Key())),
	)

	haltCh, err := acquire(lockCtx)
	tracing.End(lockSpan, err)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire lock for actor: %w", err)
	}
	defer release()

	// Expose the halt signal to the actor, so a handler that blocks for a long time can return as soon as the actor starts halting instead of waiting out the shutdown grace period below
	ctx = actor.WithHalting(ctx, haltCh)

	go func() {
		select {
		case <-haltCh:
			// The actor is being halted, so we need to cancel the context
			t := m.clock.NewTimer(m.shutdownGracePeriod)
			select {
			case <-t.C():
				// Graceful timeout has passed: forcefully cancel the context
				cancel(actor.ErrActorHalted)
				return
			case <-m.forceHalt:
				// A bounded shutdown ran out of time, so do not wait for the grace period
				t.Stop()
				cancel(actor.ErrActorHalted)
				return
			case <-act.forceCancelCh:
				// Ownership was lost, so cancel immediately without waiting out the grace period
				t.Stop()
				cancel(actor.ErrActorHalted)
				return
			case <-ctx.Done():
				// The method is returning (either fn() is done, or context was canceled)
				if !t.Stop() {
					<-t.C()
				}
				return
			}
		case <-act.forceCancelCh:
			// Ownership was lost before or concurrently with Halt
			cancel(actor.ErrActorHalted)
			return
		case <-ctx.Done():
			// The method is returning (either fn() is done, or context was canceled)
			return
		}
	}()

	// Span the actual actor method execution, separate from the turn-wait above
	execCtx, execSpan := tracing.Start(ctx, "actor.execute",
		trace.WithAttributes(tracing.ActorRef(act.Key())),
	)
	res, err := fn(execCtx, act)

	// A call that a halt cut short did not complete, even when the method returned without an error after its context was canceled, so it is reported as canceled
	// It is not reported as ErrActorHalted, which tells callers to retry, because the method did run and may have had effects
	if err == nil && errors.Is(context.Cause(ctx), actor.ErrActorHalted) {
		res = nil
		err = fmt.Errorf("%w: the actor was halted before the call completed", context.Canceled)
	}
	tracing.End(execSpan, err)
	return res, err
}

func (m *Manager) getOrCreateActor(parentCtx context.Context, r ref.ActorRef) (*ActiveActor, error) {
	key := r.String()

	// Fast path: the actor is already active, so return it without taking the creation lock
	// This keeps the hot path (invoking an already-active actor) lock-free
	a, ok := m.Actors.Get(key)
	if ok && a != nil {
		return a, nil
	}

	// Get the factory function
	fn, err := m.createActorFn(r)
	if err != nil {
		return nil, err
	}

	// Serialize creation so concurrent cold-start invocations of the same actor produce a single instance
	// We cannot rely on the map's getOrCompute here: it can hand each racing goroutine its own computed value, which would create duplicate instances with separate turn-based locks and state caches, breaking the single-activation guarantee
	m.createLock.Lock()
	defer m.createLock.Unlock()

	// Draining or abandoning holds this lock while barring activation, so its snapshot cannot miss a late actor
	if m.draining.Load() || m.abandoning.Load() > 0 {
		return nil, actor.ErrActorHalted
	}

	// Re-check under the lock in case another goroutine created the actor while we waited
	a, ok = m.Actors.Get(key)
	if ok && a != nil {
		return a, nil
	}

	// Span the cold-start activation, which runs the actor factory to build a fresh instance
	_, span := tracing.Start(parentCtx, "actor.activate",
		trace.WithAttributes(tracing.ActorRef(key)),
	)
	a = fn()
	m.Actors.Set(key, a)
	span.End()

	return a, nil
}

func (m *Manager) createActorFn(r ref.ActorRef) (func() *ActiveActor, error) {
	// We don't need a locking mechanism here as these maps are "locked" after the host has started
	factoryFn := m.ActorFactories[r.ActorType]
	if factoryFn == nil {
		return nil, errors.New("unsupported actor type")
	}

	idleTimeout := m.ActorsConfig[r.ActorType].IdleTimeout
	lockMode := m.actorTypeLockMode[r.ActorType]
	return func() *ActiveActor {
		instance := factoryFn(r.ActorID, m.service)
		return NewActiveActor(r, instance, idleTimeout, lockMode, m.IdleProcessor, m.clock)
	}, nil
}

// HaltAll halts all actors active on the host, gracefully
func (m *Manager) HaltAll() error {
	return m.haltAll(false)
}

// BarActivations establishes the permanent shutdown barrier that refuses new actor activations and turns
func (m *Manager) BarActivations() {
	m.createLock.Lock()
	m.draining.Store(true)
	m.createLock.Unlock()
}

// AbandonAll drops every actor active on the host without clearing any placement record
// It cancels in-flight turns immediately, upgrades already-deactivating actors to read-only, and blocks concurrent cold activations until teardown finishes
func (m *Manager) AbandonAll() error {
	m.createLock.Lock()
	m.abandoning.Add(1)
	var snapshot []*ActiveActor
	for _, act := range m.Actors.Iterator() {
		if act == nil {
			continue
		}

		act.markAbandoned()
		snapshot = append(snapshot, act)
	}

	m.createLock.Unlock()
	defer m.abandoning.Add(-1)

	return m.haltSnapshot(snapshot, true)
}

// HaltAllUserActors gracefully halts every non-built-in actor active on the host so Service.HaltAll never interrupts framework-managed built-in actors
func (m *Manager) HaltAllUserActors() error {
	var snapshot []*ActiveActor
	for _, act := range m.Actors.Iterator() {
		if act == nil || ref.IsBuiltInActorType(act.ActorType()) {
			continue
		}

		snapshot = append(snapshot, act)
	}

	return m.haltSnapshot(snapshot, false)
}

func (m *Manager) haltAll(abandon bool) error {
	var snapshot []*ActiveActor
	for _, act := range m.Actors.Iterator() {
		if act == nil {
			continue
		}

		if abandon {
			act.markAbandoned()
		}
		snapshot = append(snapshot, act)
	}

	return m.haltSnapshot(snapshot, abandon)
}

func (m *Manager) haltSnapshot(snapshot []*ActiveActor, abandon bool) error {
	// Deactivate all actors, each in its own goroutine
	errCh := make(chan error, len(snapshot))
	for _, act := range snapshot {
		go func(act *ActiveActor) {
			haltErr := m.haltActiveActor(act, true, abandon)
			// A previously started halt must finish too, so the host's timeout remains active for its running calls
			<-act.deactivationDone
			if haltErr != nil {
				haltErr = fmt.Errorf("failed to halt actor '%s': %w", act.Key(), haltErr)
			}
			errCh <- haltErr
		}(act)
	}

	// Collect all errors
	errs := make([]error, 0)
	for range snapshot {
		err := <-errCh
		if err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("error halting actors: %w", errors.Join(errs...))
	}

	return nil
}

// Halt gracefully halts a single actor that is active on this host
func (m *Manager) Halt(actorType string, actorID string) error {
	aRef := ref.NewActorRef(actorType, actorID)
	act, ok := m.Actors.Get(aRef.String())
	if !ok || act == nil {
		return actor.ErrActorNotHosted
	}

	err := m.HaltActiveActor(act, true)
	if err != nil {
		return fmt.Errorf("failed to halt actor: %w", err)
	}

	return nil
}

// HaltAndWait halts an actor on this host and waits for any already-running deactivation of that instance to complete before returning
func (m *Manager) HaltAndWait(actorType string, actorID string) error {
	aRef := ref.NewActorRef(actorType, actorID)
	act, ok := m.Actors.Get(aRef.String())
	if !ok || act == nil {
		return actor.ErrActorNotHosted
	}

	err := m.HaltActiveActor(act, true)
	<-act.deactivationDone
	if err != nil {
		return fmt.Errorf("failed to halt actor: %w", err)
	}

	return nil
}

// DeactivateForReroute drains in-flight turns, runs Deactivate, and drops the actor from the local map synchronously, while running placement removal asynchronously
// Remote job rejection uses this so local turns and Deactivate finish before the runtime re-routes the job, without deadlocking KindRemoveActor against the in-flight alarm execution on the runtime
func (m *Manager) DeactivateForReroute(ctx context.Context, actorType string, actorID string) error {
	aRef := ref.NewActorRef(actorType, actorID)
	key := aRef.String()
	act, ok := m.Actors.Get(key)
	if !ok || act == nil {
		return nil
	}

	if !act.deactivationStarted.CompareAndSwap(false, true) {
		select {
		case <-act.localDeactivated:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// Span the deactivation and guarantee both completion channels close on exit
	_, span := tracing.Start(context.Background(), "actor.deactivate",
		trace.WithAttributes(tracing.ActorRef(key)),
	)

	err := act.Halt(true)
	if errors.Is(err, ErrActorAlreadyHalted) {
		act.markLocalDeactivated()
		close(act.deactivationDone)
		tracing.End(span, nil)
		return nil
	} else if err != nil {
		act.markLocalDeactivated()
		close(act.deactivationDone)
		tracing.End(span, err)
		return fmt.Errorf("failed to halt actor: %w", err)
	}

	err = m.deactivateActor(act, act.abandoned.Load())
	if err != nil {
		m.log.Error("Actor returned an error during deactivation", slog.Any("error", err))
	}

	// Remove the halted activation from the local map before replying so no local or peer call can use it while the runtime re-routes
	current, stillPresent := m.Actors.Get(key)
	if stillPresent && current == act {
		m.Actors.GetAndDel(key)
	}
	act.markLocalDeactivated()

	if !stillPresent || current != act || act.abandoned.Load() {
		close(act.deactivationDone)
		tracing.End(span, nil)
		return nil
	}

	// Clear placement in the background so KindRemoveActor does not wait on the runtime's own in-flight ExecuteAlarm call
	bgCtx := context.WithoutCancel(ctx)
	go func() {
		defer close(act.deactivationDone)
		rmCtx, cancel := context.WithTimeout(bgCtx, m.providerRequestTimeout)
		defer cancel()
		rErr := m.removeActor(rmCtx, act.ref)
		if rErr != nil && !errors.Is(rErr, components.ErrNoActor) {
			m.log.Error("Failed to remove actor from the placement store", slog.String("actorRef", key), slog.Any("error", rErr))
			tracing.End(span, rErr)
			return
		}
		tracing.End(span, nil)
	}()

	return nil
}

// HaltDeferred halts an actor in the background, logging any error
func (m *Manager) HaltDeferred(actorType string, actorID string) {
	go func() {
		err := m.Halt(actorType, actorID)
		if err != nil {
			m.log.Error(
				"Failed to halt actor",
				slog.String("actorRef", ref.NewActorRef(actorType, actorID).String()),
				slog.Any("error", err),
			)
		}
	}()
}

// HandleIdleActor is the idle processor callback that deactivates an actor that has become idle, unless it is busy
func (m *Manager) HandleIdleActor(act *ActiveActor) {
	// Just because the actor is marked as idle, doesn't mean it's inactive
	// For example, there could be a long-running operation still in progress
	// We need to confirm the actor isn't busy, and we need to prevent others from starting new work on it
	// To do that, we use TryLock, which will give us a lock only if the actor isn't busy
	// If we get the lock, it means it's safe for us to dispose of it
	// (Note that TryLock does also reset the idleAt time, but we will ignore that)
	ok, _, err := act.TryLock()
	if err != nil {
		m.log.Error("Failed to try locking idle actor for deactivation", slog.String("actorRef", act.Key()), slog.Any("error", err))
		return
	}

	// If we did not acquire the lock, the actor is still busy
	// We will increase its idle time and re-enqueue it
	if !ok {
		m.log.Debug("Actor is busy and will not be deactivated; re-enqueueing it", slog.String("actorRef", act.Key()))
		act.UpdateIdleAt(actorBusyReEnqueueInterval)
		return
	}

	// Transfer the idle lock to deactivation without racing a host drain that may already own it
	m.haltIdleActor(act)
}

// haltIdleActor transfers a successful idle TryLock to deactivation or releases it to the caller that already owns deactivation
func (m *Manager) haltIdleActor(act *ActiveActor) {
	if !act.deactivationStarted.CompareAndSwap(false, true) {
		act.Unlock()
		return
	}

	// Ownership is claimed before spawning, so a drain waits for this deactivation instead of waiting on its idle lock
	go func() {
		haltErr := m.finishHaltActiveActor(act, false, false)
		if haltErr != nil {
			m.log.Error("Failed to deactivate idle actor", slog.String("actorRef", act.Key()), slog.Any("error", haltErr))
		}
	}()
}

// HaltActiveActor gracefully halts an actor's instance and removes it from the placement store
func (m *Manager) HaltActiveActor(act *ActiveActor, drain bool) (err error) {
	return m.haltActiveActor(act, drain, false)
}

// haltActiveActor gracefully halts an actor's instance, and unless abandon is set also removes it from the placement store
// An abandoned actor is one this host no longer owns, so its placement record is left alone and its Deactivate hook runs read-only
func (m *Manager) haltActiveActor(act *ActiveActor, drain bool, abandon bool) (err error) {
	if abandon {
		act.markAbandoned()
	}

	// Only one caller owns deactivation, while halt-all waits on its completion before the host unregisters
	if !act.deactivationStarted.CompareAndSwap(false, true) {
		return nil
	}

	return m.finishHaltActiveActor(act, drain, abandon)
}

// finishHaltActiveActor completes the deactivation whose ownership the caller already claimed
func (m *Manager) finishHaltActiveActor(act *ActiveActor, drain bool, abandon bool) (err error) {
	defer close(act.deactivationDone)
	defer act.markLocalDeactivated()
	key := act.Key()

	// Deactivation runs off the idle processor or shutdown, not a caller request, so it begins its own trace
	_, span := tracing.Start(context.Background(), "actor.deactivate",
		trace.WithAttributes(tracing.ActorRef(key)),
	)
	defer func() {
		tracing.End(span, err)
	}()

	m.log.Debug("Halting actor", slog.String("actorRef", key))

	// First, signal the actor's instance to halt, so it drains the current call and prevents more calls
	// Note that this call blocks until the current in-process request stops
	err = act.Halt(drain)
	if errors.Is(err, ErrActorAlreadyHalted) {
		// The actor is already halting, so nothing else to do here
		return nil
	} else if err != nil {
		return fmt.Errorf("failed to halt actor: %w", err)
	}

	// Send the actor a message it has been deactivated
	// Re-read act.abandoned so an idle or caller-initiated halt upgraded mid-flight by AbandonAll still runs read-only and leaves placement intact
	err = m.deactivateActor(act, abandon || act.abandoned.Load())
	if err != nil {
		// Even though the call to the actor's Deactivate method failed, we still need to continue with the deactivation process
		// Otherwise, we are in a state where the object is still in-memory and that will cause many issues
		m.log.Error("Actor returned an error during deactivation", slog.Any("error", err))
	}
	act.markLocalDeactivated()

	// Confirm this activation is still the one registered before changing its placement
	current, ok := m.Actors.Get(key)
	if !ok || current == nil || current != act {
		// If nothing was loaded, the actor was already deactivated
		return nil
	}

	// An abandoned actor only leaves the local table because its placement may already name the host that took it over
	if abandon || act.abandoned.Load() {
		m.Actors.GetAndDel(key)
		return nil
	}

	// Clear placement while the halted activation remains discoverable so a retry cannot create a replacement that this deactivation would orphan
	// This uses a background context because at this point it needs to not be tied to the caller's context
	// Once the decision to deactivate an actor has been made, we must go through with it or we could have an inconsistent state
	// TODO: Handle this error - should retry, and then maybe gracefully exit?
	ctx, cancel := context.WithTimeout(context.Background(), m.providerRequestTimeout)
	defer cancel()
	err = m.removeActor(ctx, act.ref)

	// Remove the halted activation even when clearing placement failed so it cannot remain permanently unusable in memory
	m.Actors.GetAndDel(key)

	if errors.Is(err, components.ErrNoActor) {
		// If the error is ErrNoActor, the actor was already deactivated in the placement store, so we can ignore it
		return nil
	} else if err != nil {
		return fmt.Errorf("failed to remove actor from the placement store: %w", err)
	}

	return nil
}

// deactivateActor drives the actor's optional Deactivate hook
// readOnly marks the context so the actor's client rejects state writes, used when the actor is being dropped because this host no longer owns it and its state now belongs to an instance elsewhere
func (m *Manager) deactivateActor(act *ActiveActor, readOnly bool) error {
	m.log.Debug("Deactivated actor", slog.String("actorRef", act.Key()))

	// Check if the actor implements the Deactivate method
	obj, ok := act.Instance.(actor.ActorDeactivate)
	if !ok {
		// Not an error - this is an optional interface
		return nil
	}

	// If the timeout is empty, there's nothing to do
	timeout := m.ActorsConfig[act.ActorType()].DeactivationTimeout
	if timeout <= 0 {
		return nil
	}

	// This uses a background context because it should be unrelated from the caller's context
	// Once the decision to deactivate an actor has been made, we must go through with it or we could have an inconsistent state
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if readOnly {
		ctx = types.WithReadOnly(ctx)
	}

	// Call the Deactivate method on the actor
	err := obj.Deactivate(ctx)
	if err != nil {
		return fmt.Errorf("error from actor: %w", err)
	}

	return nil
}
