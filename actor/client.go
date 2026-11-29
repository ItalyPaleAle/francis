package actor

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/italypaleale/francis/internal/builtinkey"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/types"
)

// Client allows interacting with the actor service, and it's pre-configured for the active actor
// A Client is bound to a single activation: it must not be shared across goroutines and must not be reused across activations.
// It is, however, shared across every turn of that activation (including concurrent Peek turns).
// GetState caches the fetched value in-memory so repeated calls avoid redundant store reads.
// The cache holds a shallow copy of T: when T is or contains a slice, map, or pointer, the value GetState returns and the value passed to SetState share their backing memory with the cache.
// Mutating that memory changes what later GetState calls return in this activation, even when the change was never saved with SetState, the turn that made it failed, or it was made in a Peek.
// To change the state, mutate a copy (or build a new value) and pass it to SetState, and treat the values GetState returns as read-only.
// Methods that mutate state (e.g. SetState, SetAlarm, Dispatch, etc) return ErrReadOnly when called from within a Peek/PeekStream invocation, since Peek must not mutate the actor
type Client[T any] interface {
	// SetState saves the actor's state.
	// The client keeps state as its cached value without copying it, so the caller must not mutate state's slices, maps, or pointers afterward.
	SetState(ctx context.Context, state T, opts *SetStateOpts) error
	// GetState retrieves the actor's state.
	// The returned value is a shallow copy of the cached value, so its slices, maps, and pointers must not be mutated.
	GetState(ctx context.Context) (state T, err error)
	// DeleteState deletes the actor's state.
	DeleteState(ctx context.Context) error
	// ListStates returns the actors of the current actor's type that have state stored, with the data decoded into T when requested.
	ListStates(ctx context.Context, opts *ListStatesOpts) (TypedStateList[T], error)
	// SetAlarm creates or replaces an alarm.
	SetAlarm(ctx context.Context, alarmName string, properties AlarmProperties) error
	// DeleteAlarm deletes an alarm.
	DeleteAlarm(ctx context.Context, alarmName string) error
	// Invoke synchronously invokes another actor and returns its response envelope.
	// Note: invoking/peeking your own actor from within its own turn deadlocks on the turn lock.
	Invoke(ctx context.Context, actorType string, actorID string, method string, data any, opts ...InvokeOption) (Envelope, error)
	// Peek synchronously performs a read-only invocation of another actor and returns its response envelope.
	// Note: invoking/peeking your own actor from within its own turn can deadlock on the turn lock.
	Peek(ctx context.Context, actorType string, actorID string, method string, data any, opts ...InvokeOption) (Envelope, error)
	// Dispatch sends a durable, fire-and-forget job to the current actor.
	// The returned created reports whether this call created the job, which one that coalesced onto a live job with the same idempotency key did not.
	Dispatch(ctx context.Context, method string, input any, opts ...JobOption) (jobID string, created bool, err error)
	// GetJob returns the information for a job by its ID, spanning both live and terminal jobs.
	GetJob(ctx context.Context, jobID string) (JobInfo, error)
	// ListJobs returns all of the current actor's jobs: the live ones, and any terminal record still retained.
	ListJobs(ctx context.Context) ([]JobInfo, error)
	// DeleteJob removes one of the current actor's jobs, whatever state it is in.
	DeleteJob(ctx context.Context, jobID string, opts ...DeleteJobOption) error
	// RetryJob re-dispatches a dead-lettered job and returns the new job ID.
	RetryJob(ctx context.Context, jobID string) (newJobID string, err error)
	// Halt the current actor upon returning.
	Halt()
}

// client is the concrete implementation of Client
type client[T any] struct {
	actorID   string
	actorType string

	service *Service

	// privileged marks the framework's built-in actor client, which is allowed to operate on built-in actor types
	// A regular client rejects built-in targets with ErrActorTypeReserved, so application actors cannot reach built-in actors through it
	privileged bool

	// stateMu guards hasState/state, since concurrent Peek turns can call GetState on this same client at once
	stateMu sync.RWMutex
	// hasState is set once the state has been fetched or written so subsequent GetState calls are served from the in-memory copy
	hasState bool
	state    T
}

// NewActorClient returns a new ActorClient object.
func NewActorClient[T any](actorType string, actorID string, service *Service) Client[T] {
	return &client[T]{
		actorType: actorType,
		actorID:   actorID,
		service:   service,
	}
}

// NewBuiltInActorClient returns a privileged client that is allowed to operate on built-in actor types, which the public client rejects.
// It is reserved for the framework's built-in actor machinery: the builtinkey.Key argument can only be supplied by francis-internal packages, since that package cannot be imported externally.
func NewBuiltInActorClient[T any](key builtinkey.Key, actorType string, actorID string, service *Service) Client[T] {
	key.MustBeValid()

	return &client[T]{
		actorType:  actorType,
		actorID:    actorID,
		service:    service,
		privileged: true,
	}
}

// canTarget reports whether this client may operate on the given actor type
// A regular client cannot target a built-in actor, while the privileged built-in client can
func (c *client[T]) canTarget(actorType string) bool {
	return c.privileged || !ref.IsBuiltInActorType(actorType)
}

// canInvokeMethod reports whether this client may invoke the given method
// A regular client cannot invoke a reserved framework lifecycle method (such as bootstrap), while the privileged built-in client can, since the framework drives those methods through it
func (c *client[T]) canInvokeMethod(method string) bool {
	return c.privileged || !ref.IsReservedMethod(method)
}

// SetState saves the actor's state.
func (c *client[T]) SetState(ctx context.Context, state T, opts *SetStateOpts) error {
	if !c.canTarget(c.actorType) {
		return ErrActorTypeReserved
	}
	if types.IsReadOnly(ctx) {
		return ErrReadOnly
	}

	err := c.service.setState(ctx, c.actorType, c.actorID, state, opts)
	if err != nil {
		return err
	}

	// Store the state in the local object
	// We need a lock for correctness, but it should not be possible for this method to be called concurrently
	c.stateMu.Lock()
	c.hasState = true
	c.state = state
	c.stateMu.Unlock()

	return nil
}

// GetState retrieves the actor's state.
func (c *client[T]) GetState(ctx context.Context) (state T, err error) {
	if !c.canTarget(c.actorType) {
		return state, ErrActorTypeReserved
	}

	// Fast path: serve the cached value, if another call (possibly a concurrent Peek) already populated it
	c.stateMu.RLock()
	if c.hasState {
		state = c.state
		c.stateMu.RUnlock()
		return state, nil
	}
	c.stateMu.RUnlock()

	// Slow path: take the write lock and re-check, since a concurrent caller may have populated the cache while we were waiting for it
	// This collapses concurrent cache misses (for example from overlapping Peek calls) into a single provider fetch
	c.stateMu.Lock()
	defer c.stateMu.Unlock()

	if c.hasState {
		// We not have a cached value to return
		return c.state, nil
	}

	err = c.service.getState(ctx, c.actorType, c.actorID, &state)
	// Ignore the error indicating the state can't be found, and return a zero state
	if err != nil && !errors.Is(err, ErrStateNotFound) {
		return state, err
	}

	// Store the state in the local object
	c.hasState = true
	c.state = state

	return state, nil
}

// DeleteState deletes the actor's state.
func (c *client[T]) DeleteState(ctx context.Context) error {
	if !c.canTarget(c.actorType) {
		return ErrActorTypeReserved
	}
	if types.IsReadOnly(ctx) {
		return ErrReadOnly
	}

	// Delete the state from the service first
	err := c.service.deleteState(ctx, c.actorType, c.actorID)
	if err != nil && !errors.Is(err, ErrStateNotFound) {
		return err
	}

	// Publish the confirmed absence so subsequent reads do not serve deleted state
	var zero T
	c.stateMu.Lock()
	c.hasState = true
	c.state = zero
	c.stateMu.Unlock()

	return err
}

// ListStates returns the actors of the current actor's type that have state stored.
func (c *client[T]) ListStates(ctx context.Context, opts *ListStatesOpts) (TypedStateList[T], error) {
	if !c.canTarget(c.actorType) {
		return TypedStateList[T]{}, ErrActorTypeReserved
	}

	// Listing is a read, so unlike the state mutators it is allowed during a Peek invocation
	// It also bypasses the client's state cache entirely, which only ever holds this actor's own state
	list, err := c.service.listStates(ctx, c.actorType, opts)
	if err != nil {
		return TypedStateList[T]{}, err
	}

	// Decode each state into T
	// An actor whose state is absent from the page (because the data wasn't requested, or because it's empty) keeps the zero value of T
	res := TypedStateList[T]{
		States:  make([]TypedStateInfo[T], len(list.States)),
		HasMore: list.HasMore,
	}
	for i := range list.States {
		res.States[i].ActorID = list.States[i].ActorID

		if list.States[i].Data == nil {
			continue
		}

		err = list.States[i].Data.Decode(&res.States[i].Data)
		if err != nil {
			return TypedStateList[T]{}, fmt.Errorf("failed to decode state for actor '%s': %w", list.States[i].ActorID, err)
		}
	}

	return res, nil
}

// SetAlarm creates or replaces an alarm.
func (c *client[T]) SetAlarm(ctx context.Context, alarmName string, properties AlarmProperties) error {
	if !c.canTarget(c.actorType) {
		return ErrActorTypeReserved
	}
	if types.IsReadOnly(ctx) {
		return ErrReadOnly
	}

	return c.service.setAlarm(ctx, c.actorType, c.actorID, alarmName, properties)
}

// DeleteAlarm deletes an alarm.
func (c *client[T]) DeleteAlarm(ctx context.Context, alarmName string) error {
	if !c.canTarget(c.actorType) {
		return ErrActorTypeReserved
	}
	if types.IsReadOnly(ctx) {
		return ErrReadOnly
	}

	return c.service.deleteAlarm(ctx, c.actorType, c.actorID, alarmName)
}

// Invoke synchronously invokes another actor and returns its response envelope.
func (c *client[T]) Invoke(ctx context.Context, actorType string, actorID string, method string, data any, opts ...InvokeOption) (Envelope, error) {
	if !c.canTarget(actorType) {
		return nil, ErrActorTypeReserved
	}
	if !c.canInvokeMethod(method) {
		return nil, ErrMethodReserved
	}

	return c.service.invoke(ctx, actorType, actorID, method, data, opts...)
}

// Peek synchronously performs a read-only invocation of another actor and returns its response envelope.
func (c *client[T]) Peek(ctx context.Context, actorType string, actorID string, method string, data any, opts ...InvokeOption) (Envelope, error) {
	if !c.canTarget(actorType) {
		return nil, ErrActorTypeReserved
	}
	if !c.canInvokeMethod(method) {
		return nil, ErrMethodReserved
	}

	return c.service.peek(ctx, actorType, actorID, method, data, opts...)
}

// Dispatch sends a durable, fire-and-forget job to the current actor.
func (c *client[T]) Dispatch(ctx context.Context, method string, input any, opts ...JobOption) (jobID string, created bool, err error) {
	if !c.canTarget(c.actorType) {
		return "", false, ErrActorTypeReserved
	}
	if types.IsReadOnly(ctx) {
		return "", false, ErrReadOnly
	}

	return c.service.dispatch(ctx, c.actorType, c.actorID, method, input, opts...)
}

// GetJob returns the information for one of the current actor's jobs by its ID, spanning both live and dead-lettered jobs
func (c *client[T]) GetJob(ctx context.Context, jobID string) (JobInfo, error) {
	if !c.canTarget(c.actorType) {
		return JobInfo{}, ErrActorTypeReserved
	}

	info, err := c.service.getJob(ctx, jobID)
	if err != nil {
		return JobInfo{}, err
	}

	if info.ActorType != c.actorType || info.ActorID != c.actorID {
		return JobInfo{}, ErrJobNotFound
	}

	return info, nil
}

// ListJobs returns all of the current actor's jobs,including running ones and any terminal record still retained.
func (c *client[T]) ListJobs(ctx context.Context) ([]JobInfo, error) {
	if !c.canTarget(c.actorType) {
		return nil, ErrActorTypeReserved
	}

	return c.service.listJobs(ctx, c.actorType, c.actorID)
}

// DeleteJob removes one of the current actor's jobs, whatever state it is in.
func (c *client[T]) DeleteJob(ctx context.Context, jobID string, opts ...DeleteJobOption) error {
	if !c.canTarget(c.actorType) {
		return ErrActorTypeReserved
	}
	if types.IsReadOnly(ctx) {
		return ErrReadOnly
	}

	return c.service.deleteJob(ctx, c.actorType, c.actorID, jobID, opts...)
}

// RetryJob re-dispatches one of the current actor's dead-lettered jobs and returns the new job ID
func (c *client[T]) RetryJob(ctx context.Context, jobID string) (newJobID string, err error) {
	if !c.canTarget(c.actorType) {
		return "", ErrActorTypeReserved
	}
	if types.IsReadOnly(ctx) {
		return "", ErrReadOnly
	}

	info, err := c.service.getJob(ctx, jobID)
	if err != nil {
		return "", err
	}

	if info.ActorType != c.actorType || info.ActorID != c.actorID {
		return "", ErrJobNotFound
	}

	return c.service.retryJob(ctx, jobID)
}

// Halt the current actor upon returning.
func (c *client[T]) Halt() {
	if !c.canTarget(c.actorType) {
		return
	}

	// We use the deferred halt because otherwise it would block the current goroutine, causing a deadlock.
	c.service.haltDeferred(c.actorType, c.actorID)
}
