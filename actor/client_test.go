package actor

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	msgpack "github.com/vmihailenco/msgpack/v5"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/builtinkey"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/types"
)

// fakeHost is a minimal actor.Host used to test Client's state caching and read-only guards without pulling in a real host implementation
type fakeHost struct {
	getStateCalls atomic.Int32
	getStateDelay time.Duration
	getStateValue int
	getStateErr   error

	listStatesRes  StateList
	listStatesErr  error
	listStatesType string
	listStatesOpts *ListStatesOpts

	jobs map[string]JobInfo
}

func (f *fakeHost) Invoke(context.Context, string, string, string, any, ...InvokeOption) (Envelope, error) {
	return nil, nil
}

func (f *fakeHost) InvokeStream(context.Context, string, string, string, string, io.Reader, ...InvokeOption) (string, io.ReadCloser, error) {
	return "", nil, nil
}

func (f *fakeHost) Peek(context.Context, string, string, string, any, ...InvokeOption) (Envelope, error) {
	return nil, nil
}

func (f *fakeHost) PeekStream(context.Context, string, string, string, string, io.Reader, ...InvokeOption) (string, io.ReadCloser, error) {
	return "", nil, nil
}

func (f *fakeHost) HaltAll() error {
	return nil
}

func (f *fakeHost) Halt(string, string) error {
	return nil
}

func (f *fakeHost) HaltDeferred(string, string) {
	// Nop
}

func (f *fakeHost) GetAlarm(context.Context, string, string, string) (AlarmProperties, error) {
	return AlarmProperties{}, nil
}

func (f *fakeHost) SetAlarm(context.Context, string, string, string, AlarmProperties) error {
	return nil
}

func (f *fakeHost) DeleteAlarm(context.Context, string, string, string) error {
	return nil
}

func (f *fakeHost) Dispatch(context.Context, string, string, string, any, JobProperties) (string, bool, error) {
	return "", false, nil
}

func (f *fakeHost) GetJob(_ context.Context, jobID string) (JobInfo, error) {
	if f.jobs != nil {
		info, ok := f.jobs[jobID]
		if !ok {
			return JobInfo{}, ErrJobNotFound
		}
		return info, nil
	}
	return JobInfo{}, nil
}

func (f *fakeHost) ListJobs(context.Context, string, string) ([]JobInfo, error) {
	return nil, nil
}

func (f *fakeHost) RetryJob(_ context.Context, jobID string) (string, error) {
	return "retried-" + jobID, nil
}

func (f *fakeHost) DeleteJob(context.Context, string, string, string, ...DeleteJobOption) error {
	return nil
}

func (f *fakeHost) SetState(context.Context, string, string, any, *SetStateOpts) error { return nil }

func (f *fakeHost) GetState(_ context.Context, _ string, _ string, dest any) error {
	f.getStateCalls.Add(1)
	if f.getStateDelay > 0 {
		time.Sleep(f.getStateDelay)
	}
	if f.getStateErr != nil {
		return f.getStateErr
	}

	p, ok := dest.(*int)
	if ok {
		*p = f.getStateValue
	}
	return nil
}

func (f *fakeHost) DeleteState(context.Context, string, string) error { return nil }

type failingDeleteStateHost struct {
	*fakeHost
	deleteErr   error
	deleteCalls int
}

func (h *failingDeleteStateHost) DeleteState(context.Context, string, string) error {
	h.deleteCalls++
	return h.deleteErr
}

func TestClientDeleteStatePreservesCacheUntilDeletionIsConfirmed(t *testing.T) {
	host := &failingDeleteStateHost{fakeHost: &fakeHost{getStateValue: 42}, deleteErr: errors.New("provider unavailable")}
	c := NewActorClient[int]("test", "instance", NewService(host))

	// Load the committed value before a transient deletion failure
	value, err := c.GetState(t.Context())
	require.NoError(t, err)
	require.Equal(t, 42, value)
	err = c.DeleteState(t.Context())
	require.ErrorIs(t, err, host.deleteErr)
	value, err = c.GetState(t.Context())
	require.NoError(t, err)
	require.Equal(t, 42, value)
	require.EqualValues(t, 1, host.getStateCalls.Load())

	// A successful retry publishes absence without requiring another provider read
	host.deleteErr = nil
	err = c.DeleteState(t.Context())
	require.NoError(t, err)
	value, err = c.GetState(t.Context())
	require.NoError(t, err)
	require.Zero(t, value)
	require.Equal(t, 2, host.deleteCalls)
	require.EqualValues(t, 1, host.getStateCalls.Load())
}

func TestClientDeleteStateClearsCacheWhenProviderConfirmsNotFound(t *testing.T) {
	host := &failingDeleteStateHost{fakeHost: &fakeHost{getStateValue: 42}, deleteErr: ErrStateNotFound}
	c := NewActorClient[int]("test", "instance", NewService(host))
	_, err := c.GetState(t.Context())
	require.NoError(t, err)

	// A missing provider record is authoritative even when the activation had cached an older value
	err = c.DeleteState(t.Context())
	require.ErrorIs(t, err, ErrStateNotFound)
	value, err := c.GetState(t.Context())
	require.NoError(t, err)
	require.Zero(t, value)
}

// storingStateHost keeps the last saved state MessagePack-encoded, as a provider would, so tests can tell the client's cache apart from what was stored
type storingStateHost struct {
	*fakeHost
	stored []byte
	setErr error
}

func (h *storingStateHost) SetState(_ context.Context, _ string, _ string, state any, _ *SetStateOpts) error {
	if h.setErr != nil {
		return h.setErr
	}

	data, err := msgpack.Marshal(state)
	if err != nil {
		return err
	}
	h.stored = data
	return nil
}

func (h *storingStateHost) GetState(_ context.Context, _ string, _ string, dest any) error {
	h.getStateCalls.Add(1)
	if h.stored == nil {
		return ErrStateNotFound
	}
	return msgpack.Unmarshal(h.stored, dest)
}

// cartState holds every kind of reference a deep copy has to follow
type cartState struct {
	Items  []string       `msgpack:"items"`
	Counts map[string]int `msgpack:"counts"`
	Owner  *string        `msgpack:"owner"`
}

func newCart() cartState {
	owner := "ale"
	return cartState{
		Items:  []string{"book", "pen"},
		Counts: map[string]int{"book": 1, "pen": 2},
		Owner:  &owner,
	}
}

// mutateCart changes every reference in st in place, without replacing any of them
func mutateCart(st cartState) {
	st.Items[0] = "changed"
	st.Counts["book"] = 99
	*st.Owner = "someone else"
}

func TestClientStateCacheIsDeepCopied(t *testing.T) {
	t.Run("changing a value GetState returned doesn't change the cache", func(t *testing.T) {
		host := &storingStateHost{fakeHost: &fakeHost{}}
		c := NewActorClient[cartState]("test", "instance", NewService(host))
		err := c.SetState(t.Context(), newCart(), nil)
		require.NoError(t, err)

		got, err := c.GetState(t.Context())
		require.NoError(t, err)
		mutateCart(got)

		got, err = c.GetState(t.Context())
		require.NoError(t, err)
		assert.Equal(t, newCart(), got)
		assert.Zero(t, host.getStateCalls.Load(), "the state should come from the cache")
	})

	t.Run("changing a value after passing it to SetState doesn't change the cache", func(t *testing.T) {
		host := &storingStateHost{fakeHost: &fakeHost{}}
		c := NewActorClient[cartState]("test", "instance", NewService(host))
		st := newCart()
		err := c.SetState(t.Context(), st, nil)
		require.NoError(t, err)
		mutateCart(st)

		got, err := c.GetState(t.Context())
		require.NoError(t, err)
		assert.Equal(t, newCart(), got)
	})

	t.Run("a change that failed to save never reaches the cache", func(t *testing.T) {
		host := &storingStateHost{fakeHost: &fakeHost{}}
		c := NewActorClient[cartState]("test", "instance", NewService(host))
		err := c.SetState(t.Context(), newCart(), nil)
		require.NoError(t, err)

		// The turn changes the state in place and then fails to save it
		st, err := c.GetState(t.Context())
		require.NoError(t, err)
		mutateCart(st)
		host.setErr = errors.New("provider unavailable")
		err = c.SetState(t.Context(), st, nil)
		require.ErrorIs(t, err, host.setErr)

		// The next turn sees what's stored, as a fresh activation would
		got, err := c.GetState(t.Context())
		require.NoError(t, err)
		assert.Equal(t, newCart(), got)

		var stored cartState
		err = msgpack.Unmarshal(host.stored, &stored)
		require.NoError(t, err)
		assert.Equal(t, stored, got)
	})

	t.Run("state loaded from the store is copied too", func(t *testing.T) {
		host := &storingStateHost{fakeHost: &fakeHost{}}
		data, err := msgpack.Marshal(newCart())
		require.NoError(t, err)
		host.stored = data
		c := NewActorClient[cartState]("test", "instance", NewService(host))

		got, err := c.GetState(t.Context())
		require.NoError(t, err)
		mutateCart(got)

		got, err = c.GetState(t.Context())
		require.NoError(t, err)
		assert.Equal(t, newCart(), got)
		assert.EqualValues(t, 1, host.getStateCalls.Load())
	})

	t.Run("concurrent Peek turns get independent values", func(t *testing.T) {
		host := &storingStateHost{fakeHost: &fakeHost{}}
		c := NewActorClient[cartState]("test", "instance", NewService(host))
		err := c.SetState(t.Context(), newCart(), nil)
		require.NoError(t, err)

		// Under the race detector, sharing the cached map between these turns would be reported as a data race
		peekCtx := types.WithReadOnly(t.Context())
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				st, gErr := c.GetState(peekCtx)
				assert.NoError(t, gErr)
				st.Counts["book"]++
				st.Items[0] = "changed"
			})
		}
		wg.Wait()

		got, err := c.GetState(t.Context())
		require.NoError(t, err)
		assert.Equal(t, newCart(), got)
	})

	t.Run("channels and functions are left nil", func(t *testing.T) {
		type withHandles struct {
			Name string
			Ch   chan struct{}
			Fn   func()
		}
		host := &fakeHost{}
		c := NewActorClient[withHandles]("test", "instance", NewService(host))
		err := c.SetState(t.Context(), withHandles{Name: "a", Ch: make(chan struct{}), Fn: func() {}}, nil)
		require.NoError(t, err)

		got, err := c.GetState(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "a", got.Name)
		assert.Nil(t, got.Ch)
		assert.Nil(t, got.Fn)
	})

	t.Run("the built-in client shares memory with its cache", func(t *testing.T) {
		// Built-in actors copy what they change themselves, so this client skips the copies
		host := &storingStateHost{fakeHost: &fakeHost{}}
		c := NewBuiltInActorClient[cartState](builtinkey.New(), "test", "instance", NewService(host))
		st := newCart()
		err := c.SetState(t.Context(), st, nil)
		require.NoError(t, err)
		mutateCart(st)

		got, err := c.GetState(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "changed", got.Items[0])
	})
}

func (f *fakeHost) ListStates(_ context.Context, actorType string, opts *ListStatesOpts) (StateList, error) {
	f.listStatesType = actorType
	f.listStatesOpts = opts
	return f.listStatesRes, f.listStatesErr
}

func TestClientCanTarget(t *testing.T) {
	builtInType := ref.BuiltInActorTypePrefix + "cronjob.test"

	// A regular client cannot target built-in actors, but can target ordinary ones
	pub := &client[any]{}
	assert.False(t, pub.canTarget(builtInType))
	assert.True(t, pub.canTarget("ordinary"))

	// The privileged built-in client can target anything
	priv := &client[any]{privileged: true}
	assert.True(t, priv.canTarget(builtInType))
	assert.True(t, priv.canTarget("ordinary"))
}

// TestClientRejectsBuiltInTarget verifies the public client refuses to operate on a built-in actor, returning before it reaches the host
func TestClientRejectsBuiltInTarget(t *testing.T) {
	ctx := context.Background()
	builtInType := ref.BuiltInActorTypePrefix + "cronjob.test"

	// The guard returns before the nil host is dereferenced, so a zero-value Service is enough
	c := NewActorClient[map[string]any](builtInType, "singleton", &Service{})

	err := c.SetState(ctx, nil, nil)
	require.ErrorIs(t, err, ErrActorTypeReserved)

	_, getErr := c.GetState(ctx)
	require.ErrorIs(t, getErr, ErrActorTypeReserved)

	err = c.DeleteState(ctx)
	require.ErrorIs(t, err, ErrActorTypeReserved)
	err = c.SetAlarm(ctx, "a", AlarmProperties{})
	require.ErrorIs(t, err, ErrActorTypeReserved)
	err = c.DeleteAlarm(ctx, "a")
	require.ErrorIs(t, err, ErrActorTypeReserved)

	_, _, dispatchErr := c.Dispatch(ctx, "run", nil)
	require.ErrorIs(t, dispatchErr, ErrActorTypeReserved)

	_, listErr := c.ListJobs(ctx)
	require.ErrorIs(t, listErr, ErrActorTypeReserved)

	_, listStatesErr := c.ListStates(ctx, nil)
	require.ErrorIs(t, listStatesErr, ErrActorTypeReserved)

	err = c.DeleteJob(ctx, "job")
	require.ErrorIs(t, err, ErrActorTypeReserved)

	// Invoking a built-in target is rejected regardless of which actor the client is bound to
	_, err = c.Invoke(ctx, builtInType, "singleton", "run", nil)
	require.ErrorIs(t, err, ErrActorTypeReserved)

	// Peeking a built-in target is rejected the same way
	_, err = c.Peek(ctx, builtInType, "singleton", "run", nil)
	require.ErrorIs(t, err, ErrActorTypeReserved)
}

// TestClientReadOnlyGuards verifies that every state-mutating client call is rejected under a read-only (Peek) context, while GetState and Peek/Invoke of other actors remain unaffected
func TestClientReadOnlyGuards(t *testing.T) {
	host := &fakeHost{getStateValue: 7}
	svc := NewService(host)
	c := NewActorClient[int]("widget", "w1", svc)

	ctx := types.WithReadOnly(t.Context())

	err := c.SetState(ctx, 1, nil)
	require.ErrorIs(t, err, ErrReadOnly)

	err = c.DeleteState(ctx)
	require.ErrorIs(t, err, ErrReadOnly)

	err = c.SetAlarm(ctx, "a", AlarmProperties{})
	require.ErrorIs(t, err, ErrReadOnly)

	err = c.DeleteAlarm(ctx, "a")
	require.ErrorIs(t, err, ErrReadOnly)

	_, _, err = c.Dispatch(ctx, "run", nil)
	require.ErrorIs(t, err, ErrReadOnly)

	// GetState is always allowed, even under a read-only context
	state, err := c.GetState(ctx)
	require.NoError(t, err)
	assert.Equal(t, 7, state)

	// Invoking or peeking another actor is unaffected by this actor's own read-only marker
	_, err = c.Invoke(ctx, "other", "id", "method", nil)
	require.NoError(t, err)
	_, err = c.Peek(ctx, "other", "id", "method", nil)
	require.NoError(t, err)
}

// TestClientGetStateConcurrentMissCollapsesToSingleFetch verifies that concurrent GetState calls racing on an empty cache (as happens with overlapping Peek turns) result in exactly one provider fetch
func TestClientGetStateConcurrentMissCollapsesToSingleFetch(t *testing.T) {
	host := &fakeHost{getStateValue: 42, getStateDelay: 50 * time.Millisecond}
	svc := NewService(host)
	c := NewActorClient[int]("widget", "w1", svc)

	const numCallers = 20
	results := make([]int, numCallers)
	errs := make([]error, numCallers)

	var wg sync.WaitGroup
	for i := range numCallers {
		wg.Go(func() {
			results[i], errs[i] = c.GetState(t.Context())
		})
	}
	wg.Wait()

	for i := range numCallers {
		require.NoError(t, errs[i])
		assert.Equal(t, 42, results[i])
	}

	assert.EqualValues(t, 1, host.getStateCalls.Load(), "concurrent cache misses must collapse into a single provider fetch")
}

// TestClientPeek verifies Peek forwards to the service and honors the same built-in-type guard as Invoke
func TestClientPeek(t *testing.T) {
	host := &fakeHost{}
	svc := NewService(host)
	c := NewActorClient[int]("widget", "w1", svc)

	_, err := c.Peek(t.Context(), "other", "id", "method", nil)
	require.NoError(t, err)

	builtInType := ref.BuiltInActorTypePrefix + "cronjob.test"
	_, err = c.Peek(t.Context(), builtInType, "singleton", "run", nil)
	require.ErrorIs(t, err, ErrActorTypeReserved)
}

// TestNewBuiltInActorClientIsPrivileged verifies the framework's client skips the built-in guard
func TestNewBuiltInActorClientIsPrivileged(t *testing.T) {
	builtInType := ref.BuiltInActorTypePrefix + "cronjob.test"

	c := NewBuiltInActorClient[map[string]any](builtinkey.New(), builtInType, "singleton", &Service{})
	cc, ok := c.(*client[map[string]any])
	require.True(t, ok)
	assert.True(t, cc.privileged)
	assert.True(t, cc.canTarget(builtInType))
}

// TestBuiltInKeyGatesRejectZeroKey verifies every builtinkey-gated entrypoint rejects a zero-value or reflect-forged Key
func TestBuiltInKeyGatesRejectZeroKey(t *testing.T) {
	var zero builtinkey.Key

	assert.Panics(t, func() {
		_ = NewBuiltInActorClient[any](zero, "widget", "w1", &Service{})
	})

	assert.Panics(t, func() {
		_ = WithInitialState(zero, "state", components.WorkflowLabels{Status: "pending"})
	})

	assert.Panics(t, func() {
		var setOpts SetStateOpts
		setOpts.SetWorkflowLabels(zero, components.WorkflowLabels{Status: "running"})
	})

	assert.Panics(t, func() {
		var setOpts SetStateOpts
		setOpts.SetAppendEvents(zero, nil)
	})

	assert.Panics(t, func() {
		var listOpts ListStatesOpts
		listOpts.SetWorkflowLabels(zero, components.WorkflowLabels{Status: "running"})
	})

	assert.Panics(t, func() {
		_, _ = BuiltInGetJob(zero, context.Background(), &Service{}, "j1")
	})

	assert.Panics(t, func() {
		_, _ = BuiltInRetryJob(zero, context.Background(), &Service{}, "j1")
	})
}

// TestClientRejectsReservedMethod verifies the public client refuses to invoke a reserved framework lifecycle method (such as bootstrap), while the privileged built-in client is allowed to drive it
func TestClientRejectsReservedMethod(t *testing.T) {
	ctx := context.Background()

	// A regular client cannot invoke a reserved method, and the guard returns before the nil host is dereferenced
	pub := NewActorClient[any]("widget", "w1", &Service{})
	_, err := pub.Invoke(ctx, "other", "id", ref.MethodBootstrap, nil)
	require.ErrorIs(t, err, ErrMethodReserved)
	_, err = pub.Peek(ctx, "other", "id", ref.MethodBootstrap, nil)
	require.ErrorIs(t, err, ErrMethodReserved)

	// The privileged built-in client may drive the reserved lifecycle, so it reaches the host instead of being rejected
	priv := NewBuiltInActorClient[any](builtinkey.New(), "widget", SingletonActorID, NewService(&fakeHost{}))
	_, err = priv.Invoke(ctx, "other", "id", ref.MethodBootstrap, nil)
	require.NoError(t, err)
}

// encodeState is a test helper that returns the envelope a host would produce for a state value
func encodeState(t *testing.T, v any) Envelope {
	t.Helper()

	data, err := msgpack.Marshal(v)
	require.NoError(t, err)

	return types.MsgpackEnvelope(data)
}

// TestClientListStates verifies the client lists its own actor type, decodes each state into T, and forwards the options untouched
func TestClientListStates(t *testing.T) {
	host := &fakeHost{
		listStatesRes: StateList{
			States: []StateInfo{
				{ActorID: "w1", Data: encodeState(t, 11)},
				{ActorID: "w2", Data: encodeState(t, 22)},
				// An actor listed without data keeps the zero value of T
				{ActorID: "w3"},
			},
			HasMore: true,
		},
	}
	svc := NewService(host)
	c := NewActorClient[int]("widget", "w1", svc)

	opts := &ListStatesOpts{IncludeData: true, After: "w0", Limit: 3}
	res, err := c.ListStates(t.Context(), opts)
	require.NoError(t, err)

	// The listing is always scoped to the actor type the client is bound to, and the options reach the host unchanged
	assert.Equal(t, "widget", host.listStatesType)
	assert.Same(t, opts, host.listStatesOpts)

	assert.True(t, res.HasMore)
	require.Len(t, res.States, 3)
	assert.Equal(t, TypedStateInfo[int]{ActorID: "w1", Data: 11}, res.States[0])
	assert.Equal(t, TypedStateInfo[int]{ActorID: "w2", Data: 22}, res.States[1])
	assert.Equal(t, TypedStateInfo[int]{ActorID: "w3", Data: 0}, res.States[2])
}

// TestClientListStatesDoesNotUseStateCache verifies that listing neither populates nor is served from the client's own state cache
func TestClientListStatesDoesNotUseStateCache(t *testing.T) {
	host := &fakeHost{
		getStateValue: 7,
		listStatesRes: StateList{
			States: []StateInfo{{ActorID: "w1", Data: encodeState(t, 99)}},
		},
	}
	svc := NewService(host)
	c := NewActorClient[int]("widget", "w1", svc)

	_, err := c.ListStates(t.Context(), &ListStatesOpts{IncludeData: true})
	require.NoError(t, err)

	// The listing included this actor's own state, but GetState must still read through to the host rather than serve the listed value
	state, err := c.GetState(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 7, state)
	assert.EqualValues(t, 1, host.getStateCalls.Load())
}

// TestClientListStatesReadOnly verifies listing is allowed during a Peek invocation, since it does not mutate the actor
func TestClientListStatesReadOnly(t *testing.T) {
	host := &fakeHost{
		listStatesRes: StateList{
			States: []StateInfo{{ActorID: "w1", Data: encodeState(t, 5)}},
		},
	}
	c := NewActorClient[int]("widget", "w1", NewService(host))

	res, err := c.ListStates(types.WithReadOnly(t.Context()), nil)
	require.NoError(t, err)
	require.Len(t, res.States, 1)
	assert.Equal(t, 5, res.States[0].Data)
}

// TestClientListStatesErrors verifies host errors and undecodable state are both surfaced to the caller
func TestClientListStatesErrors(t *testing.T) {
	t.Run("host error", func(t *testing.T) {
		listErr := errors.New("provider is down")
		c := NewActorClient[int]("widget", "w1", NewService(&fakeHost{listStatesErr: listErr}))

		_, err := c.ListStates(t.Context(), nil)
		require.ErrorIs(t, err, listErr)
	})

	t.Run("undecodable state", func(t *testing.T) {
		// A state that cannot be decoded into T fails the whole listing, and the error names the actor it came from
		host := &fakeHost{
			listStatesRes: StateList{
				States: []StateInfo{{ActorID: "w2", Data: encodeState(t, "not-a-number")}},
			},
		}
		c := NewActorClient[int]("widget", "w1", NewService(host))

		_, err := c.ListStates(t.Context(), &ListStatesOpts{IncludeData: true})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "w2")
	})
}

func TestJobGuardsReadOnlyAndBuiltInScoping(t *testing.T) {
	builtInType := ref.BuiltInActorTypePrefix + "taskpool.media"
	host := &fakeHost{
		jobs: map[string]JobInfo{
			"own-job":     {JobID: "own-job", ActorType: "widget", ActorID: "w1", Status: JobStatusDeadLettered},
			"other-job":   {JobID: "other-job", ActorType: "widget", ActorID: "w2", Status: JobStatusDeadLettered},
			"builtin-job": {JobID: "builtin-job", ActorType: builtInType, ActorID: "t1", Status: JobStatusDeadLettered},
		},
	}
	svc := NewService(host)
	c := NewActorClient[int]("widget", "w1", svc)

	// Read-only Peek contexts reject DeleteJob and RetryJob
	roCtx := types.WithReadOnly(t.Context())
	err := c.DeleteJob(roCtx, "own-job")
	require.ErrorIs(t, err, ErrReadOnly)
	_, err = c.RetryJob(roCtx, "own-job")
	require.ErrorIs(t, err, ErrReadOnly)

	// Client.GetJob and Client.RetryJob are scoped to (c.actorType, c.actorID)
	info, err := c.GetJob(t.Context(), "own-job")
	require.NoError(t, err)
	assert.Equal(t, "own-job", info.JobID)

	_, err = c.GetJob(t.Context(), "other-job")
	require.ErrorIs(t, err, ErrJobNotFound)
	_, err = c.RetryJob(t.Context(), "other-job")
	require.ErrorIs(t, err, ErrJobNotFound)

	newID, err := c.RetryJob(t.Context(), "own-job")
	require.NoError(t, err)
	assert.Equal(t, "retried-own-job", newID)

	// Public Service.GetJob and Service.RetryJob reject built-in actor jobs with ErrActorTypeReserved
	_, err = svc.GetJob(t.Context(), "builtin-job")
	require.ErrorIs(t, err, ErrActorTypeReserved)
	_, err = svc.RetryJob(t.Context(), "builtin-job")
	require.ErrorIs(t, err, ErrActorTypeReserved)
}
