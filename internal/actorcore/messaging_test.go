package actorcore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/alphadose/haxmap"
	"github.com/italypaleale/go-kit/eventqueue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	msgpack "github.com/vmihailenco/msgpack/v5"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/italypaleale/francis/actor"
	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/types"
	"github.com/italypaleale/francis/protocol"
)

// echoActor is a minimal actor that echoes the decoded request back as the result
// It implements both ActorInvoke and ActorPeek, prefixing the result differently so tests can tell which one ran
type echoActor struct{}

func (e *echoActor) Invoke(_ context.Context, method string, data actor.Envelope) (any, error) {
	var s string
	if data != nil {
		_ = data.Decode(&s)
	}
	return "echo:" + method + ":" + s, nil
}

func (e *echoActor) Peek(_ context.Context, method string, data actor.Envelope) (any, error) {
	var s string
	if data != nil {
		_ = data.Decode(&s)
	}
	return "peek:" + method + ":" + s, nil
}

type waitingDeactivateActor struct {
	echoActor

	started chan struct{}
	release <-chan struct{}
}

func (a *waitingDeactivateActor) Deactivate(ctx context.Context) error {
	// Keep the lifecycle hook open so an invocation can arrive before cleanup finishes
	close(a.started)
	select {
	case <-a.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// streamActor is a minimal actor that echoes the request body back through the streamed response
// It implements both ActorStream and ActorPeekStream, prefixing the result differently so tests can tell which one ran
type streamActor struct{}

func (s *streamActor) InvokeStream(_ context.Context, method string, reqContentType string, body io.Reader, w actor.StreamResponseWriter) error {
	in, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	w.SetContentType(reqContentType)
	_, err = w.Write([]byte("stream:" + method + ":" + string(in)))
	return err
}

func (s *streamActor) PeekStream(_ context.Context, method string, reqContentType string, body io.Reader, w actor.StreamResponseWriter) error {
	in, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	w.SetContentType(reqContentType)
	_, err = w.Write([]byte("peekstream:" + method + ":" + string(in)))
	return err
}

func streamFactory(_ string, _ *actor.Service) actor.Actor {
	return &streamActor{}
}

// invokeOnlyActor implements only ActorInvoke, used to prove a Peek against it is rejected
type invokeOnlyActor struct{}

func (a *invokeOnlyActor) Invoke(_ context.Context, _ string, _ actor.Envelope) (any, error) {
	return "invoked", nil
}

// bootstrapActor implements only actor.ActorBootstrapper, used to prove the reserved bootstrap method dispatches to Bootstrap rather than Invoke
// It records whether Bootstrap ran through a shared counter, since the factory builds a fresh instance per activation
// It also records the bootstrap payload, decoded from the envelope, to prove the data path
type bootstrapActor struct {
	calls *atomic.Int32
	err   error

	gotData atomic.Pointer[string]
}

func (a *bootstrapActor) Bootstrap(_ context.Context, data actor.Envelope) error {
	a.calls.Add(1)

	// Record the decoded payload when the caller provided one
	// data is an actor.Envelope in both local and remote paths, and nil when no bootstrap data was provided
	if data != nil {
		var s string
		_ = data.Decode(&s)
		if s != "" {
			a.gotData.Store(&s)
		}
	}

	return a.err
}

// bytesStreamWriter is a minimal in-memory actor.StreamResponseWriter for testing PeerInvokeStream directly
type bytesStreamWriter struct {
	contentType string
	buf         bytes.Buffer
}

func (w *bytesStreamWriter) SetContentType(ct string) {
	w.contentType = ct
}

func (w *bytesStreamWriter) Write(p []byte) (int, error) {
	return w.buf.Write(p)
}

// fakeResolver is a scripted PlacementResolver: each Resolve call returns the next placement, and IsLocal compares the placement to localHostID
type fakeResolver struct {
	localHostID  string
	placements   []*Placement
	resolveErrs  []error
	resolveCalls int
	confirmErr   error
	confirmCalls int
	invalidated  int
}

func (f *fakeResolver) Resolve(_ context.Context, _ ref.ActorRef, _ bool, _ bool) (*Placement, error) {
	i := f.resolveCalls
	f.resolveCalls++
	if i < len(f.resolveErrs) && f.resolveErrs[i] != nil {
		return nil, f.resolveErrs[i]
	}
	if i < len(f.placements) {
		return f.placements[i], nil
	}
	return nil, errors.New("fakeResolver: no more placements")
}

func (f *fakeResolver) ConfirmLocal(_ context.Context, _ ref.ActorRef) error {
	f.confirmCalls++
	return f.confirmErr
}

func (f *fakeResolver) Invalidate(_ ref.ActorRef) { f.invalidated++ }

func (f *fakeResolver) IsLocal(p *Placement) bool {
	return p != nil && p.HostID == f.localHostID
}

// fakePeer is a scripted PeerInvoker: each InvokeObject call returns the next result
type fakePeer struct {
	results  []peerObjResult
	calls    int
	lastReq  protocol.InvokeActorRequest
	lastAddr string
}

type peerObjResult struct {
	resp protocol.InvokeActorResponse
	err  *protocol.Error
}

func (f *fakePeer) InvokeObject(_ context.Context, address string, req protocol.InvokeActorRequest) (protocol.InvokeActorResponse, *protocol.Error) {
	f.lastReq = req
	f.lastAddr = address
	i := f.calls
	f.calls++
	if i < len(f.results) {
		return f.results[i].resp, f.results[i].err
	}
	return protocol.InvokeActorResponse{}, protocol.NewError(protocol.ErrCodeInternal, "fakePeer: no more results")
}

func (f *fakePeer) InvokeStream(_ context.Context, _ string, _ protocol.InvokeActorRequest, _ io.Reader) (string, io.ReadCloser, *protocol.Error) {
	return "", nil, protocol.NewError(protocol.ErrCodeInternal, "fakePeer: stream not implemented")
}

// newMessagingManager builds a Manager wired with a factory for the "testactor" type
func newMessagingManager(t *testing.T, factory actor.Factory) *Manager {
	t.Helper()
	clock := clocktesting.NewFakeClock(time.Now())
	m := &Manager{
		Actors:              haxmap.New[string, *ActiveActor](8),
		log:                 slog.New(slog.DiscardHandler),
		clock:               clock,
		shutdownGracePeriod: 5 * time.Second,
		ActorsConfig: map[string]components.ActorHostType{
			"testactor": {IdleTimeout: 5 * time.Minute},
		},
		ActorFactories: map[string]actor.Factory{
			"testactor": factory,
		},
	}
	m.IdleProcessor = eventqueue.NewProcessor(eventqueue.Options[string, *ActiveActor]{
		ExecuteFn: m.HandleIdleActor,
		Clock:     clock,
	})
	t.Cleanup(func() { _ = m.IdleProcessor.Close() })
	return m
}

func echoFactory(_ string, _ *actor.Service) actor.Actor { return &echoActor{} }

func decodeEnvelope(t *testing.T, env actor.Envelope) string {
	t.Helper()
	require.NotNil(t, env)
	var s string
	require.NoError(t, env.Decode(&s))
	return s
}

func TestManagerInvokeLocal(t *testing.T) {
	t.Run("claims and invokes a local actor", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}

		env, err := m.Invoke(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "x", false, false)
		require.NoError(t, err)
		assert.Equal(t, "echo:ping:x", decodeEnvelope(t, env))

		// The actor was not active, so it was authoritatively claimed before activation
		assert.Equal(t, 1, resolver.confirmCalls)
		assert.Equal(t, 0, peer.calls)
	})

	t.Run("a warm local actor is invoked without a claim", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}, {HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}
		aRef := ref.NewActorRef("testactor", "a1")

		// First call activates the actor and claims it
		_, err := m.Invoke(t.Context(), resolver, peer, aRef, "ping", "x", false, false)
		require.NoError(t, err)
		// Second call finds it already active, so no further claim is made
		_, err = m.Invoke(t.Context(), resolver, peer, aRef, "ping", "y", false, false)
		require.NoError(t, err)

		assert.Equal(t, 1, resolver.confirmCalls)
	})

	t.Run("a stale local placement re-resolves to the owning peer", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		// The first resolution routes here (stale), the second routes to the real owner
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}, {HostID: "h2", Address: "addr2"}},
			confirmErr:  actor.ErrActorNotHosted,
		}
		out, _ := msgpack.Marshal("from-peer")
		peer := &fakePeer{results: []peerObjResult{{resp: protocol.InvokeActorResponse{Data: out}}}}

		env, err := m.Invoke(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "x", false, false)
		require.NoError(t, err)
		assert.Equal(t, "from-peer", decodeEnvelope(t, env))

		// The stale placement was invalidated and the call retried against the peer
		assert.Equal(t, 1, resolver.invalidated)
		assert.Equal(t, 2, resolver.resolveCalls)
		assert.Equal(t, 1, peer.calls)
		assert.Equal(t, "addr2", peer.lastAddr)
	})
}

func TestManagerInvokeDuringDeactivation(t *testing.T) {
	tests := []struct {
		name      string
		readOnly  bool
		relocated bool
		want      string
	}{
		{name: "invoke", want: "echo:ping:x"},
		{name: "peek", readOnly: true, want: "peek:ping:x"},
		{name: "ownership moves", relocated: true, want: "from-peer"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// Pause both the Deactivate hook and placement removal to exercise each part of the transition
				deactivateStarted := make(chan struct{})
				deactivateRelease := make(chan struct{})
				removeStarted := make(chan struct{})
				removeRelease := make(chan struct{})

				releaseDeactivate := sync.OnceFunc(func() {
					close(deactivateRelease)
				})
				releaseRemove := sync.OnceFunc(func() {
					close(removeRelease)
				})

				defer releaseDeactivate()
				defer releaseRemove()

				var factoryCalls int
				m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor {
					factoryCalls++
					return &waitingDeactivateActor{started: deactivateStarted, release: deactivateRelease}
				})
				defer m.Close()

				m.ActorsConfig["testactor"] = components.ActorHostType{DeactivationTimeout: time.Minute}
				m.providerRequestTimeout = time.Minute
				m.removeActor = func(ctx context.Context, _ ref.ActorRef) error {
					close(removeStarted)
					select {
					case <-removeRelease:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}

				r := ref.NewActorRef("testactor", "idle")
				act, err := m.getOrCreateActor(t.Context(), r)
				require.NoError(t, err)

				m.HandleIdleActor(act)
				<-deactivateStarted

				// An invocation during deactivation must wait instead of consuming its retry against the halted instance
				resolver := &fakeResolver{
					localHostID: "h1",
					placements:  []*Placement{{HostID: "h1"}, {HostID: "h1"}},
				}
				peer := &fakePeer{}
				if tt.relocated {
					resolver.confirmErr = actor.ErrActorNotHosted
					resolver.placements[1] = &Placement{HostID: "h2", Address: "addr2"}
					out, marshalErr := msgpack.Marshal(tt.want)
					require.NoError(t, marshalErr)
					peer.results = []peerObjResult{{resp: protocol.InvokeActorResponse{Data: out}}}
				}
				type invokeResult struct {
					env actor.Envelope
					err error
				}
				resultCh := make(chan invokeResult, 1)
				go func() {
					env, invokeErr := m.Invoke(t.Context(), resolver, peer, r, "ping", "x", false, tt.readOnly)
					resultCh <- invokeResult{env: env, err: invokeErr}
				}()
				synctest.Wait()
				select {
				case result := <-resultCh:
					t.Fatalf("invocation returned before the Deactivate hook finished: %v", result.err)
				default:
				}

				// The hook finishing is insufficient because the old placement can still be removed afterward
				releaseDeactivate()
				<-removeStarted
				synctest.Wait()
				select {
				case result := <-resultCh:
					t.Fatalf("invocation returned before placement cleanup finished: %v", result.err)
				default:
				}
				assert.Equal(t, 1, factoryCalls)
				assert.Equal(t, 0, resolver.confirmCalls)

				// After cleanup, confirm ownership again before activating here or routing to a new owner
				releaseRemove()
				synctest.Wait()
				result := <-resultCh
				err = result.err
				require.NoError(t, err)
				assert.Equal(t, tt.want, decodeEnvelope(t, result.env))
				assert.Equal(t, 1, resolver.confirmCalls)
				if tt.relocated {
					assert.Equal(t, 1, factoryCalls)
					assert.Equal(t, 2, resolver.resolveCalls)
					assert.Equal(t, 1, resolver.invalidated)
					assert.Equal(t, 1, peer.calls)
					return
				}
				assert.Equal(t, 2, factoryCalls)
				assert.Equal(t, 1, resolver.resolveCalls)
				assert.Equal(t, 0, resolver.invalidated)
			})
		})
	}
}

func TestManagerInvokeDuringDeactivationCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Hold placement removal open so cancellation happens while the next invocation waits
		removeStarted := make(chan struct{})
		removeRelease := make(chan struct{})
		defer close(removeRelease)

		m := newMessagingManager(t, echoFactory)
		defer m.Close()

		m.ActorsConfig["testactor"] = components.ActorHostType{}
		m.providerRequestTimeout = time.Minute
		m.removeActor = func(ctx context.Context, _ ref.ActorRef) error {
			close(removeStarted)
			select {
			case <-removeRelease:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		r := ref.NewActorRef("testactor", "idle")
		act, err := m.getOrCreateActor(t.Context(), r)
		require.NoError(t, err)

		m.HandleIdleActor(act)
		<-removeStarted

		// A canceled caller must leave promptly without confirming placement or creating a replacement
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1"}, {HostID: "h1"}},
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		resultCh := make(chan error, 1)
		go func() {
			_, invokeErr := m.Invoke(ctx, resolver, &fakePeer{}, r, "ping", "x", false, false)
			resultCh <- invokeErr
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()

		err = <-resultCh
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, 0, resolver.confirmCalls)
		assert.Equal(t, 1, resolver.resolveCalls)

		current, ok := m.Actors.Get(r.String())
		assert.True(t, ok)
		assert.Same(t, act, current)
	})
}

func TestManagerInvokeBootstrap(t *testing.T) {
	t.Run("routes the reserved bootstrap method to ActorBootstrapper", func(t *testing.T) {
		var calls atomic.Int32
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor {
			return &bootstrapActor{calls: &calls}
		})
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}

		// A bootstrapActor implements only ActorBootstrapper, so a wrong route to Invoke would fail with ErrActorMethodUnsupported
		env, err := m.Invoke(t.Context(), resolver, &fakePeer{}, ref.NewActorRef("testactor", actor.SingletonActorID), ref.MethodBootstrap, nil, false, false)
		require.NoError(t, err)
		assert.Nil(t, env)
		assert.Equal(t, int32(1), calls.Load())
	})

	t.Run("delivers bootstrap data as an envelope", func(t *testing.T) {
		var calls atomic.Int32
		ba := &bootstrapActor{calls: &calls}
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor {
			return ba
		})
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}

		env, err := m.Invoke(t.Context(), resolver, &fakePeer{}, ref.NewActorRef("testactor", actor.SingletonActorID), ref.MethodBootstrap, "hello", false, false)
		require.NoError(t, err)
		assert.Nil(t, env)
		assert.Equal(t, int32(1), calls.Load())

		got := ba.gotData.Load()
		require.NotNil(t, got)
		assert.Equal(t, "hello", *got)
	})

	t.Run("peer bootstrap path also delivers data", func(t *testing.T) {
		// Directly exercise the peer path, which decodes the wire payload into an envelope before calling Bootstrap
		var calls atomic.Int32
		ba := &bootstrapActor{calls: &calls}
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor {
			return ba
		})
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}

		data, err := msgpack.Marshal("world")
		require.NoError(t, err)
		req := protocol.InvokeActorRequest{
			ActorType: "testactor",
			ActorID:   actor.SingletonActorID,
			Method:    ref.MethodBootstrap,
			Data:      data,
		}
		_, perr := m.PeerInvokeObject(t.Context(), resolver, req)
		require.Nil(t, perr)
		assert.Equal(t, int32(1), calls.Load())
		got := ba.gotData.Load()
		require.NotNil(t, got)
		assert.Equal(t, "world", *got)
	})

	t.Run("surfaces the Bootstrap error", func(t *testing.T) {
		var calls atomic.Int32
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor {
			return &bootstrapActor{calls: &calls, err: errors.New("boom")}
		})
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}

		env, err := m.Invoke(t.Context(), resolver, &fakePeer{}, ref.NewActorRef("testactor", actor.SingletonActorID), ref.MethodBootstrap, nil, false, false)
		require.Error(t, err)
		require.ErrorContains(t, err, "boom")
		assert.Nil(t, env)
		assert.Equal(t, int32(1), calls.Load())
	})

	t.Run("is a no-op for an actor that is not a ActorBootstrapper", func(t *testing.T) {
		// invokeOnlyActor does not implement ActorBootstrapper, so the bootstrap method has nothing to run and its Invoke must not be called
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor { return &invokeOnlyActor{} })
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}

		env, err := m.Invoke(t.Context(), resolver, &fakePeer{}, ref.NewActorRef("testactor", "a1"), ref.MethodBootstrap, nil, false, false)
		require.NoError(t, err)
		assert.Nil(t, env)
	})
}

func TestManagerInvokePeer(t *testing.T) {
	t.Run("invokes an actor on a peer", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h2", Address: "addr2"}},
		}
		out, _ := msgpack.Marshal("peer-result")
		peer := &fakePeer{results: []peerObjResult{{resp: protocol.InvokeActorResponse{Data: out}}}}

		env, err := m.Invoke(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "x", false, false)
		require.NoError(t, err)
		assert.Equal(t, "peer-result", decodeEnvelope(t, env))
		assert.Equal(t, "h2", peer.lastReq.TargetHostID)
		assert.Equal(t, 0, resolver.confirmCalls)
	})

	t.Run("a stale peer placement is invalidated and retried once", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h2", Address: "addr2"}, {HostID: "h3", Address: "addr3"}},
		}
		out, _ := msgpack.Marshal("second-peer")
		peer := &fakePeer{results: []peerObjResult{
			{err: protocol.NewError(protocol.ErrCodeHostMismatch, "stale")},
			{resp: protocol.InvokeActorResponse{Data: out}},
		}}

		env, err := m.Invoke(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "x", false, false)
		require.NoError(t, err)
		assert.Equal(t, "second-peer", decodeEnvelope(t, env))
		assert.Equal(t, 1, resolver.invalidated)
		assert.Equal(t, 2, peer.calls)
		assert.Equal(t, "addr3", peer.lastAddr)
	})
}

func TestManagerInvokeLocalPeek(t *testing.T) {
	t.Run("dispatches to Peek instead of Invoke", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}

		env, err := m.Invoke(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "x", false, true)
		require.NoError(t, err)
		assert.Equal(t, "peek:ping:x", decodeEnvelope(t, env))
	})

	t.Run("an actor without ActorPeek rejects a Peek", func(t *testing.T) {
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor { return &invokeOnlyActor{} })
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}

		_, err := m.Invoke(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "x", false, true)
		require.ErrorIs(t, err, ErrActorMethodUnsupported)
	})
}

func TestManagerInvokePeerPeek(t *testing.T) {
	m := newMessagingManager(t, echoFactory)
	resolver := &fakeResolver{
		localHostID: "h1",
		placements:  []*Placement{{HostID: "h2", Address: "addr2"}},
	}
	out, _ := msgpack.Marshal("peek-result")
	peer := &fakePeer{results: []peerObjResult{{resp: protocol.InvokeActorResponse{Data: out}}}}

	env, err := m.Invoke(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "x", false, true)
	require.NoError(t, err)
	assert.Equal(t, "peek-result", decodeEnvelope(t, env))

	// The outgoing peer request must carry ReadOnly so the owning host runs it under the shared lock
	assert.True(t, peer.lastReq.ReadOnly)
}

func TestManagerInvokeHonorsRetryAfter(t *testing.T) {
	m := newMessagingManager(t, echoFactory)

	// The manager uses a fake clock, so the retry-after wait is deterministic
	clk, ok := m.clock.(*clocktesting.FakeClock)
	require.True(t, ok)

	// The first attempt hits a draining host that returns a retry-after, while the re-resolve routes to a live host
	resolver := &fakeResolver{
		localHostID: "h1",
		placements:  []*Placement{{HostID: "h2", Address: "addr2"}, {HostID: "h3", Address: "addr3"}},
	}
	out, _ := msgpack.Marshal("second-peer")
	peer := &fakePeer{
		results: []peerObjResult{
			{err: protocol.NewError(protocol.ErrCodeHostDraining, "draining").WithRetryAfter(200 * time.Millisecond)},
			{resp: protocol.InvokeActorResponse{Data: out}},
		},
	}

	type result struct {
		env actor.Envelope
		err error
	}
	done := make(chan result, 1)
	go func() {
		env, err := m.Invoke(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "x", false, false)
		done <- result{env: env, err: err}
	}()

	// The retryable first attempt parks the call on the retry-after timer rather than re-resolving immediately
	require.Eventually(t, clk.HasWaiters, 2*time.Second, time.Millisecond)

	// Advancing past the hint releases the wait and the single retry runs against the live host
	clk.Step(200 * time.Millisecond)

	select {
	case res := <-done:
		require.NoError(t, res.err)
		assert.Equal(t, "second-peer", decodeEnvelope(t, res.env))
		assert.Equal(t, 1, resolver.invalidated)
		assert.Equal(t, 2, peer.calls)
		assert.Equal(t, "addr3", peer.lastAddr)
	case <-time.After(5 * time.Second):
		t.Fatal("Invoke did not complete after the retry-after elapsed")
	}
}

// parkingActor parks every call on its first activation until the actor begins halting, then reports the halt the way the built-in signal actor does
// Later activations answer immediately, so a test can tell that a retry reached a fresh instance
type parkingActor struct {
	first  bool
	parked chan struct{}
}

func (a *parkingActor) Invoke(ctx context.Context, method string, _ actor.Envelope) (any, error) {
	if !a.first {
		return "fresh:" + method, nil
	}

	close(a.parked)
	select {
	case <-actor.HaltingFromContext(ctx):
		return nil, actor.ErrActorHalted
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// blockRemoveActor makes the manager's placement removal block until release is closed, closing started when a deactivation reaches it
// This holds a halted activation in the window between halting and leaving the active actors map, which is where the invocation race lives
func blockRemoveActor(m *Manager) (started chan struct{}, release chan struct{}) {
	started = make(chan struct{})
	release = make(chan struct{})
	m.removeActor = func(_ context.Context, _ ref.ActorRef) error {
		close(started)
		<-release
		return nil
	}
	return started, release
}

type invokeResult struct {
	env actor.Envelope
	err error
}

// TestManagerInvokeHaltingActor guards invocations that race an actor's deactivation, such as a request arriving right as an idle actor times out
// The halted activation stays registered until its placement is cleared, so a caller that retried straight away would land on it again and fail
func TestManagerInvokeHaltingActor(t *testing.T) {
	// Halts the actor in the background and returns once the halted activation is parked in the placement-removal window
	startHalt := func(t *testing.T, m *Manager, aRef ref.ActorRef, drain bool, removeStarted chan struct{}) (*ActiveActor, chan error) {
		t.Helper()

		halted, ok := m.Actors.Get(aRef.String())
		require.True(t, ok)

		haltErr := make(chan error, 1)
		go func() {
			haltErr <- m.HaltActiveActor(halted, drain)
		}()

		select {
		case <-removeStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("Deactivation did not reach placement removal")
		}

		return halted, haltErr
	}

	// Asserts that the invocation is still parked, then returns its result once teardown has been released
	awaitAfterTeardown := func(t *testing.T, done chan invokeResult, releaseRemove chan struct{}, haltErr chan error) invokeResult {
		t.Helper()

		select {
		case res := <-done:
			t.Fatalf("Invoke returned before the halted activation was torn down: %v", res.err)
		case <-time.After(100 * time.Millisecond):
		}

		close(releaseRemove)
		require.NoError(t, <-haltErr)

		select {
		case res := <-done:
			return res
		case <-time.After(3 * time.Second):
			t.Fatal("Invoke did not complete after the halted activation was torn down")
			return invokeResult{}
		}
	}

	t.Run("an invocation that finds the actor halting waits for its teardown and activates a fresh instance", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		removeStarted, releaseRemove := blockRemoveActor(m)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}, {HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}
		aRef := ref.NewActorRef("testactor", "a1")

		// Activate the actor, then deactivate it as the idle processor would
		_, err := m.Invoke(t.Context(), resolver, peer, aRef, "ping", "x", false, false)
		require.NoError(t, err)
		halted, haltErr := startHalt(t, m, aRef, false, removeStarted)

		// An invocation arriving in the deactivation window must wait for the teardown rather than fail on the halted activation
		done := make(chan invokeResult, 1)
		go func() {
			env, err := m.Invoke(t.Context(), resolver, peer, aRef, "ping", "y", false, false)
			done <- invokeResult{env: env, err: err}
		}()

		res := awaitAfterTeardown(t, done, releaseRemove, haltErr)
		require.NoError(t, res.err)
		assert.Equal(t, "echo:ping:y", decodeEnvelope(t, res.env))

		// The call claimed and activated a fresh instance, without having to spend its retry
		current, ok := m.Actors.Get(aRef.String())
		require.True(t, ok)
		assert.NotSame(t, halted, current)
		assert.Equal(t, 2, resolver.confirmCalls)
		assert.Equal(t, 0, resolver.invalidated)
	})

	t.Run("an invocation halted mid-flight retries against a fresh instance once the teardown finishes", func(t *testing.T) {
		var activations atomic.Int32
		parked := make(chan struct{})
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor {
			return &parkingActor{first: activations.Add(1) == 1, parked: parked}
		})
		removeStarted, releaseRemove := blockRemoveActor(m)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}, {HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}
		aRef := ref.NewActorRef("testactor", "a1")

		// Start an invocation that parks inside the first activation
		done := make(chan invokeResult, 1)
		go func() {
			env, err := m.Invoke(t.Context(), resolver, peer, aRef, "park", nil, false, false)
			done <- invokeResult{env: env, err: err}
		}()
		select {
		case <-parked:
		case <-time.After(3 * time.Second):
			t.Fatal("Invocation did not reach the actor")
		}

		// Halting the actor makes the parked call report the halt, and the call must not retry until the halted activation is gone
		_, haltErr := startHalt(t, m, aRef, true, removeStarted)

		res := awaitAfterTeardown(t, done, releaseRemove, haltErr)
		require.NoError(t, res.err)
		assert.Equal(t, "fresh:park", decodeEnvelope(t, res.env))

		// The stale placement was dropped and the single retry claimed a fresh activation
		assert.Equal(t, 1, resolver.invalidated)
		assert.Equal(t, 2, resolver.resolveCalls)
		assert.Equal(t, 2, resolver.confirmCalls)
		assert.EqualValues(t, 2, activations.Load())
	})

	t.Run("a peer invocation that finds the actor halting waits for its teardown and claims a fresh instance", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		removeStarted, releaseRemove := blockRemoveActor(m)
		resolver := &fakeResolver{localHostID: "h1"}
		aRef := ref.NewActorRef("testactor", "a1")

		// Activate the actor on behalf of a peer, then deactivate it
		_, perr := m.PeerInvokeObject(t.Context(), resolver, protocol.InvokeActorRequest{ActorType: "testactor", ActorID: "a1", Method: "ping"})
		require.Nil(t, perr)
		_, haltErr := startHalt(t, m, aRef, false, removeStarted)

		// The owning host must hold the peer's request until the halted activation is gone, rather than bouncing it back to a caller that would re-resolve to this host again
		done := make(chan invokeResult, 1)
		go func() {
			argData, _ := msgpack.Marshal("y")
			resp, perr := m.PeerInvokeObject(t.Context(), resolver, protocol.InvokeActorRequest{ActorType: "testactor", ActorID: "a1", Method: "ping", Data: argData})
			if perr != nil {
				done <- invokeResult{err: perr}
				return
			}
			var out any
			_ = msgpack.Unmarshal(resp.Data, &out)
			done <- invokeResult{env: NewObjectEnvelope(out)}
		}()

		res := awaitAfterTeardown(t, done, releaseRemove, haltErr)
		require.NoError(t, res.err)
		assert.Equal(t, "echo:ping:y", decodeEnvelope(t, res.env))
		assert.Equal(t, 2, resolver.confirmCalls)
	})

	t.Run("a caller that gives up while the actor is halting returns its context error", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		removeStarted, releaseRemove := blockRemoveActor(m)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}, {HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}
		aRef := ref.NewActorRef("testactor", "a1")

		_, err := m.Invoke(t.Context(), resolver, peer, aRef, "ping", "x", false, false)
		require.NoError(t, err)
		_, haltErr := startHalt(t, m, aRef, false, removeStarted)

		// Cancel the caller while it waits on the teardown
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan invokeResult, 1)
		go func() {
			env, err := m.Invoke(ctx, resolver, peer, aRef, "ping", "y", false, false)
			done <- invokeResult{env: env, err: err}
		}()
		select {
		case res := <-done:
			t.Fatalf("Invoke returned before the halted activation was torn down: %v", res.err)
		case <-time.After(100 * time.Millisecond):
		}
		cancel()

		select {
		case res := <-done:
			require.ErrorIs(t, res.err, context.Canceled)
		case <-time.After(3 * time.Second):
			t.Fatal("Invoke did not return after its context was canceled")
		}

		close(releaseRemove)
		require.NoError(t, <-haltErr)
	})

	t.Run("a stream halted before it writes waits for the teardown and drops the cached placement", func(t *testing.T) {
		parked := make(chan struct{})
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor {
			return &parkingStreamActor{parked: parked}
		})
		removeStarted, releaseRemove := blockRemoveActor(m)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}
		aRef := ref.NewActorRef("testactor", "a1")

		// Start a stream that parks inside the actor before writing anything
		done := make(chan invokeResult, 1)
		go func() {
			_, resp, err := m.InvokeStream(t.Context(), resolver, peer, aRef, "park", "", nil, false, false)
			if resp != nil {
				_ = resp.Close()
			}
			done <- invokeResult{err: err}
		}()
		select {
		case <-parked:
		case <-time.After(3 * time.Second):
			t.Fatal("Stream did not reach the actor")
		}

		// The body was consumed so the stream can't be retried, but its error must not surface until the halted activation is gone
		_, haltErr := startHalt(t, m, aRef, true, removeStarted)
		res := awaitAfterTeardown(t, done, releaseRemove, haltErr)
		require.ErrorIs(t, res.err, actor.ErrActorHalted)
		assert.Equal(t, 1, resolver.invalidated, "the next call must re-resolve rather than route back to the halted activation")
	})

	t.Run("a peer stream halted mid-flight waits for the teardown before reporting the halt", func(t *testing.T) {
		parked := make(chan struct{})
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor {
			return &parkingStreamActor{parked: parked}
		})
		removeStarted, releaseRemove := blockRemoveActor(m)
		resolver := &fakeResolver{localHostID: "h1"}
		aRef := ref.NewActorRef("testactor", "a1")

		// Start a peer stream that claims the actor and parks inside it before writing anything
		done := make(chan invokeResult, 1)
		go func() {
			perr := m.PeerInvokeStream(t.Context(), resolver, protocol.InvokeActorRequest{ActorType: "testactor", ActorID: "a1", Method: "park"}, nil, discardStreamWriter{})
			if perr != nil {
				done <- invokeResult{err: perr}
				return
			}
			done <- invokeResult{}
		}()
		select {
		case <-parked:
		case <-time.After(3 * time.Second):
			t.Fatal("Peer stream did not reach the actor")
		}

		// The owning host holds the halted error until the halted activation is gone, so the calling host's re-resolve doesn't route back here
		_, haltErr := startHalt(t, m, aRef, true, removeStarted)
		res := awaitAfterTeardown(t, done, releaseRemove, haltErr)
		perr, ok := errors.AsType[*protocol.Error](res.err)
		require.True(t, ok, "expected a protocol error, got %v", res.err)
		assert.Equal(t, protocol.ErrCodeActorHalted, perr.Code)
	})

	t.Run("a synchronous halt waits for a deactivation that is already running", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		removeStarted, releaseRemove := blockRemoveActor(m)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}
		aRef := ref.NewActorRef("testactor", "a1")

		_, err := m.Invoke(t.Context(), resolver, &fakePeer{}, aRef, "ping", "x", false, false)
		require.NoError(t, err)

		// Another deactivation, such as the idle processor's, owns the actor and is parked before it finished
		_, haltErr := startHalt(t, m, aRef, false, removeStarted)

		// Halt must not report success while that deactivation is still tearing the actor down
		done := make(chan invokeResult, 1)
		go func() {
			done <- invokeResult{err: m.Halt(aRef.ActorType, aRef.ActorID)}
		}()

		res := awaitAfterTeardown(t, done, releaseRemove, haltErr)
		require.NoError(t, res.err)
		_, stillActive := m.Actors.Get(aRef.String())
		assert.False(t, stillActive)
	})
}

// parkingStreamActor streams a short body, except for the "park" method, which parks before writing until the actor begins halting and then reports the halt
type parkingStreamActor struct {
	parked chan struct{}
}

func (a *parkingStreamActor) InvokeStream(ctx context.Context, method string, _ string, _ io.Reader, w actor.StreamResponseWriter) error {
	if method != "park" {
		_, err := w.Write([]byte("ok"))
		return err
	}

	close(a.parked)
	select {
	case <-actor.HaltingFromContext(ctx):
		return actor.ErrActorHalted
	case <-ctx.Done():
		return ctx.Err()
	}
}

// discardStreamWriter is a StreamResponseWriter that drops everything written to it
type discardStreamWriter struct{}

func (discardStreamWriter) SetContentType(string) {}

func (discardStreamWriter) Write(p []byte) (int, error) {
	return len(p), nil
}

type funcActor struct {
	fn func(ctx context.Context, method string, data actor.Envelope) (any, error)
}

func (a *funcActor) Invoke(ctx context.Context, method string, data actor.Envelope) (any, error) {
	return a.fn(ctx, method, data)
}

func TestManagerPeerInvokeObject(t *testing.T) {
	t.Run("claims and invokes for a peer caller", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		resolver := &fakeResolver{localHostID: "h1"}

		argData, _ := msgpack.Marshal("hi")
		resp, perr := m.PeerInvokeObject(t.Context(), resolver, protocol.InvokeActorRequest{
			ActorType: "testactor",
			ActorID:   "a1",
			Method:    "ping",
			Data:      argData,
		})
		require.Nil(t, perr)
		assert.Equal(t, 1, resolver.confirmCalls)

		var got string
		require.NoError(t, msgpack.Unmarshal(resp.Data, &got))
		assert.Equal(t, "echo:ping:hi", got)
	})

	t.Run("an actor owned elsewhere is rejected with actor_not_hosted", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		resolver := &fakeResolver{localHostID: "h1", confirmErr: actor.ErrActorNotHosted}

		_, perr := m.PeerInvokeObject(t.Context(), resolver, protocol.InvokeActorRequest{
			ActorType: "testactor",
			ActorID:   "a1",
			Method:    "ping",
		})
		require.NotNil(t, perr)
		assert.Equal(t, protocol.ErrCodeActorNotHosted, perr.Code)
	})

	t.Run("an active-only invocation never claims and rejects an inactive actor", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		resolver := &fakeResolver{localHostID: "h1"}

		_, perr := m.PeerInvokeObject(t.Context(), resolver, protocol.InvokeActorRequest{
			ActorType:  "testactor",
			ActorID:    "a1",
			Method:     "ping",
			ActiveOnly: true,
		})
		require.NotNil(t, perr)
		assert.Equal(t, protocol.ErrCodeActorNotActive, perr.Code)
		assert.Equal(t, 0, resolver.confirmCalls)
	})

	t.Run("coalesced retry succeeds when the first caller abandons", func(t *testing.T) {
		var calls atomic.Int32
		started := make(chan struct{})
		release := make(chan struct{})
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor {
			return &funcActor{fn: func(ctx context.Context, _ string, _ actor.Envelope) (any, error) {
				calls.Add(1)
				close(started)
				select {
				case <-release:
					return "done", nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}}
		})
		resolver := &fakeResolver{localHostID: "h1"}

		req := protocol.InvokeActorRequest{
			ActorType: "testactor",
			ActorID:   "a1",
			Method:    "work",
			RequestID: "req-shared-1",
		}

		// Start the first caller, then coalesce a retry with the same RequestID while the actor is still running
		ctx1, cancel1 := context.WithCancel(t.Context())
		firstErr := make(chan *protocol.Error, 1)
		go func() {
			_, perr := m.PeerInvokeObject(ctx1, resolver, req)
			firstErr <- perr
		}()

		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("actor invocation did not start")
		}

		type secondResult struct {
			resp protocol.InvokeActorResponse
			perr *protocol.Error
		}
		secondRes := make(chan secondResult, 1)
		go func() {
			resp, perr := m.PeerInvokeObject(t.Context(), resolver, req)
			secondRes <- secondResult{resp: resp, perr: perr}
		}()

		require.Eventually(t, func() bool {
			m.inflightMu.Lock()
			defer m.inflightMu.Unlock()
			c := m.inflightCalls[makeInflightKey(t.Context(), req)]
			return c != nil && c.refs == 2
		}, 5*time.Second, 10*time.Millisecond, "retry should attach to the in-flight execution")

		// Abandoning the first stream must return promptly to that caller without canceling the shared execution
		cancel1()
		select {
		case perr := <-firstErr:
			require.NotNil(t, perr)
			assert.Equal(t, protocol.ErrCodeCanceled, perr.Code)
		case <-time.After(5 * time.Second):
			t.Fatal("first caller did not return on context cancellation")
		}

		close(release)
		select {
		case res := <-secondRes:
			require.Nil(t, res.perr)
			var got string
			err := msgpack.Unmarshal(res.resp.Data, &got)
			require.NoError(t, err)
			assert.Equal(t, "done", got)
		case <-time.After(5 * time.Second):
			t.Fatal("coalesced retry did not complete")
		}
		assert.Equal(t, int32(1), calls.Load(), "coalesced callers must execute the actor only once")
	})

	t.Run("coalesced execution cancels only once the last caller abandons", func(t *testing.T) {
		started := make(chan struct{})
		actorCanceled := make(chan struct{})
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor {
			return &funcActor{fn: func(ctx context.Context, _ string, _ actor.Envelope) (any, error) {
				close(started)
				<-ctx.Done()
				close(actorCanceled)
				return nil, ctx.Err()
			}}
		})
		resolver := &fakeResolver{localHostID: "h1"}

		req := protocol.InvokeActorRequest{
			ActorType: "testactor",
			ActorID:   "a1",
			Method:    "work",
			RequestID: "req-shared-2",
		}

		ctx1, cancel1 := context.WithCancel(t.Context())
		firstErr := make(chan *protocol.Error, 1)
		go func() {
			_, perr := m.PeerInvokeObject(ctx1, resolver, req)
			firstErr <- perr
		}()

		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("actor invocation did not start")
		}

		ctx2, cancel2 := context.WithCancel(t.Context())
		secondErr := make(chan *protocol.Error, 1)
		go func() {
			_, perr := m.PeerInvokeObject(ctx2, resolver, req)
			secondErr <- perr
		}()

		require.Eventually(t, func() bool {
			m.inflightMu.Lock()
			defer m.inflightMu.Unlock()
			c := m.inflightCalls[makeInflightKey(t.Context(), req)]
			return c != nil && c.refs == 2
		}, 5*time.Second, 10*time.Millisecond, "second caller should attach to the in-flight execution")

		// Canceling the follower unblocks it immediately while leaving the actor running for the remaining caller
		cancel2()
		select {
		case perr := <-secondErr:
			require.NotNil(t, perr)
			assert.Equal(t, protocol.ErrCodeCanceled, perr.Code)
		case <-time.After(5 * time.Second):
			t.Fatal("second caller did not return on context cancellation")
		}
		select {
		case <-actorCanceled:
			t.Fatal("actor execution must not cancel while another caller is still waiting")
		default:
		}

		// Canceling the last remaining caller cancels the actor execution too
		cancel1()
		select {
		case <-actorCanceled:
		case <-time.After(5 * time.Second):
			t.Fatal("actor execution was not canceled after the last caller abandoned")
		}
		select {
		case perr := <-firstErr:
			require.NotNil(t, perr)
			assert.Equal(t, protocol.ErrCodeCanceled, perr.Code)
		case <-time.After(5 * time.Second):
			t.Fatal("last caller did not return after canceling")
		}
	})
}

func TestManagerPeerInvokeObjectReadOnly(t *testing.T) {
	t.Run("dispatches to Peek when ReadOnly is set", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		resolver := &fakeResolver{localHostID: "h1"}

		argData, _ := msgpack.Marshal("hi")
		resp, perr := m.PeerInvokeObject(t.Context(), resolver, protocol.InvokeActorRequest{
			ActorType: "testactor",
			ActorID:   "a1",
			Method:    "ping",
			Data:      argData,
			ReadOnly:  true,
		})
		require.Nil(t, perr)

		var got string
		err := msgpack.Unmarshal(resp.Data, &got)
		require.NoError(t, err)
		assert.Equal(t, "peek:ping:hi", got)
	})

	t.Run("an actor without ActorPeek is rejected", func(t *testing.T) {
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor { return &invokeOnlyActor{} })
		resolver := &fakeResolver{localHostID: "h1"}

		_, perr := m.PeerInvokeObject(t.Context(), resolver, protocol.InvokeActorRequest{
			ActorType: "testactor",
			ActorID:   "a1",
			Method:    "ping",
			ReadOnly:  true,
		})
		require.NotNil(t, perr)
	})
}

func TestManagerPeerInvokeStreamReadOnly(t *testing.T) {
	t.Run("dispatches to PeekStream when ReadOnly is set", func(t *testing.T) {
		m := newMessagingManager(t, streamFactory)
		resolver := &fakeResolver{localHostID: "h1"}
		w := &bytesStreamWriter{}

		perr := m.PeerInvokeStream(t.Context(), resolver, protocol.InvokeActorRequest{
			ActorType:   "testactor",
			ActorID:     "a1",
			Method:      "ping",
			ContentType: "text/plain",
			ReadOnly:    true,
		}, strings.NewReader("hi"), w)
		require.Nil(t, perr)
		assert.Equal(t, "text/plain", w.contentType)
		assert.Equal(t, "peekstream:ping:hi", w.buf.String())
	})

	t.Run("active-only and read-only together require an already-active actor", func(t *testing.T) {
		m := newMessagingManager(t, streamFactory)
		resolver := &fakeResolver{localHostID: "h1"}
		w := &bytesStreamWriter{}

		perr := m.PeerInvokeStream(t.Context(), resolver, protocol.InvokeActorRequest{
			ActorType:  "testactor",
			ActorID:    "a1",
			Method:     "ping",
			ActiveOnly: true,
			ReadOnly:   true,
		}, strings.NewReader("hi"), w)
		require.NotNil(t, perr)
		assert.Equal(t, protocol.ErrCodeActorNotActive, perr.Code)
	})
}

func TestManagerInvokeStreamStaleLocal(t *testing.T) {
	t.Run("a stale local placement is invalidated when the actor is owned elsewhere", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		// A stale cache routes us here, but the claim reveals the actor is owned by another host
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
			confirmErr:  actor.ErrActorNotHosted,
		}
		peer := &fakePeer{}

		_, _, err := m.InvokeStream(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "", nil, false, false)
		require.ErrorIs(t, err, actor.ErrActorNotHosted)

		// The one-shot body cannot be replayed, so the call is not retried, but the stale entry is dropped so the next call re-resolves
		assert.Equal(t, 1, resolver.invalidated)
		assert.Equal(t, 1, resolver.resolveCalls)
	})

	t.Run("an inactive local placement is invalidated for an active-only invocation", func(t *testing.T) {
		m := newMessagingManager(t, echoFactory)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}

		// An active-only stream invocation never claims the actor and finds it inactive here
		_, _, err := m.InvokeStream(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "", nil, true, false)
		require.ErrorIs(t, err, actor.ErrActorNotActive)

		assert.Equal(t, 1, resolver.invalidated)
		assert.Equal(t, 0, resolver.confirmCalls)
	})

	t.Run("a healthy local stream is not invalidated", func(t *testing.T) {
		m := newMessagingManager(t, streamFactory)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}

		ct, resp, err := m.InvokeStream(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "text/plain", strings.NewReader("hi"), false, false)
		require.NoError(t, err)
		assert.Equal(t, "text/plain", ct)
		got, err := io.ReadAll(resp)
		require.NoError(t, err)
		require.NoError(t, resp.Close())
		assert.Equal(t, "stream:ping:hi", string(got))

		// A successful invocation leaves the cached placement in place
		assert.Equal(t, 0, resolver.invalidated)
		assert.Equal(t, 1, resolver.confirmCalls)
	})
}

func TestManagerInvokeStreamPeek(t *testing.T) {
	t.Run("dispatches to PeekStream instead of InvokeStream", func(t *testing.T) {
		m := newMessagingManager(t, streamFactory)
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}

		ct, resp, err := m.InvokeStream(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "text/plain", strings.NewReader("hi"), false, true)
		require.NoError(t, err)
		assert.Equal(t, "text/plain", ct)

		got, err := io.ReadAll(resp)
		require.NoError(t, err)

		err = resp.Close()
		require.NoError(t, err)

		assert.Equal(t, "peekstream:ping:hi", string(got))
	})

	t.Run("an actor without ActorPeekStream rejects a PeekStream", func(t *testing.T) {
		m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor { return &invokeOnlyActor{} })
		resolver := &fakeResolver{
			localHostID: "h1",
			placements:  []*Placement{{HostID: "h1", Address: "addr1"}},
		}
		peer := &fakePeer{}

		_, _, err := m.InvokeStream(t.Context(), resolver, peer, ref.NewActorRef("testactor", "a1"), "ping", "text/plain", strings.NewReader("hi"), false, true)
		require.ErrorIs(t, err, ErrActorMethodUnsupported)
	})
}

// TestGetOrCreateActorConcurrentColdStart guards the single-activation invariant: when many callers invoke the same cold actor at once, they must all receive the one instance that is stored in the map
// Handing different callers different instances would give each its own turn-based lock and state cache, allowing concurrent execution and lost updates
func TestGetOrCreateActorConcurrentColdStart(t *testing.T) {
	m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor { return struct{}{} })

	// Each round cold-starts a fresh actor from several goroutines at once, so the creation race is exercised repeatedly
	const rounds = 500
	const callers = 16
	for i := range rounds {
		r := ref.NewActorRef("testactor", strconv.Itoa(i))

		got := make([]*ActiveActor, callers)
		errs := make([]error, callers)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for c := range callers {
			wg.Go(func() {
				// Release all callers together to maximize the overlap on the cold start
				<-start
				got[c], errs[c] = m.getOrCreateActor(t.Context(), r)
			})
		}
		close(start)
		wg.Wait()

		// All goroutines must have succeeded
		for _, err := range errs {
			require.NoError(t, err)
		}

		// Every caller must have received the exact same instance, which must also be the one stored in the map
		stored, ok := m.Actors.Get(r.String())
		require.True(t, ok)

		for _, a := range got {
			require.Same(t, stored, a, "all concurrent cold-start callers must receive the single stored instance")
		}
	}
}

type peekFuncActor struct {
	invokeFn func(context.Context, string, actor.Envelope) (any, error)
	peekFn   func(context.Context, string, actor.Envelope) (any, error)
}

func (p *peekFuncActor) Invoke(ctx context.Context, method string, data actor.Envelope) (any, error) {
	return p.invokeFn(ctx, method, data)
}

func (p *peekFuncActor) Peek(ctx context.Context, method string, data actor.Envelope) (any, error) {
	return p.peekFn(ctx, method, data)
}

func TestPeerInvokeScopesDedupAndValidatesComponents(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var invokeCount atomic.Int32
	var peekCount atomic.Int32

	m := newMessagingManager(t, func(_ string, _ *actor.Service) actor.Actor {
		return &peekFuncActor{
			invokeFn: func(_ context.Context, _ string, _ actor.Envelope) (any, error) {
				if invokeCount.Add(1) == 1 {
					close(started)
				}
				<-release
				return "mutated", nil
			},
			peekFn: func(_ context.Context, _ string, _ actor.Envelope) (any, error) {
				peekCount.Add(1)
				return "peeked", nil
			},
		}
	})
	resolver := &fakeResolver{localHostID: "h1"}

	// Reject malformed actor components on both PeerInvokeObject and PeerInvokeStream
	_, badPerr := m.PeerInvokeObject(t.Context(), resolver, protocol.InvokeActorRequest{
		ActorType: "bad/type",
		ActorID:   "a1",
		Method:    "work",
	})
	require.NotNil(t, badPerr)
	assert.Equal(t, protocol.ErrCodeBadRequest, badPerr.Code)

	streamPerr := m.PeerInvokeStream(t.Context(), resolver, protocol.InvokeActorRequest{
		ActorType: "testactor",
		ActorID:   "bad/id",
		Method:    "work",
	}, nil, nil)
	require.NotNil(t, streamPerr)
	assert.Equal(t, protocol.ErrCodeBadRequest, streamPerr.Code)

	// Hold an Invoke turn from caller-A with RequestID "shared-id"
	invokeDone := make(chan *protocol.Error, 1)
	go func() {
		_, pErr := m.PeerInvokeObject(types.WithCallerHostID(t.Context(), "caller-A"), resolver, protocol.InvokeActorRequest{
			ActorType: "testactor",
			ActorID:   "a1",
			Method:    "work",
			RequestID: "shared-id",
		})
		invokeDone <- pErr
	}()
	<-started

	// A call with the same RequestID from caller-B targeting a2 must NOT coalesce onto caller-A's a1 execution
	otherActorDone := make(chan *protocol.Error, 1)
	go func() {
		_, pErr := m.PeerInvokeObject(types.WithCallerHostID(t.Context(), "caller-B"), resolver, protocol.InvokeActorRequest{
			ActorType: "testactor",
			ActorID:   "a2",
			Method:    "work",
			RequestID: "shared-id",
			ReadOnly:  true,
		})
		otherActorDone <- pErr
	}()

	select {
	case pErr := <-otherActorDone:
		require.Nil(t, pErr)
		assert.Equal(t, int32(1), peekCount.Load())
	case <-time.After(2 * time.Second):
		t.Fatal("distinct actor/caller/readOnly call wrongly coalesced onto unrelated RequestID")
	}

	close(release)
	pErr := <-invokeDone
	require.Nil(t, pErr)
	assert.Equal(t, int32(1), invokeCount.Load())
}
