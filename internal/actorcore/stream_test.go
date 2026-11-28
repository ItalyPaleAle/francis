package actorcore

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/actor"
	"github.com/italypaleale/francis/internal/ref"
)

type blockingStreamActor struct {
	entered chan struct{}
	done    chan error
}

func (a *blockingStreamActor) InvokeStream(_ context.Context, _ string, _ string, _ io.Reader, w actor.StreamResponseWriter) error {
	w.SetContentType("application/octet-stream")
	_, err := w.Write([]byte("head"))
	if err != nil {
		a.done <- err
		return err
	}
	close(a.entered)

	// Write a large chunk that blocks in io.Pipe until the reader consumes it or the pipe is closed on context cancellation or halt
	_, err = w.Write(bytes.Repeat([]byte("x"), 64<<10))
	a.done <- err
	return err
}

func TestLockAndStreamUnblocksPipeOnCancelAndAbandon(t *testing.T) {
	t.Run("caller context cancellation closes pipe and releases turn lock", func(t *testing.T) {
		inst := &blockingStreamActor{
			entered: make(chan struct{}),
			done:    make(chan error, 1),
		}
		m := NewManager(Options{
			RemoveActor:            func(context.Context, ref.ActorRef) error { return nil },
			ProviderRequestTimeout: time.Second,
			ShutdownGracePeriod:    50 * time.Millisecond,
		})
		err := m.RegisterActor("S", func(string, *actor.Service) actor.Actor { return inst }, RegisterActorOptions{
			IdleTimeout:         time.Minute,
			DeactivationTimeout: time.Second,
		})
		require.NoError(t, err)
		m.Start()
		defer m.Close()

		callCtx, cancelCall := context.WithCancel(t.Context())
		ct, body, err := m.LockAndStream(callCtx, ref.NewActorRef("S", "1"), false, false, func(ctx context.Context, act *ActiveActor, w actor.StreamResponseWriter) error {
			return inst.InvokeStream(ctx, "stream", "", nil, w)
		})
		require.NoError(t, err)
		assert.Equal(t, "application/octet-stream", ct)

		// Read the initial "head" chunk so the handler advances to the second blocked Write, then cancel the caller context without closing body
		buf := make([]byte, 4)
		_, rErr := io.ReadFull(body, buf)
		require.NoError(t, rErr)
		<-inst.entered

		cancelCall()

		select {
		case wErr := <-inst.done:
			require.ErrorIs(t, wErr, context.Canceled)
		case <-time.After(2 * time.Second):
			t.Fatal("stream writer remained blocked after caller context cancellation")
		}
		_ = body.Close()
	})

	t.Run("AbandonAll force-cancels blocked stream and releases turn lock", func(t *testing.T) {
		inst := &blockingStreamActor{
			entered: make(chan struct{}),
			done:    make(chan error, 1),
		}
		m := NewManager(Options{
			RemoveActor:            func(context.Context, ref.ActorRef) error { return nil },
			ProviderRequestTimeout: time.Second,
			ShutdownGracePeriod:    5 * time.Second,
		})
		err := m.RegisterActor("S", func(string, *actor.Service) actor.Actor { return inst }, RegisterActorOptions{
			IdleTimeout:         time.Minute,
			DeactivationTimeout: time.Second,
		})
		require.NoError(t, err)
		m.Start()
		defer m.Close()

		_, body, err := m.LockAndStream(t.Context(), ref.NewActorRef("S", "2"), false, false, func(ctx context.Context, act *ActiveActor, w actor.StreamResponseWriter) error {
			return inst.InvokeStream(ctx, "stream", "", nil, w)
		})
		require.NoError(t, err)

		buf := make([]byte, 4)
		_, rErr := io.ReadFull(body, buf)
		require.NoError(t, rErr)
		<-inst.entered

		abandonDone := make(chan error, 1)
		go func() {
			abandonDone <- m.AbandonAll()
		}()

		select {
		case aErr := <-abandonDone:
			require.NoError(t, aErr)
		case <-time.After(2 * time.Second):
			t.Fatal("AbandonAll hung on blocked stream writer")
		}
		wErr := <-inst.done
		require.ErrorIs(t, wErr, actor.ErrActorHalted)
		_ = body.Close()
	})
}
