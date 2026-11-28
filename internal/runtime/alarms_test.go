package runtime

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/italypaleale/go-kit/eventqueue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/standalone"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/protocol"
)

// connectTestHost registers a host with the provider and tracks it in the host manager, returning its connection
func connectTestHost(t *testing.T, rt *Runtime, prov *standalone.StandaloneMemory, address string, at protocol.ActorHostType) *hostConn {
	t.Helper()

	res, err := prov.RegisterHost(t.Context(), components.RegisterHostReq{
		Address:    address,
		ActorTypes: []components.ActorHostType{{ActorType: at.ActorType, IdleTimeout: time.Minute}},
		SessionID:  "s1",
	})
	require.NoError(t, err)

	c := &hostConn{
		hostID:    res.HostID,
		sessionID: "s1",
		address:   address,
	}
	c.setActorTypes([]protocol.ActorHostType{at})
	rt.hosts.Register(c)
	return c
}

// recordingSetAlarmProvider captures immediate-lease requests and results while preserving the provider's normal behavior
type recordingSetAlarmProvider struct {
	components.ActorProvider

	requests chan components.SetAlarmReq
	leases   chan *ref.AlarmLease
}

func (p *recordingSetAlarmProvider) SetAlarm(ctx context.Context, alarmRef ref.AlarmRef, req components.SetAlarmReq) (*ref.AlarmLease, error) {
	lease, err := p.ActorProvider.SetAlarm(ctx, alarmRef, req)
	p.requests <- req
	if lease != nil {
		p.leases <- lease
	}
	return lease, err
}

// recordingDispatchJobProvider captures immediate-lease requests and results while preserving the provider's normal behavior
type recordingDispatchJobProvider struct {
	components.ActorProvider

	requests chan components.SetAlarmReq
	leases   chan *ref.AlarmLease
}

func (p *recordingDispatchJobProvider) DispatchJob(ctx context.Context, alarmRef ref.AlarmRef, req components.SetAlarmReq) (string, bool, *ref.AlarmLease, error) {
	jobID, created, lease, err := p.ActorProvider.DispatchJob(ctx, alarmRef, req)
	p.requests <- req
	if lease != nil {
		p.leases <- lease
	}
	return jobID, created, lease, err
}

// leaseTestAlarm sets an alarm and leases it through the provider, returning the resulting lease
func leaseTestAlarm(t *testing.T, prov *standalone.StandaloneMemory, hostID string, aref ref.AlarmRef, props ref.AlarmProperties) *ref.AlarmLease {
	t.Helper()

	_, err := prov.SetAlarm(t.Context(), aref, components.SetAlarmReq{AlarmProperties: props})
	require.NoError(t, err)

	leases, err := prov.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{Hosts: []string{hostID}})
	require.NoError(t, err)
	require.Len(t, leases, 1)
	return leases[0]
}

func TestImmediateLeaseHosts(t *testing.T) {
	rt, prov := newTestRuntime(t)

	// A runtime without a scheduler cannot retain an immediate lease
	assert.Nil(t, rt.immediateLeaseHosts())

	// A ready scheduler with no connected hosts has nobody to execute the lease
	rt.ensureAlarmProcessor()
	defer func() {
		err := rt.alarmProcessor.Close()
		require.NoError(t, err)
	}()
	assert.Empty(t, rt.immediateLeaseHosts())

	// Connected hosts are offered while both the runtime and host are accepting work
	c := connectTestHost(t, rt, prov, "10.1.0.50:1", protocol.ActorHostType{ActorType: "T"})
	assert.Equal(t, []string{c.hostID}, rt.immediateLeaseHosts())

	// A draining host stays connected but is excluded from immediate work
	c.setDraining()
	assert.Empty(t, rt.immediateLeaseHosts())
	c.draining.Store(false)

	// Runtime shutdown suppresses all new immediate leases
	rt.activeAlarmsLock.Lock()
	rt.alarmsDraining = true
	rt.activeAlarmsLock.Unlock()
	assert.Nil(t, rt.immediateLeaseHosts())
}

func TestDispatchAlarmCompleted(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.1:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 3, InitialRetryDelayMs: 100})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second), Data: []byte("payload")})

	var gotReq protocol.ExecuteAlarmRequest
	rt.sendToHost = func(_ context.Context, conn *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		assert.Equal(t, c.hostID, conn.hostID)
		assert.Equal(t, protocol.KindExecuteAlarm, env.Kind)
		require.NoError(t, env.DecodePayload(&gotReq))
		return env.ReplyWith(protocol.KindExecuteAlarmResponse, protocol.ExecuteAlarmResponse{ExecutionTimeUnixMs: time.Now().UnixMilli()})
	}

	status, err := rt.dispatchAlarm(t.Context(), lease, &jobExecInfo{})
	require.NoError(t, err)
	assert.Equal(t, executeAlarmStatusCompleted, status)
	assert.Equal(t, "T", gotReq.ActorType)
	assert.Equal(t, "a1", gotReq.ActorID)
	assert.Equal(t, "wake", gotReq.Name)
	assert.Equal(t, []byte("payload"), gotReq.Data)
}

func TestDispatchAlarmRetryableThenFatal(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.2:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 1, InitialRetryDelayMs: 100})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})

	rt.sendToHost = func(_ context.Context, _ *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		return env.ErrorReply(protocol.NewError(protocol.ErrCodeInvokeFailed, "boom")), nil
	}

	// First failures are retryable while attempts are below the max
	status, _ := rt.dispatchAlarm(t.Context(), lease, &jobExecInfo{})
	assert.Equal(t, executeAlarmStatusRetryable, status)

	// Once attempts reach the max, the same error becomes fatal
	lease.IncreaseAttempts(time.Now())
	status, _ = rt.dispatchAlarm(t.Context(), lease, &jobExecInfo{})
	assert.Equal(t, executeAlarmStatusFatal, status)
}

func TestDispatchAlarmFatalUnsupportedType(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.3:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 100, InitialRetryDelayMs: 100})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})

	rt.sendToHost = func(_ context.Context, _ *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		return env.ErrorReply(protocol.NewError(protocol.ErrCodeActorTypeUnsupported, "no such type")), nil
	}

	// An unsupported actor type can never succeed, so it is fatal regardless of remaining attempts
	status, _ := rt.dispatchAlarm(t.Context(), lease, &jobExecInfo{})
	assert.Equal(t, executeAlarmStatusFatal, status)
}

func TestDispatchAlarmTransportErrorIsRetryable(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.4:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 3, InitialRetryDelayMs: 100})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})

	rt.sendToHost = func(_ context.Context, _ *hostConn, _ *protocol.Envelope) (*protocol.Envelope, error) {
		return nil, errors.New("stream broke")
	}

	status, err := rt.dispatchAlarm(t.Context(), lease, &jobExecInfo{})
	require.Error(t, err)
	assert.Equal(t, executeAlarmStatusRetryable, status)
}

func TestDispatchAlarmAbandonedWhenHostNotConnected(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.5:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 3, InitialRetryDelayMs: 100})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})

	// The host disconnects: it is removed from the host manager even though the provider still has the placement
	require.True(t, rt.hosts.Remove(c.hostID, c.sessionID))

	called := false
	rt.sendToHost = func(_ context.Context, _ *hostConn, _ *protocol.Envelope) (*protocol.Envelope, error) {
		called = true
		return nil, nil
	}

	status, err := rt.dispatchAlarm(t.Context(), lease, &jobExecInfo{})
	require.NoError(t, err)
	assert.Equal(t, executeAlarmStatusAbandoned, status)
	assert.False(t, called, "must not dispatch to a host that is no longer connected")
}

func TestDispatchAlarmAbandonedWhenActorNotActive(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.6:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 3, InitialRetryDelayMs: 100})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})

	// The actor is no longer active, so an active-only lookup finds nothing
	err := prov.RemoveActor(t.Context(), ref.NewActorRef("T", "a1"), components.RemoveActorOpts{})
	require.NoError(t, err)

	status, err := rt.dispatchAlarm(t.Context(), lease, &jobExecInfo{})
	require.NoError(t, err)
	assert.Equal(t, executeAlarmStatusAbandoned, status)
}

func TestDispatchAlarmAbandonedWhenHostDraining(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.9:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 3, InitialRetryDelayMs: 100})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})

	// The owning host is draining, so the alarm must not be delivered to it
	// It is abandoned and re-fetched once the actor re-activates elsewhere
	c.setDraining()

	called := false
	rt.sendToHost = func(_ context.Context, _ *hostConn, _ *protocol.Envelope) (*protocol.Envelope, error) {
		called = true
		return nil, nil
	}

	status, err := rt.dispatchAlarm(t.Context(), lease, &jobExecInfo{})
	require.NoError(t, err)
	assert.Equal(t, executeAlarmStatusAbandoned, status)
	assert.False(t, called, "an alarm must not be dispatched to a draining host")
}

func TestCompleteAlarmDeletesOneShot(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.7:1", protocol.ActorHostType{ActorType: "T"})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})
	lease.SetExecutionTime(time.Now())

	reEnqueue, err := rt.completeAlarm(t.Context(), lease, jobExecInfo{}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	assert.False(t, reEnqueue, "a one-shot alarm must not be re-enqueued")

	_, err = prov.GetAlarm(t.Context(), aref)
	require.ErrorIs(t, err, components.ErrNoAlarm, "a one-shot alarm should be deleted after completion")
}

// TestCompleteAlarmRetainsAJobWhoseTypeAsksForIt verifies a successful job leaves a record behind when its actor type set a retention, rather than vanishing the way a plain alarm does
func TestCompleteAlarmRetainsAJobWhoseTypeAsksForIt(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.17:1", protocol.ActorHostType{ActorType: "T"})

	aref := ref.NewAlarmRef("T", "a1", "run")
	jobID, _, lease, err := prov.DispatchJob(t.Context(), aref, components.SetAlarmReq{
		AlarmProperties: ref.AlarmProperties{DueTime: time.Now().Add(-time.Second), Data: []byte("payload")},
		Kind:            components.AlarmKindJob,
		JobMethod:       "Process",
	})
	require.NoError(t, err)
	if lease == nil {
		leases, fErr := prov.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{Hosts: []string{c.hostID}})
		require.NoError(t, fErr)
		require.Len(t, leases, 1)
		lease = leases[0]
	}
	lease.SetExecutionTime(time.Now())

	reEnqueue, err := rt.completeAlarm(t.Context(), lease, jobExecInfo{isJob: true, method: "Process", recordCompleted: true, completedRetention: time.Hour}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	assert.False(t, reEnqueue)

	// The live alarm row is gone, and the job now reads as completed rather than as missing
	info, err := prov.GetJob(t.Context(), jobID)
	require.NoError(t, err)
	assert.Equal(t, components.JobStatusCompleted, info.Status)
	assert.Equal(t, "Process", info.Method)
	assert.False(t, info.EndedAt.IsZero())
}

// TestCompleteAlarmDeletesAJobWithNoRetention verifies the default is unchanged: a successful job leaves nothing behind
func TestCompleteAlarmDeletesAJobWithNoRetention(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.18:1", protocol.ActorHostType{ActorType: "T"})

	aref := ref.NewAlarmRef("T", "a1", "run")
	jobID, _, lease, err := prov.DispatchJob(t.Context(), aref, components.SetAlarmReq{
		AlarmProperties: ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)},
		Kind:            components.AlarmKindJob,
		JobMethod:       "Process",
	})
	require.NoError(t, err)
	if lease == nil {
		leases, fErr := prov.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{Hosts: []string{c.hostID}})
		require.NoError(t, fErr)
		require.Len(t, leases, 1)
		lease = leases[0]
	}
	lease.SetExecutionTime(time.Now())

	_, err = rt.completeAlarm(t.Context(), lease, jobExecInfo{isJob: true, method: "Process"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)

	_, err = prov.GetJob(t.Context(), jobID)
	require.ErrorIs(t, err, components.ErrNoJob, "a completed job with no retention leaves no record")
}

func TestCompleteAlarmReschedulesRepeating(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.8:1", protocol.ActorHostType{ActorType: "T"})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	execTime := time.Now()
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: execTime.Add(-time.Second), Interval: "PT1H"})
	lease.SetExecutionTime(execTime)

	reEnqueue, err := rt.completeAlarm(t.Context(), lease, jobExecInfo{}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	// The next occurrence is an hour away, well beyond one poll interval, so the lease is dropped rather than kept for re-enqueue
	assert.False(t, reEnqueue, "a far-future occurrence must not keep the lease for re-enqueue")

	got, err := prov.GetAlarm(t.Context(), aref)
	require.NoError(t, err, "a repeating alarm should still exist after completion")
	// The next due time is one hour after the execution time
	assert.WithinDuration(t, execTime.Add(time.Hour), got.DueTime, time.Second)
}

func TestCompleteAlarmKeepsLeaseForNearOccurrence(t *testing.T) {
	// A generous poll interval ensures the one-second next occurrence falls within one poll interval, so the lease is kept for an in-memory re-enqueue
	rt, prov := newTestRuntime(t, WithAlarmsPollInterval(10*time.Second))
	c := connectTestHost(t, rt, prov, "10.1.0.9:1", protocol.ActorHostType{ActorType: "T"})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	execTime := time.Now()
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: execTime.Add(-time.Second), Interval: "PT1S"})
	// Spend an attempt before recording the execution time, so we can prove the next occurrence starts fresh rather than inheriting it
	lease.IncreaseAttempts(execTime)
	lease.SetExecutionTime(execTime)

	reEnqueue, err := rt.completeAlarm(t.Context(), lease, jobExecInfo{}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.True(t, reEnqueue, "a near-future occurrence must keep the lease for re-enqueue")

	// The in-memory lease must be advanced to the next occurrence with its retry state reset, otherwise the re-enqueue would carry a stale past due time and a depleted retry budget
	assert.WithinDuration(t, execTime.Add(time.Second), lease.DueTime(), time.Second)
	assert.Equal(t, 0, lease.Attempts(), "the next occurrence must start with a fresh attempts counter")
}

func TestDrainActiveAlarmsWaitsForInflight(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.10:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 3, InitialRetryDelayMs: 100})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})

	started := make(chan struct{})
	release := make(chan struct{})
	rt.sendToHost = func(_ context.Context, _ *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		close(started)
		<-release
		return env.ReplyWith(protocol.KindExecuteAlarmResponse, protocol.ExecuteAlarmResponse{})
	}

	// Start an in-flight execution (the alarm is already due, so it runs immediately)
	err := rt.enqueueAlarms(lease)
	require.NoError(t, err)
	<-started

	drained := make(chan struct{})
	go func() {
		rt.drainActiveAlarms()
		close(drained)
	}()

	// The drain must not complete while the alarm is still executing
	select {
	case <-drained:
		t.Fatal("drain returned before the in-flight alarm finished")
	case <-time.After(100 * time.Millisecond):
	}

	// Once the alarm finishes, the drain completes
	close(release)
	select {
	case <-drained:
	case <-time.After(2 * time.Second):
		t.Fatal("drain did not return after the in-flight alarm finished")
	}
}

func TestDrainActiveAlarmsTimesOut(t *testing.T) {
	rt, prov := newTestRuntime(t, WithShutdownGracePeriod(150*time.Millisecond))
	c := connectTestHost(t, rt, prov, "10.1.0.11:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 3, InitialRetryDelayMs: 100})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})

	started := make(chan struct{})
	release := make(chan struct{})
	// Release the alarm at the end so its goroutine does not linger past the test
	defer close(release)
	rt.sendToHost = func(_ context.Context, _ *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		close(started)
		<-release
		return env.ReplyWith(protocol.KindExecuteAlarmResponse, protocol.ExecuteAlarmResponse{})
	}

	err := rt.enqueueAlarms(lease)
	require.NoError(t, err)
	<-started

	// The alarm never finishes within the grace period, so the drain returns after the deadline
	start := time.Now()
	rt.drainActiveAlarms()
	elapsed := time.Since(start)
	assert.GreaterOrEqual(t, elapsed, 150*time.Millisecond)
	assert.Less(t, elapsed, 2*time.Second)
}

// TestRemoveActorWaitsForInFlightOccurrence verifies that removing an actor which halted itself from its own handler is held until the runtime has finalized the occurrence the actor just ran
// Removing the placement drops the leases of the actor's alarms, so a removal that overtook the finalization would leave the occurrence behind to be delivered a second time
func TestRemoveActorWaitsForInFlightOccurrence(t *testing.T) {
	rt, prov := newTestRuntime(t)
	clk := clocktesting.NewFakeClock(time.Now())
	rt.clock = clk
	c := connectTestHost(t, rt, prov, "10.1.0.40:1", protocol.ActorHostType{ActorType: "T"})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})

	removeReq, err := protocol.NewRequest(protocol.KindRemoveActor, protocol.RemoveActorRequest{ActorType: "T", ActorID: "a1"})
	require.NoError(t, err)
	removeReq.HostID = c.hostID
	removeReq.SessionID = c.sessionID

	// The host's removal reaches the runtime before the host's reply does, which is the order an actor that halts itself at the end of its handler produces
	// The reply is held back until the removal is parked on the runtime's clock, so the removal cannot win the race by luck
	removed := make(chan *protocol.Envelope, 1)
	rt.sendToHost = func(_ context.Context, _ *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		go func() {
			removed <- rt.dispatch(t.Context(), c, removeReq)
		}()
		assert.Eventually(t, clk.HasWaiters, 5*time.Second, 5*time.Millisecond, "the removal should wait for the in-flight occurrence")
		return env.ReplyWith(protocol.KindExecuteAlarmResponse, protocol.ExecuteAlarmResponse{})
	}

	// Run the occurrence, which is already due
	err = rt.enqueueAlarms(lease)
	require.NoError(t, err)

	var resp *protocol.Envelope
	select {
	case resp = <-removed:
	case <-time.After(5 * time.Second):
		t.Fatal("the removal did not complete after the occurrence was finalized")
	}
	assert.Equal(t, protocol.KindRemoveActorResponse, resp.Kind)

	// Wait for the execution to end too, so a removal that did not wait is reported here rather than after the test returns
	rt.alarmWg.Wait()

	// The occurrence was finalized while the runtime still held its lease, so nothing is left to be delivered again
	_, err = prov.GetAlarm(t.Context(), aref)
	require.ErrorIs(t, err, components.ErrNoAlarm)
}

// TestRemoveActorStopsWaitingForStuckOccurrence verifies that a removal does not wait forever on an occurrence that never finishes, since leaving the placement behind would be worse than a repeated delivery
func TestRemoveActorStopsWaitingForStuckOccurrence(t *testing.T) {
	rt, prov := newTestRuntime(t)
	clk := clocktesting.NewFakeClock(time.Now())
	rt.clock = clk
	c := connectTestHost(t, rt, prov, "10.1.0.41:1", protocol.ActorHostType{ActorType: "T"})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})

	// The host never replies until the end of the test
	started := make(chan struct{})
	release := make(chan struct{})
	rt.sendToHost = func(_ context.Context, _ *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		close(started)
		<-release
		return env.ReplyWith(protocol.KindExecuteAlarmResponse, protocol.ExecuteAlarmResponse{})
	}
	t.Cleanup(func() {
		close(release)
		rt.alarmWg.Wait()
	})

	err := rt.enqueueAlarms(lease)
	require.NoError(t, err)
	<-started

	removeReq, err := protocol.NewRequest(protocol.KindRemoveActor, protocol.RemoveActorRequest{ActorType: "T", ActorID: "a1"})
	require.NoError(t, err)
	removeReq.HostID = c.hostID
	removeReq.SessionID = c.sessionID
	removed := make(chan *protocol.Envelope, 1)
	go func() {
		removed <- rt.dispatch(t.Context(), c, removeReq)
	}()

	// Once the removal is parked behind the stuck occurrence, letting its timeout elapse releases it
	require.Eventually(t, clk.HasWaiters, 5*time.Second, 5*time.Millisecond, "the removal should wait for the in-flight occurrence")
	clk.Step(rt.providerRequestTimeout)

	var resp *protocol.Envelope
	select {
	case resp = <-removed:
	case <-time.After(5 * time.Second):
		t.Fatal("the removal did not proceed after its wait timed out")
	}
	assert.Equal(t, protocol.KindRemoveActorResponse, resp.Kind)

	// The placement is gone even though the occurrence is still running
	_, err = prov.LookupActor(t.Context(), ref.NewActorRef("T", "a1"), components.LookupActorOpts{ActiveOnly: true})
	require.ErrorIs(t, err, components.ErrNoActor)
}

func TestDrainActiveAlarmsStopsNewExecutions(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.12:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 3, InitialRetryDelayMs: 100})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)})

	called := false
	rt.sendToHost = func(_ context.Context, _ *hostConn, _ *protocol.Envelope) (*protocol.Envelope, error) {
		called = true
		return nil, nil
	}

	// Nothing is in flight, so the drain returns immediately and flips the runtime into draining mode
	rt.drainActiveAlarms()

	// After draining, enqueueing a due alarm must not start a new execution
	err := rt.enqueueAlarms(lease)
	require.NoError(t, err)
	time.Sleep(50 * time.Millisecond)
	assert.False(t, called, "no new alarm should be dispatched once the runtime is draining")
}

func TestRunAlarmFetcherKeepsProcessorAfterShutdown(t *testing.T) {
	rt, _ := newTestRuntime(t)

	// An already-canceled context makes runAlarmFetcher drain and tear the processor down right away
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := rt.runAlarmFetcher(ctx)
	require.ErrorIs(t, err, context.Canceled)

	// After shutdown the field must stay set to the closed processor rather than being nilled, so an in-flight execution that outlives the grace-period drain and reaches the re-enqueue path cannot nil-deref it
	require.NotNil(t, rt.alarmProcessor)

	// The closed processor rejects new work gracefully instead of panicking, so the late re-enqueue is safe
	require.ErrorIs(t, rt.alarmProcessor.Enqueue(), eventqueue.ErrProcessorStopped)
}

func TestRunAlarmFetcherInitialFetchWithLongPollInterval(t *testing.T) {
	// With a poll interval this long, waiting for the first tick would delay every already-due alarm by a full interval after startup
	rt, prov := newTestRuntime(t, WithAlarmsPollInterval(10*time.Minute))
	_ = connectTestHost(t, rt, prov, "10.1.0.30:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 3, InitialRetryDelayMs: 100})

	_, err := prov.SetAlarm(t.Context(), ref.NewAlarmRef("T", "a1", "wake"), components.SetAlarmReq{
		DueTime: time.Now().Add(-time.Second),
	})
	require.NoError(t, err)

	dispatched := make(chan protocol.ExecuteAlarmRequest, 1)
	rt.sendToHost = func(_ context.Context, _ *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		var req protocol.ExecuteAlarmRequest
		_ = env.DecodePayload(&req)
		dispatched <- req
		return env.ReplyWith(protocol.KindExecuteAlarmResponse, protocol.ExecuteAlarmResponse{})
	}

	stop := runTestAlarmFetcher(t, rt)
	defer stop()

	select {
	case req := <-dispatched:
		assert.Equal(t, "a1", req.ActorID)
	case <-time.After(5 * time.Second):
		t.Fatal("expected the due alarm to be dispatched by the initial fetch, without waiting for the first poll tick")
	}
}

func TestRunAlarmFetcherInitialFetchWaitsForConnectedHost(t *testing.T) {
	rt, prov := newTestRuntime(t, WithAlarmsPollInterval(10*time.Minute))

	dispatched := make(chan protocol.ExecuteAlarmRequest, 1)
	rt.sendToHost = func(_ context.Context, _ *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		var req protocol.ExecuteAlarmRequest
		_ = env.DecodePayload(&req)
		dispatched <- req
		return env.ReplyWith(protocol.KindExecuteAlarmResponse, protocol.ExecuteAlarmResponse{})
	}

	// The fetcher starts before any host has connected, which is the normal order when a whole cluster starts up
	stop := runTestAlarmFetcher(t, rt)
	defer stop()

	// Let the initial fetch come due while there is still nothing to fetch for
	time.Sleep(alarmsInitialFetchDelay + 500*time.Millisecond)

	_ = connectTestHost(t, rt, prov, "10.1.0.31:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 3, InitialRetryDelayMs: 100})
	_, err := prov.SetAlarm(t.Context(), ref.NewAlarmRef("T", "a1", "wake"), components.SetAlarmReq{
		DueTime: time.Now().Add(-time.Second),
	})
	require.NoError(t, err)

	select {
	case req := <-dispatched:
		assert.Equal(t, "a1", req.ActorID)
	case <-time.After(5 * time.Second):
		t.Fatal("expected the initial fetch to be retried once a host connected")
	}
}

// runTestAlarmFetcher starts runAlarmFetcher in the background, returning a function that stops it and waits for it to return
func runTestAlarmFetcher(t *testing.T, rt *Runtime) func() {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = rt.runAlarmFetcher(ctx)
	}()

	return func() {
		cancel()
		<-done
	}
}

func TestFetchAndEnqueueAlarmsScopedToConnectedHosts(t *testing.T) {
	rt, prov := newTestRuntime(t)

	// With no connected hosts there is nothing to fetch
	require.NoError(t, rt.fetchAndEnqueueAlarms(t.Context()))

	_ = connectTestHost(t, rt, prov, "10.1.0.9:1", protocol.ActorHostType{ActorType: "T", MaxAttempts: 3, InitialRetryDelayMs: 100})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	_, err := prov.SetAlarm(t.Context(), aref, components.SetAlarmReq{
		DueTime: time.Now().Add(-time.Second),
	})
	require.NoError(t, err)

	// The due alarm is dispatched to the connected host
	dispatched := make(chan protocol.ExecuteAlarmRequest, 1)
	rt.sendToHost = func(_ context.Context, _ *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		var req protocol.ExecuteAlarmRequest
		_ = env.DecodePayload(&req)
		dispatched <- req
		return env.ReplyWith(protocol.KindExecuteAlarmResponse, protocol.ExecuteAlarmResponse{})
	}

	require.NoError(t, rt.fetchAndEnqueueAlarms(t.Context()))

	select {
	case req := <-dispatched:
		assert.Equal(t, "a1", req.ActorID)
	case <-time.After(2 * time.Second):
		t.Fatal("expected the due alarm to be dispatched to the connected host")
	}
}

func TestHandleSetAlarmLeasesAndEnqueuesBeforePoll(t *testing.T) {
	rt, prov := newTestRuntime(t, WithAlarmsPollInterval(time.Hour))
	recordedRequests := make(chan components.SetAlarmReq, 1)
	recordedLeases := make(chan *ref.AlarmLease, 1)
	rt.provider = &recordingSetAlarmProvider{
		ActorProvider: prov,
		requests:      recordedRequests,
		leases:        recordedLeases,
	}
	c := connectTestHost(t, rt, prov, "10.1.0.40:1", protocol.ActorHostType{
		ActorType:             "T",
		IdleTimeoutMs:         0,
		ConcurrencyLimit:      0,
		DeactivationTimeoutMs: 0,
		MaxAttempts:           3,
		InitialRetryDelayMs:   100,
	})
	rt.ensureAlarmProcessor()
	defer func() {
		err := rt.alarmProcessor.Close()
		require.NoError(t, err)
	}()

	// Capture dispatches so the test can prove the alarm fired without starting the periodic fetcher
	dispatched := make(chan protocol.ExecuteAlarmRequest, 1)
	rt.sendToHost = func(_ context.Context, conn *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		assert.Equal(t, c.hostID, conn.hostID)
		var alarmReq protocol.ExecuteAlarmRequest
		err := env.DecodePayload(&alarmReq)
		require.NoError(t, err)
		dispatched <- alarmReq
		return env.ReplyWith(protocol.KindExecuteAlarmResponse, protocol.ExecuteAlarmResponse{ExecutionTimeUnixMs: 0})
	}

	// Create an alarm inside the fetch-ahead interval through the client-facing runtime handler
	dueTime := time.Now().Add(500 * time.Millisecond)
	resp := dispatchReq(t, rt, c, protocol.KindSetAlarm, protocol.SetAlarmRequest{
		ActorType:     "T",
		ActorID:       "a1",
		Name:          "wake",
		DueTimeUnixMs: dueTime.UnixMilli(),
	})
	require.Equal(t, protocol.KindSetAlarmResponse, resp.Kind)
	setReq := <-recordedRequests
	assert.Equal(t, []string{c.hostID}, setReq.LeaseImmediate)

	// The handler must return only after the exact provider row accepts the returned lease token
	lease := <-recordedLeases
	_, err := prov.GetLeasedAlarm(t.Context(), lease)
	require.NoError(t, err)

	// The in-memory queue fires at the due time even though the hour-long poller was never started
	select {
	case alarmReq := <-dispatched:
		assert.Equal(t, "T", alarmReq.ActorType)
		assert.Equal(t, "a1", alarmReq.ActorID)
		assert.Equal(t, "wake", alarmReq.Name)
	case <-time.After(3 * time.Second):
		t.Fatal("expected the pre-leased alarm to execute without a polling cycle")
	}
	rt.alarmWg.Wait()
}

func TestHandleSetAlarmLetsProviderChooseFastPathOutsideFetchAheadHorizon(t *testing.T) {
	rt, prov := newTestRuntime(t)
	recordedRequests := make(chan components.SetAlarmReq, 1)
	rt.provider = &recordingSetAlarmProvider{
		ActorProvider: prov,
		requests:      recordedRequests,
		leases:        make(chan *ref.AlarmLease, 1),
	}
	c := connectTestHost(t, rt, prov, "10.1.0.41:1", protocol.ActorHostType{ActorType: "T"})
	rt.ensureAlarmProcessor()
	defer func() {
		err := rt.alarmProcessor.Close()
		require.NoError(t, err)
	}()

	// The runtime always forwards its connected hosts and leaves the horizon decision to the provider
	resp := dispatchReq(t, rt, c, protocol.KindSetAlarm, protocol.SetAlarmRequest{
		ActorType:     "T",
		ActorID:       "a1",
		Name:          "wake",
		DueTimeUnixMs: time.Now().Add(time.Hour).UnixMilli(),
	})
	require.Equal(t, protocol.KindSetAlarmResponse, resp.Kind)
	setReq := <-recordedRequests
	assert.Equal(t, []string{c.hostID}, setReq.LeaseImmediate)

	// The provider's fast path stores the future alarm without placing its actor or acquiring a lease
	alarmRef := ref.NewAlarmRef("T", "a1", "wake")
	_, err := prov.GetAlarm(t.Context(), alarmRef)
	require.NoError(t, err)
	_, err = prov.LookupActor(t.Context(), alarmRef.ActorRef(), components.LookupActorOpts{ActiveOnly: true})
	require.ErrorIs(t, err, components.ErrNoActor)
}

func TestHandleDispatchJobLeasesAndEnqueuesBeforePoll(t *testing.T) {
	rt, prov := newTestRuntime(t, WithAlarmsPollInterval(time.Hour))
	recordedRequests := make(chan components.SetAlarmReq, 1)
	recordedLeases := make(chan *ref.AlarmLease, 1)
	rt.provider = &recordingDispatchJobProvider{
		ActorProvider: prov,
		requests:      recordedRequests,
		leases:        recordedLeases,
	}
	c := connectTestHost(t, rt, prov, "10.1.0.42:1", protocol.ActorHostType{
		ActorType:             "T",
		IdleTimeoutMs:         0,
		ConcurrencyLimit:      0,
		DeactivationTimeoutMs: 0,
		MaxAttempts:           3,
		InitialRetryDelayMs:   100,
	})
	rt.ensureAlarmProcessor()
	defer func() {
		err := rt.alarmProcessor.Close()
		require.NoError(t, err)
	}()

	// Capture dispatches so the test can prove the job fired without starting the periodic fetcher
	dispatched := make(chan protocol.ExecuteAlarmRequest, 1)
	rt.sendToHost = func(_ context.Context, conn *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		assert.Equal(t, c.hostID, conn.hostID)
		var jobReq protocol.ExecuteAlarmRequest
		err := env.DecodePayload(&jobReq)
		require.NoError(t, err)
		dispatched <- jobReq
		return env.ReplyWith(protocol.KindExecuteAlarmResponse, protocol.ExecuteAlarmResponse{ExecutionTimeUnixMs: time.Now().UnixMilli()})
	}

	// Create a job inside fetch-ahead through the remote runtime handler
	dueTime := time.Now().Add(500 * time.Millisecond)
	resp := dispatchReq(t, rt, c, protocol.KindDispatchJob, protocol.DispatchJobRequest{
		ActorType:     "T",
		ActorID:       "a1",
		Name:          "job-key",
		Method:        "process",
		DueTimeUnixMs: dueTime.UnixMilli(),
	})
	require.Equal(t, protocol.KindDispatchJobResponse, resp.Kind)
	setReq := <-recordedRequests
	assert.Equal(t, []string{c.hostID}, setReq.LeaseImmediate)

	// The returned job ID and lease refer to the same provider row
	var dispatchRes protocol.DispatchJobResponse
	err := resp.DecodePayload(&dispatchRes)
	require.NoError(t, err)
	lease := <-recordedLeases
	assert.Equal(t, lease.Key(), dispatchRes.JobID)
	_, err = prov.GetLeasedAlarm(t.Context(), lease)
	require.NoError(t, err)

	// The in-memory queue dispatches the job before the hour-long poll interval elapses
	select {
	case jobReq := <-dispatched:
		assert.Equal(t, "T", jobReq.ActorType)
		assert.Equal(t, "a1", jobReq.ActorID)
		assert.Equal(t, components.AlarmKindJob, components.AlarmKind(jobReq.Kind))
		assert.Equal(t, "process", jobReq.JobMethod)
	case <-time.After(3 * time.Second):
		t.Fatal("expected the pre-leased job to execute without a polling cycle")
	}
	rt.alarmWg.Wait()
}

func TestImmediateLeaseEnqueueFailurePreservesProtocolSuccess(t *testing.T) {
	setup := func(t *testing.T, address string) (*Runtime, *standalone.StandaloneMemory, *hostConn) {
		t.Helper()

		rt, prov := newTestRuntime(t)
		c := connectTestHost(t, rt, prov, address, protocol.ActorHostType{ActorType: "T"})
		rt.ensureAlarmProcessor()
		err := rt.alarmProcessor.Close()
		require.NoError(t, err)
		return rt, prov, c
	}

	t.Run("alarm", func(t *testing.T) {
		rt, prov, c := setup(t, "10.1.0.51:1")

		// The provider can acquire a lease after the processor stops in the narrow shutdown race
		alarmRef := ref.NewAlarmRef("T", "alarm-enqueue-error", "wake")
		resp := dispatchReq(t, rt, c, protocol.KindSetAlarm, protocol.SetAlarmRequest{
			ActorType:     alarmRef.ActorType,
			ActorID:       alarmRef.ActorID,
			Name:          alarmRef.Name,
			DueTimeUnixMs: time.Now().Add(time.Second).UnixMilli(),
		})
		require.Equal(t, protocol.KindSetAlarmResponse, resp.Kind)
		_, isError := resp.AsError()
		assert.False(t, isError)
		_, err := prov.GetAlarm(t.Context(), alarmRef)
		require.NoError(t, err)
	})

	t.Run("job", func(t *testing.T) {
		rt, prov, c := setup(t, "10.1.0.52:1")

		// Job dispatch still returns the durable ID when the in-memory handoff fails
		resp := dispatchReq(t, rt, c, protocol.KindDispatchJob, protocol.DispatchJobRequest{
			ActorType:     "T",
			ActorID:       "job-enqueue-error",
			Name:          "job-key",
			Method:        "process",
			DueTimeUnixMs: time.Now().Add(time.Second).UnixMilli(),
		})
		require.Equal(t, protocol.KindDispatchJobResponse, resp.Kind)
		var dispatchRes protocol.DispatchJobResponse
		err := resp.DecodePayload(&dispatchRes)
		require.NoError(t, err)
		assert.NotEmpty(t, dispatchRes.JobID)
		job, err := prov.GetJob(t.Context(), dispatchRes.JobID)
		require.NoError(t, err)
		assert.Equal(t, dispatchRes.JobID, job.JobID)
	})
}

func TestExecuteAlarmDispatchesOffTheProcessorLoop(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.1.0.20:1", protocol.ActorHostType{
		ActorType:           "T",
		MaxAttempts:         3,
		InitialRetryDelayMs: 100,
	})

	// Lease two due alarms for the same host
	_, err := prov.SetAlarm(t.Context(), ref.NewAlarmRef("T", "a1", "wake"), components.SetAlarmReq{
		DueTime: time.Now().Add(-time.Second),
	})
	require.NoError(t, err)

	_, err = prov.SetAlarm(t.Context(), ref.NewAlarmRef("T", "a2", "wake"), components.SetAlarmReq{
		DueTime: time.Now().Add(-time.Second),
	})
	require.NoError(t, err)

	leases, err := prov.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{
		Hosts: []string{c.hostID},
	})
	require.NoError(t, err)
	require.Len(t, leases, 2)

	// Every dispatch blocks until released, simulating a hung host
	started := make(chan string, 2)
	release := make(chan struct{})
	defer close(release)
	rt.sendToHost = func(_ context.Context, _ *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		var req protocol.ExecuteAlarmRequest
		_ = env.DecodePayload(&req)
		started <- req.ActorID
		<-release
		return env.ReplyWith(protocol.KindExecuteAlarmResponse, protocol.ExecuteAlarmResponse{})
	}

	// Invoke the processor callback serially, exactly as the event queue does
	// If executeAlarm ran the dispatch inline, the first hung call would never return and the second would never start
	for _, lease := range leases {
		rt.executeAlarm(lease)
	}

	// Both dispatches must be in flight even though the first is still hung
	got := map[string]bool{}
	for range leases {
		select {
		case id := <-started:
			got[id] = true
		case <-time.After(2 * time.Second):
			t.Fatal("a dispatch did not start while another was hung")
		}
	}
	assert.Truef(t, got["a1"] && got["a2"], "both alarms should have been dispatched concurrently; a1:%v a2:%v", got["a1"], got["a2"])
}

func TestDispatchAlarmHostTimeoutRetryable(t *testing.T) {
	rt, prov := newTestRuntime(t, WithAlarmExecutionTimeout(50*time.Millisecond))
	c := connectTestHost(t, rt, prov, "10.1.0.21:1", protocol.ActorHostType{
		ActorType:           "T",
		MaxAttempts:         3,
		InitialRetryDelayMs: 100,
	})

	aref := ref.NewAlarmRef("T", "a1", "wake")
	lease := leaseTestAlarm(t, prov, c.hostID, aref, ref.AlarmProperties{
		DueTime: time.Now().Add(-time.Second),
	})

	// The host accepts the request but never replies, so the round-trip must time out via the bounded context
	rt.sendToHost = func(ctx context.Context, _ *hostConn, _ *protocol.Envelope) (*protocol.Envelope, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	start := time.Now()
	status, err := rt.dispatchAlarm(t.Context(), lease, &jobExecInfo{})
	elapsed := time.Since(start)
	require.Error(t, err)
	assert.Equal(t, executeAlarmStatusRetryable, status)
	assert.GreaterOrEqual(t, elapsed, 50*time.Millisecond)
	assert.Less(t, elapsed, 2*time.Second)
}

func TestHandleDispatchJobStoresInitialState(t *testing.T) {
	rt, prov := newTestRuntime(t, WithAlarmsPollInterval(time.Hour))
	c := connectTestHost(t, rt, prov, "10.1.0.43:1", protocol.ActorHostType{ActorType: "T"})

	// A future job keeps the handler on the storage-only path, so the state written is only the one the request carries
	resp := dispatchReq(t, rt, c, protocol.KindDispatchJob, protocol.DispatchJobRequest{
		ActorType:     "T",
		ActorID:       "a1",
		Name:          "start",
		Method:        "start",
		DueTimeUnixMs: time.Now().Add(time.Hour).UnixMilli(),
		InitialState: &protocol.InitialState{
			Data:           []byte("placeholder"),
			WorkflowLabels: &protocol.WorkflowLabels{Status: "pending", Version: 2, Parent: "p1"},
		},
	})
	require.Equal(t, protocol.KindDispatchJobResponse, resp.Kind)

	data, err := prov.GetState(t.Context(), ref.ActorRef{ActorType: "T", ActorID: "a1"})
	require.NoError(t, err)
	assert.Equal(t, []byte("placeholder"), data)

	res, err := prov.ListStates(t.Context(), components.ListStatesReq{
		ActorType:      "T",
		WorkflowLabels: &components.WorkflowLabels{Status: "pending", Version: 2, Parent: "p1"},
	})
	require.NoError(t, err)
	require.Len(t, res.States, 1)
	assert.Equal(t, "a1", res.States[0].ActorID)
}

func TestRunLeaseRenewalOnlyRenewsOwnedLeases(t *testing.T) {
	fakeClock := clocktesting.NewFakeClock(time.Now())
	rt1, prov := newTestRuntime(t, WithAlarmsPollInterval(time.Hour))
	rt1.clock = fakeClock
	rt2, err := NewRuntime(prov,
		WithBind("127.0.0.1:0"),
		WithRuntimePSKs(testRuntimePSK),
		WithHostBootstrapPSK(testHostPSK),
		WithAlarmsPollInterval(time.Hour),
	)
	require.NoError(t, err)
	rt2.clock = fakeClock

	rt1.ensureAlarmProcessor()
	defer func() {
		closeErr := rt1.alarmProcessor.Close()
		require.NoError(t, closeErr)
	}()
	rt2.ensureAlarmProcessor()
	defer func() {
		closeErr := rt2.alarmProcessor.Close()
		require.NoError(t, closeErr)
	}()

	rt1.sendToHost = func(ctx context.Context, _ *hostConn, _ *protocol.Envelope) (*protocol.Envelope, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	dispatchedOnRT2 := make(chan struct{}, 1)
	rt2.sendToHost = func(_ context.Context, _ *hostConn, _ *protocol.Envelope) (*protocol.Envelope, error) {
		select {
		case dispatchedOnRT2 <- struct{}{}:
		default:
		}
		return protocol.NewEnvelope(protocol.KindExecuteAlarmResponse, nil), nil
	}

	// Host A connects to rt1, which leases an upcoming alarm for Actor X
	c1 := connectTestHost(t, rt1, prov, "10.1.0.91:1", protocol.ActorHostType{ActorType: "T"})
	aref := ref.NewAlarmRef("T", "x1", "reminder")
	_, err = prov.SetAlarm(t.Context(), aref, components.SetAlarmReq{
		AlarmProperties: ref.AlarmProperties{DueTime: fakeClock.Now().Add(time.Second)},
	})
	require.NoError(t, err)
	err = rt1.fetchAndEnqueueAlarms(t.Context())
	require.NoError(t, err)
	require.Len(t, rt1.snapshotOwnedLeases(), 1)

	// Host A reconnects and reattaches to rt2 while rt1 still holds the lease
	reattachRes, err := prov.RegisterHost(t.Context(), components.RegisterHostReq{
		Address:        c1.address,
		ActorTypes:     []components.ActorHostType{{ActorType: "T", IdleTimeout: time.Minute}},
		ExistingHostID: c1.hostID,
		SessionID:      "s2",
	})
	require.NoError(t, err)
	require.True(t, reattachRes.Reattached)
	c2 := &hostConn{
		hostID:    c1.hostID,
		sessionID: "s2",
		address:   c1.address,
	}
	c2.setActorTypes([]protocol.ActorHostType{{ActorType: "T"}})
	rt2.hosts.Register(c2)

	// Start rt2's lease renewal loop and step past one renewal interval: rt2 holds no leases of its own, so it must not adopt rt1's lease
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- rt2.runLeaseRenewal(ctx)
	}()
	require.Eventually(t, fakeClock.HasWaiters, time.Second, 10*time.Millisecond)
	fakeClock.Step(prov.RenewLeaseInterval())
	time.Sleep(50 * time.Millisecond)

	assert.Empty(t, rt2.snapshotOwnedLeases(), "rt2 must not adopt a lease acquired by rt1")
	select {
	case <-dispatchedOnRT2:
		t.Fatal("rt2 dispatched an alarm whose lease belongs to rt1")
	default:
	}

	cancel()
	err = <-done
	require.ErrorIs(t, err, context.Canceled)
}

func TestHaltingActorReleasesJobLeaseWithoutDeadLettering(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.0.0.95:1", protocol.ActorHostType{
		ActorType:   "T",
		MaxAttempts: 0,
	})
	rt.ensureAlarmProcessor()
	t.Cleanup(func() {
		rt.alarmProcessor.Close()
		rt.alarmWg.Wait()
	})

	aref := ref.NewAlarmRef("T", "a1", "retry-job")
	jobID, _, _, err := prov.DispatchJob(t.Context(), aref, components.SetAlarmReq{
		AlarmProperties: ref.AlarmProperties{DueTime: time.Now().Add(-time.Second)},
		Kind:            components.AlarmKindJob,
		JobMethod:       "run",
	})
	require.NoError(t, err)
	leases, err := prov.FetchAndLeaseUpcomingAlarms(t.Context(), components.FetchAndLeaseUpcomingAlarmsReq{
		Hosts: []string{c.hostID},
	})
	require.NoError(t, err)
	require.Len(t, leases, 1)

	dispatched := make(chan struct{}, 1)
	rt.sendToHost = func(_ context.Context, _ *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		dispatched <- struct{}{}
		return env.ErrorReply(protocol.NewError(protocol.ErrCodeActorHalted, "actor is halted")), nil
	}

	err = rt.enqueueAlarms(leases[0])
	require.NoError(t, err)
	<-dispatched

	// Even with MaxAttempts == 0, ErrCodeActorHalted must release the lease rather than dead-lettering the job
	require.Eventually(t, func() bool {
		info, gErr := prov.GetJob(t.Context(), jobID)
		return gErr == nil && info.Status == components.JobStatusPending
	}, 2*time.Second, 10*time.Millisecond)
}
