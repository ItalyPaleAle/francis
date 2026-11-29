package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/actor"
	"github.com/italypaleale/francis/internal/ref"
)

// alarmDue returns when the instance's deadline alarm is set for, and reports whether one is armed at all
func alarmDue(t *testing.T, host *fakeHost, wf *Workflow, instanceID string) (time.Time, bool) {
	t.Helper()

	props, err := host.GetAlarm(t.Context(), builtinActorType(wf.baseType), instanceID, alarmDeadline)
	if err != nil {
		return time.Time{}, false
	}
	return props.DueTime, true
}

// backdateStart moves an instance's start time into the past, so a deadline computed from it has unambiguously elapsed
// A test cannot get there by declaring a tiny timeout and letting it pass: a clock's resolution can be coarser than the timeout itself, and on some platforms two reads of the clock return the same instant
func backdateStart(t *testing.T, host *fakeHost, wf *Workflow, instanceID string, by time.Duration) {
	t.Helper()

	st := readJournal(t, host, wf, instanceID)
	st.StartedAt = st.StartedAt.Add(-by)
	st.CreatedAt = st.CreatedAt.Add(-by)
	if !st.DeadlineAnchor.IsZero() {
		st.DeadlineAnchor = st.DeadlineAnchor.Add(-by)
	}

	err := host.SetState(t.Context(), builtinActorType(wf.baseType), instanceID, st, nil)
	require.NoError(t, err)
}

// builtinActorType is the full type the fake host records a built-in actor's operations under
func builtinActorType(bareType string) string {
	return ref.BuiltInActorTypePrefix + bareType
}

func TestOrchestratorRejectsAMethodItDoesNotKnow(t *testing.T) {
	host := newFakeHost()
	wf, err := New("unknown-methods", WithSteps(Step("a", WithRun(noopRun))))
	require.NoError(t, err)

	o := newTestOrchestrator(t, wf, host, "inst-1")

	t.Run("a job method", func(t *testing.T) {
		// A method this actor does not know would retry forever, so it fails permanently instead
		err := o.Job(t.Context(), "whatever", &payloadEnvelope{})
		require.ErrorIs(t, err, actor.ErrJobPermanentFailure)
	})

	t.Run("an invoke method", func(t *testing.T) {
		_, err := o.Invoke(t.Context(), "whatever", nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown workflow method")
	})

	t.Run("a peek method", func(t *testing.T) {
		_, err := o.Peek(t.Context(), "whatever", nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown workflow peek method")
	})

	t.Run("an alarm name", func(t *testing.T) {
		// The instance has one alarm, so anything else is a leftover from an older engine and is not worth a turn
		require.NoError(t, o.Alarm(t.Context(), "leftover", nil))
		assert.Empty(t, host.state, "an alarm the engine does not know must not write a journal")
	})
}

func TestOrchestratorRejectsAPayloadItCannotDecode(t *testing.T) {
	host := newFakeHost()
	wf, err := New("bad-payload", WithSteps(Step("a", WithRun(noopRun))))
	require.NoError(t, err)

	o := newTestOrchestrator(t, wf, host, "inst-1")

	// A payload that cannot be decoded fails the same way on every attempt, so retrying it would only waste attempts
	err = o.Job(t.Context(), methodDone, &payloadEnvelope{value: json.RawMessage(`"not a report"`)})
	require.ErrorIs(t, err, actor.ErrJobPermanentFailure)
	assert.Empty(t, host.state)
}

func TestStatusAndPurgeReportAMissingInstance(t *testing.T) {
	host := newFakeHost()
	wf, err := New("missing", WithSteps(Step("a", WithRun(noopRun))))
	require.NoError(t, err)

	o := newTestOrchestrator(t, wf, host, "inst-1")

	// An instance with no journal is indistinguishable from one whose journal passed its retention, and both answer "not found" rather than failing
	res, err := o.Peek(t.Context(), methodStatus, nil)
	require.NoError(t, err)
	status, ok := res.(statusResult)
	require.True(t, ok)
	assert.False(t, status.Found)

	res, err = o.Invoke(t.Context(), methodPurge, nil)
	require.NoError(t, err)
	purged, ok := res.(purgeResult)
	require.True(t, ok)
	assert.False(t, purged.Found)
}

func TestPurgeRefusesAnInstanceThatHasNotTerminated(t *testing.T) {
	host := newFakeHost()
	wf, err := New("still-running", WithSteps(Step("a", WithRun(noopRun))))
	require.NoError(t, err)

	o := newTestOrchestrator(t, wf, host, "inst-1")
	require.NoError(t, o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}}))

	// Purging a running instance would delete the journal that accounts for the work still in flight
	res, err := o.Invoke(t.Context(), methodPurge, nil)
	require.NoError(t, err)
	purged, ok := res.(purgeResult)
	require.True(t, ok)
	assert.True(t, purged.Found)
	assert.True(t, purged.Active)
	assert.NotEmpty(t, host.state, "a refused purge leaves the journal alone")
}

func TestPurgeRemovesTheJournalAndTheJobsOfATerminatedInstance(t *testing.T) {
	host := newFakeHost()
	wf, err := New("purgeable", WithSteps(Step("a", WithRun(noopRun))))
	require.NoError(t, err)

	o := newTestOrchestrator(t, wf, host, "inst-1")
	require.NoError(t, o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}}))
	require.NoError(t, o.Job(t.Context(), methodDone, &payloadEnvelope{value: reportPayload{Step: "a", Index: 0, Attempt: 1, Output: json.RawMessage(`"done"`)}}))

	st := readJournal(t, host, wf, "inst-1")
	require.Equal(t, StatusCompleted, st.Status)

	res, err := o.Invoke(t.Context(), methodPurge, nil)
	require.NoError(t, err)
	purged, ok := res.(purgeResult)
	require.True(t, ok)
	assert.True(t, purged.Found)
	assert.False(t, purged.Active)
	assert.Empty(t, host.state, "the journal is what the purge is for")

	// Repeating an interrupted purge has to be safe, so a second call reports the instance as gone rather than failing
	res, err = o.Invoke(t.Context(), methodPurge, nil)
	require.NoError(t, err)
	purged, ok = res.(purgeResult)
	require.True(t, ok)
	assert.False(t, purged.Found)
}

func TestTheDeadlineParksOnAHostWithoutTheInstanceVersion(t *testing.T) {
	host := newFakeHost()

	// The journal is written by a host that serves the version, and the alarm then fires on one that does not
	serving, err := New("parked", WithSteps(Step("a", WithRun(noopRun))))
	require.NoError(t, err)
	o := newTestOrchestrator(t, serving, host, "inst-1")
	require.NoError(t, o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}}))

	declining, err := New("parked", WithSteps(Step("replacement", WithRun(noopRun))))
	require.NoError(t, err)
	host.registryResponse = registerResponse{Found: true, OK: false}

	before := time.Now()
	stale := newTestOrchestrator(t, declining, host, "inst-1")
	require.NoError(t, stale.Alarm(t.Context(), alarmDeadline, nil))

	// Parking re-arms the alarm and waits for a host that can serve the version, which is what List by version shows an operator
	due, armed := alarmDue(t, host, declining, "inst-1")
	require.True(t, armed)
	assert.WithinDuration(t, before.Add(defaultParkInterval), due, time.Minute)

	st := readJournal(t, host, declining, "inst-1")
	assert.Equal(t, StatusRunning, st.Status, "parking must not touch the journal it cannot interpret")
}

func TestTheDeadlineFailsAnInstanceNoHostCanServe(t *testing.T) {
	host := newFakeHost()

	serving, err := New("abandoned", WithTimeout(time.Minute), WithUnknownVersionPolicy(FailUnknownVersion), WithSteps(Step("a", WithRun(noopRun))))
	require.NoError(t, err)
	o := newTestOrchestrator(t, serving, host, "inst-1")
	require.NoError(t, o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}}))

	// The declining host follows the journal's original policy even though its own timeout and default policy differ
	declining, err := New("abandoned",
		WithVersion(2),
		WithSteps(Step("a", WithRun(noopRun))),
	)
	require.NoError(t, err)
	host.registryResponse = registerResponse{Found: true, OK: false}
	backdateStart(t, host, declining, "inst-1", 2*time.Minute)

	stale := newTestOrchestrator(t, declining, host, "inst-1")
	require.NoError(t, stale.Alarm(t.Context(), alarmDeadline, nil))

	// Nothing is compensated, since no host can run the compensations either
	st := readJournal(t, host, declining, "inst-1")
	assert.Equal(t, StatusFailed, st.Status)
	assert.Equal(t, CompensationNone, st.Compensation)
	assert.Contains(t, st.Cause, "unknown version")
	assert.Equal(t, StepSkipped, st.Steps[0].Status)

	_, armed := alarmDue(t, host, declining, "inst-1")
	assert.False(t, armed, "a terminated instance stops holding its deadline")
}

func TestADeadLetteredInstanceJobIsIgnoredOnATerminatedInstance(t *testing.T) {
	host := newFakeHost()

	declining, err := New("terminal-park", WithSteps(Step("a", WithRun(noopRun))))
	require.NoError(t, err)
	host.registryResponse = registerResponse{Found: true, OK: false}

	// There is no journal at all here, which is what the alarm sees for an instance whose retention has passed
	stale := newTestOrchestrator(t, declining, host, "inst-1")
	require.NoError(t, stale.Alarm(t.Context(), alarmDeadline, nil))

	_, armed := alarmDue(t, host, declining, "inst-1")
	assert.False(t, armed, "an instance with no journal has nothing left to park for")
}

func TestAnUnwindOfATerminatedInstanceIsStillAccepted(t *testing.T) {
	host := newFakeHost()
	wf, err := New("late-unwind", WithSteps(Step("a", WithRun(noopRun), WithCompensate(noopCompensate))))
	require.NoError(t, err)

	o := newTestOrchestrator(t, wf, host, "inst-1")
	require.NoError(t, o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}}))
	require.NoError(t, o.Job(t.Context(), methodDone, &payloadEnvelope{value: reportPayload{Step: "a", Index: 0, Attempt: 1, Output: json.RawMessage(`"done"`)}}))
	require.Equal(t, StatusCompleted, readJournal(t, host, wf, "inst-1").Status)

	// An unwind is the one verb a terminated instance still accepts, since a parent that fails later has to be able to undo a child that already completed
	require.NoError(t, o.Job(t.Context(), methodUnwind, &payloadEnvelope{value: reasonPayload{Reason: "the parent failed", FromParent: true}}))

	st := readJournal(t, host, wf, "inst-1")
	assert.Equal(t, StatusCompensating, st.Status)
	assert.Equal(t, "the parent failed", st.Cause)
}

func TestALateReportOnATerminatedInstanceIsDropped(t *testing.T) {
	host := newFakeHost()
	wf, err := New("late-report", WithSteps(
		Step("a", WithRun(noopRun)),
		Step("b", WithRun(noopRun)),
	))
	require.NoError(t, err)

	o := newTestOrchestrator(t, wf, host, "inst-1")
	require.NoError(t, o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}}))
	require.NoError(t, o.Job(t.Context(), methodCancel, &payloadEnvelope{value: reasonPayload{Reason: "no longer needed"}}))

	st := readJournal(t, host, wf, "inst-1")
	require.Equal(t, StatusCancelled, st.Status)
	completedAt := st.CompletedAt

	// A task that was already running finishes and reports, and the journal of a terminated instance is not rewritten for it
	require.NoError(t, o.Job(t.Context(), methodDone, &payloadEnvelope{value: reportPayload{Step: "a", Index: 0, Attempt: 1, Output: json.RawMessage(`"too late"`)}}))

	st = readJournal(t, host, wf, "inst-1")
	assert.Equal(t, StatusCancelled, st.Status)
	assert.Equal(t, completedAt, st.CompletedAt)
	assert.Equal(t, StepSkipped, stepStatus(t, &st, "b"), "the cancel already accounted for every step that had not run")
}

func TestAnOversizedJournalEndsTheInstanceWithoutCompensating(t *testing.T) {
	host := newFakeHost()
	wf, err := New("journal-cap",
		WithMaxJournalSize(1),
		WithSteps(Step("a", WithRun(noopRun), WithCompensate(noopCompensate))),
	)
	require.NoError(t, err)

	o := newTestOrchestrator(t, wf, host, "inst-1")
	require.NoError(t, o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}}))

	// The unwind would need more journal than there is room for, so the instance ends without one
	st := readJournal(t, host, wf, "inst-1")
	assert.Equal(t, StatusFailed, st.Status)
	assert.Equal(t, CompensationNone, st.Compensation)
	assert.Contains(t, st.Cause, ErrJournalTooLarge.Error())
	assert.Empty(t, st.Stack)
	assert.Empty(t, host.dispatchedTo(builtinActorType(wf.workerType("")), workerActorID("inst-1", "a", 0)), "an instance that failed on the cap dispatches nothing")
}

func TestASettledStepDropsThePendingJobsOfItsAbandonedTasks(t *testing.T) {
	host := newFakeHost()
	wf, err := New("fail-fast", WithSteps(
		Step("plan", WithRun(noopRun)),
		// The fan-out is optional so its failure leaves the instance running, which is what puts a settled step in front of reconcile
		ForEach("items", WithItemsFrom("plan"), WithRun(noopRun), WithOptional()),
		Step("finish", WithRun(noopRun)),
	))
	require.NoError(t, err)

	workerType := builtinActorType(wf.workerType(""))
	o := newTestOrchestrator(t, wf, host, "inst-1")
	require.NoError(t, o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}}))
	require.NoError(t, o.Job(t.Context(), methodDone, &payloadEnvelope{value: reportPayload{Step: "plan", Index: 0, Attempt: 1, Output: json.RawMessage(`["a","b","c"]`)}}))

	// All three tasks are dispatched, and then the first failure decides the fan-out under the default fail-fast policy
	for i := range 3 {
		require.NotEmpty(t, host.jobIDFor(workerType, workerActorID("inst-1", "items", i), methodRun), "task %d should be dispatched", i)
	}

	require.NoError(t, o.Job(t.Context(), methodDone, &payloadEnvelope{value: reportPayload{Step: "items", Index: 0, Attempt: 1, Error: "boom", Retryable: false}}))

	// A job that has not started yet is removed, because there is no reason to run work whose result the journal has already decided
	st := readJournal(t, host, wf, "inst-1")
	assert.Equal(t, StepFailed, stepStatus(t, &st, "items"))
	assert.Equal(t, StatusRunning, st.Status)
	for i := 1; i < 3; i++ {
		assert.Empty(t, host.jobIDFor(workerType, workerActorID("inst-1", "items", i), methodRun), "task %d should no longer have a pending job", i)
		assert.True(t, st.step("items").task(i).Abandoned, "an abandoned task stays countable, since a success it reports late is real work")
	}
}

func TestAStartForAnotherVersionIsDeclined(t *testing.T) {
	host := newFakeHost()
	wf, err := New("version-gate", WithVersion(2), WithSteps(Step("a", WithRun(noopRun))))
	require.NoError(t, err)

	o := newTestOrchestrator(t, wf, host, "inst-1")

	// A start queued before this host was upgraded names the older version, and applying this host's graph to it would stamp the journal v1 and populate it from the v2 definition
	err = o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}})
	require.ErrorIs(t, err, actor.ErrJobRejected)
	assert.Empty(t, host.state, "no journal is written for a version this host does not serve")

	// The version this host does serve starts normally
	require.NoError(t, o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 2}}))
	st := readJournal(t, host, wf, "inst-1")
	assert.Equal(t, 2, st.Version)
}

func TestADeadlineOnAJournalOfAnotherVersionFollowsThePolicy(t *testing.T) {
	// The journal is written by the host that serves its version, and the deadline then fires on one that has moved on
	seedJournal := func(t *testing.T, host *fakeHost, policy UnknownVersionPolicy) {
		t.Helper()

		old, err := New("version-drift", WithTimeout(time.Minute), WithUnknownVersionPolicy(policy), WithSteps(Step("a", WithRun(noopRun))))
		require.NoError(t, err)
		o := newTestOrchestrator(t, old, host, "inst-1")
		require.NoError(t, o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}}))
		require.Equal(t, 1, readJournal(t, host, old, "inst-1").Version)
	}

	t.Run("parking waits for a host that can serve the version", func(t *testing.T) {
		host := newFakeHost()
		seedJournal(t, host, ParkUnknownVersion)

		upgraded, err := New("version-drift", WithVersion(2), WithSteps(Step("a", WithRun(noopRun))))
		require.NoError(t, err)

		// This host's own version is registered and servable, so the mismatch is the journal's alone
		before := time.Now()
		o := newTestOrchestrator(t, upgraded, host, "inst-1")
		require.NoError(t, o.Alarm(t.Context(), alarmDeadline, nil))

		due, armed := alarmDue(t, host, upgraded, "inst-1")
		require.True(t, armed, "the deadline is re-armed rather than declined forever")
		assert.WithinDuration(t, before.Add(defaultParkInterval), due, time.Minute)

		assert.Equal(t, StatusRunning, readJournal(t, host, upgraded, "inst-1").Status, "parking must not touch the journal it cannot interpret")
	})

	t.Run("failing ends an instance no host can serve", func(t *testing.T) {
		host := newFakeHost()
		seedJournal(t, host, FailUnknownVersion)

		upgraded, err := New("version-drift",
			WithVersion(2),
			WithTimeout(time.Minute),
			WithUnknownVersionPolicy(FailUnknownVersion),
			WithSteps(Step("a", WithRun(noopRun))),
		)
		require.NoError(t, err)
		backdateStart(t, host, upgraded, "inst-1", 2*time.Minute)

		o := newTestOrchestrator(t, upgraded, host, "inst-1")
		require.NoError(t, o.Alarm(t.Context(), alarmDeadline, nil))

		st := readJournal(t, host, upgraded, "inst-1")
		assert.Equal(t, StatusFailed, st.Status)
		assert.Equal(t, CompensationNone, st.Compensation)
		assert.Contains(t, st.Cause, "unknown version 1")
	})
}

func TestRaiseEventUsesTheTargetVersionsMetadata(t *testing.T) {
	// A newer service must accept the event name and payload limit of the older instance it is driving
	old, err := New("event-upgrade", WithVersion(1), WithMaxOutputSize(128), WithSteps(WaitForEvent("wait", WithEventName("approval-v1"))))
	require.NoError(t, err)
	current, err := New("event-upgrade", WithVersion(2), WithMaxOutputSize(16), WithSteps(WaitForEvent("wait", WithEventName("approval-v2"))))
	require.NoError(t, err)
	host := newFakeHost()
	o := newTestOrchestrator(t, old, host, "old-instance")
	err = o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}})
	require.NoError(t, err)
	svc := current.Service(actor.NewService(host))
	err = svc.RaiseEvent(t.Context(), "old-instance", "approval-v1", strings.Repeat("x", 32))
	require.NoError(t, err)
	require.ErrorIs(t, svc.RaiseEvent(t.Context(), "old-instance", "approval-v2", nil), ErrNoSuchEvent)
	require.ErrorIs(t, svc.RaiseEvent(t.Context(), "old-instance", "approval-v1", strings.Repeat("x", 256)), ErrInputTooLarge)

	// Deliver the accepted job to the compatible orchestrator and verify the old wait completes
	jobID := host.jobIDFor(builtinActorType(old.baseType), "old-instance", methodEvent)
	require.NotEmpty(t, jobID)
	err = o.Job(t.Context(), methodEvent, &payloadEnvelope{value: host.jobPayloads[jobID]})
	require.NoError(t, err)
	st := readJournal(t, host, old, "old-instance")
	assert.Equal(t, StatusCompleted, st.Status)
}

func TestLegacyEventValidationRequiresTheMatchingVersion(t *testing.T) {
	// Legacy journals can use the caller's graph only when it has the same definition version
	wf, err := New("legacy-event", WithVersion(2), WithSteps(WaitForEvent("approval")))
	require.NoError(t, err)
	svc := wf.Service(nil)
	limit, err := svc.eventLimit(&instanceState{Version: 2}, "approval")
	require.NoError(t, err)
	assert.Equal(t, wf.def.maxOutputSize, limit)
	_, err = svc.eventLimit(&instanceState{Version: 1}, "approval")
	require.ErrorContains(t, err, "use a service with that definition version")
	require.NotErrorIs(t, err, ErrNoSuchEvent, "an unavailable legacy contract does not establish that the event is invalid")

	// A recorded empty contract must not acquire an event merely because the newer host declares one
	_, err = svc.eventLimit(&instanceState{Version: 1, MaxEventSize: 128}, "approval")
	require.ErrorIs(t, err, ErrNoSuchEvent)
}

type concurrentCleanupHost struct {
	*fakeHost

	workerType string
	entered    chan struct{}
	release    chan struct{}
}

func (h *concurrentCleanupHost) ListJobs(ctx context.Context, actorType string, actorID string) ([]actor.JobInfo, error) {
	if actorType == h.workerType {
		h.entered <- struct{}{}
		select {
		case <-h.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return h.fakeHost.ListJobs(ctx, actorType, actorID)
}

func TestPurgeRefusesUnresolvableLegacyChild(t *testing.T) {
	child, err := New("legacy-child", WithSteps(Step("work", WithRun(noopRun))))
	require.NoError(t, err)
	oldParent, err := New("legacy-parent", WithVersion(1), WithSteps(Child("sub", WithDefinition(child))))
	require.NoError(t, err)
	newParent, err := New("legacy-parent", WithVersion(2), WithSteps(Step("replacement", WithRun(noopRun))))
	require.NoError(t, err)

	host := newFakeHost()
	o := newTestOrchestrator(t, newParent, host, "parent-1")
	st := &instanceState{
		Workflow:     oldParent.name,
		Version:      oldParent.def.version,
		Status:       StatusCompleted,
		Compensation: CompensationNone,
		CompletedAt:  time.Now(),
		Steps: []stepRecord{{
			Name:   "sub",
			Kind:   KindChild,
			Status: StepCompleted,
			Tasks: []taskRecord{{
				Index:   0,
				Done:    true,
				ChildID: "child-1",
			}},
		}},
	}
	err = o.persist(t.Context(), st, time.Now())
	require.NoError(t, err)

	_, err = o.purge(t.Context(), purgePayload{})
	require.ErrorIs(t, err, ErrJournalIncompatible)

	var retained instanceState
	err = host.GetState(t.Context(), builtinActorType(newParent.baseType), "parent-1", &retained)
	require.NoError(t, err)
	assert.Equal(t, StatusCompleted, retained.Status)
}

func TestPurgeRefusesUnresolvableLegacyWorker(t *testing.T) {
	oldWorkflow, err := New("legacy-worker", WithVersion(1), WithSteps(Step("work", WithRun(noopRun))))
	require.NoError(t, err)
	newWorkflow, err := New("legacy-worker", WithVersion(2), WithSteps(Step("replacement", WithRun(noopRun))))
	require.NoError(t, err)

	host := newFakeHost()
	o := newTestOrchestrator(t, newWorkflow, host, "instance-1")
	st := &instanceState{
		Workflow:     oldWorkflow.name,
		Version:      oldWorkflow.def.version,
		Status:       StatusCompleted,
		Compensation: CompensationNone,
		CompletedAt:  time.Now(),
		Steps: []stepRecord{{
			Name:   "work",
			Kind:   KindStep,
			Status: StepCompleted,
			Tasks:  []taskRecord{{Index: 0, Attempts: 1, Done: true}},
		}},
	}
	err = o.persist(t.Context(), st, time.Now())
	require.NoError(t, err)

	_, err = o.purge(t.Context(), purgePayload{})
	require.ErrorIs(t, err, ErrJournalIncompatible)
}

func TestTaskMetadataOmitsActorsThatCannotReceiveJobs(t *testing.T) {
	child, err := New("task-metadata-child", WithSteps(WaitForEvent("ready")))
	require.NoError(t, err)
	def := testDefinition(t, "task-metadata", WithSteps(
		Child("child", WithDefinition(child)),
		Step("plain", WithRun(noopRun)),
	))
	st := startJournal(t, def, time.Now())

	childTask := st.step("child").task(0)
	require.NotNil(t, childTask)
	assert.NotEmpty(t, childTask.ChildType)
	assert.Empty(t, childTask.WorkerType)
	assert.Empty(t, childTask.UndoType)

	apply(st, def, &event{kind: evDone, report: &reportPayload{Step: "child", Index: 0, Attempt: 1, ChildStatus: StatusCompleted}}, time.Now())
	advance(st, def, "instance-1", time.Now())
	plainTask := st.step("plain").task(0)
	require.NotNil(t, plainTask)
	assert.NotEmpty(t, plainTask.WorkerType)
	assert.Empty(t, plainTask.UndoType)
}

func TestPurgeOverlapsIndependentJobCleanup(t *testing.T) {
	wf, err := New("parallel-cleanup", WithSteps(Step("work", WithRun(noopRun))))
	require.NoError(t, err)
	base := newFakeHost()
	host := &concurrentCleanupHost{
		fakeHost:   base,
		workerType: builtinActorType(wf.workerType("")),
		entered:    make(chan struct{}, 4),
		release:    make(chan struct{}),
	}
	o := newRoutedOrchestrator(t, wf, "instance-1", actor.NewService(host))
	st := &instanceState{
		Workflow: wf.name,
		Version:  wf.def.version,
		Status:   StatusCompleted,
		Steps: []stepRecord{{
			Name:   "work",
			Kind:   KindForEach,
			Status: StepCompleted,
			Tasks: []taskRecord{
				{Index: 0, WorkerType: wf.workerType(""), Done: true},
				{Index: 1, WorkerType: wf.workerType(""), Done: true},
				{Index: 2, WorkerType: wf.workerType(""), Done: true},
				{Index: 3, WorkerType: wf.workerType(""), Done: true},
			},
		}},
	}

	done := make(chan error, 1)
	go func() {
		done <- o.purgeJobs(t.Context(), st)
	}()

	for range 2 {
		select {
		case <-host.entered:
		case <-time.After(time.Second):
			t.Fatal("cleanup did not overlap independent job-list calls")
		}
	}
	close(host.release)
	err = <-done
	require.NoError(t, err)
}

func TestTerminationOverlapsIndependentJobCancellation(t *testing.T) {
	wf, err := New("parallel-cancellation", WithSteps(Step("work", WithRun(noopRun))))
	require.NoError(t, err)
	base := newFakeHost()
	host := &concurrentCleanupHost{
		fakeHost:   base,
		workerType: builtinActorType(wf.workerType("")),
		entered:    make(chan struct{}, 4),
		release:    make(chan struct{}),
	}
	o := newRoutedOrchestrator(t, wf, "instance-1", actor.NewService(host))
	st := &instanceState{
		Workflow: wf.name,
		Version:  wf.def.version,
		Status:   StatusFailed,
		Steps: []stepRecord{{
			Name:   "work",
			Kind:   KindForEach,
			Status: StepFailed,
			Tasks: []taskRecord{
				{Index: 0, WorkerType: wf.workerType(""), Done: true, Abandoned: true},
				{Index: 1, WorkerType: wf.workerType(""), Done: true, Abandoned: true},
				{Index: 2, WorkerType: wf.workerType(""), Done: true, Abandoned: true},
				{Index: 3, WorkerType: wf.workerType(""), Done: true, Abandoned: true},
			},
		}},
	}

	done := make(chan error, 1)
	go func() {
		done <- o.cancelAllOutstanding(t.Context(), st)
	}()

	for range 2 {
		select {
		case <-host.entered:
		case <-time.After(time.Second):
			t.Fatal("termination did not overlap independent job-list calls")
		}
	}
	close(host.release)
	err = <-done
	require.NoError(t, err)
}

func TestUnknownHostUsesJournaledDeadlinePolicy(t *testing.T) {
	for _, tc := range []struct {
		name    string
		policy  UnknownVersionPolicy
		timeout time.Duration
		status  Status
		want    Status
	}{
		{name: "park survives a host configured to fail", policy: ParkUnknownVersion, timeout: time.Minute, status: StatusRunning, want: StatusRunning},
		{name: "original timeout prevents an early failure", policy: FailUnknownVersion, timeout: time.Hour, status: StatusRunning, want: StatusRunning},
		{name: "original failure policy survives a host configured to park", policy: FailUnknownVersion, timeout: time.Minute, status: StatusRunning, want: StatusFailed},
		{name: "legacy unknown policy parks conservatively", status: StatusRunning, want: StatusRunning},
		{name: "suspended instance stays paused", policy: FailUnknownVersion, timeout: time.Minute, status: StatusSuspended, want: StatusSuspended},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hostPolicy := FailUnknownVersion
			if tc.want == StatusFailed {
				hostPolicy = ParkUnknownVersion
			}
			wf, err := New("unknown-policy", WithVersion(2), WithTimeout(time.Minute), WithUnknownVersionPolicy(hostPolicy), WithSteps(Step("replacement", WithRun(noopRun))))
			require.NoError(t, err)
			h := newFakeHost()
			o := newTestOrchestrator(t, wf, h, "inst-1")
			st := instanceState{Workflow: wf.name, Version: 1, Status: tc.status, StartedAt: time.Now().Add(-2 * time.Minute), Timeout: tc.timeout, UnknownVersion: tc.policy}
			err = o.persist(t.Context(), &st, time.Now())
			require.NoError(t, err)
			err = o.runDeadline(t.Context())
			require.NoError(t, err)
			result := readJournal(t, h, wf, "inst-1")
			assert.Equal(t, tc.want, result.Status)
			assert.Equal(t, tc.timeout, result.Timeout)
			assert.Equal(t, tc.policy, result.UnknownVersion)
		})
	}
}

func TestUnknownVersionChildReportsFailureBeforeDroppingDeadline(t *testing.T) {
	wf, err := New("unknown-child", WithVersion(2), WithSteps(Step("replacement", WithRun(noopRun))))
	require.NoError(t, err)
	h := newFakeHost()
	o := newTestOrchestrator(t, wf, h, "child-1")
	st := instanceState{
		Workflow: wf.name, Version: 1, Status: StatusRunning,
		DefinitionFingerprint: "original-child-graph", RegistryGeneration: 1,
		StartedAt: time.Now().Add(-2 * time.Minute), Timeout: time.Minute, UnknownVersion: FailUnknownVersion,
		Parent: childOf("parent-1"),
	}
	err = o.persist(t.Context(), &st, time.Now())
	require.NoError(t, err)
	err = o.client.SetAlarm(t.Context(), alarmDeadline, deadlineAlarmProperties(time.Now()))
	require.NoError(t, err)

	// An unavailable parent transport keeps the terminal journal and recovery alarm until the failure report can be delivered
	h.failDispatch = true
	err = o.runDeadline(t.Context())
	require.Error(t, err)
	result := readJournal(t, h, wf, "child-1")
	assert.Equal(t, StatusFailed, result.Status)
	assert.True(t, result.RegistryConfirmed)
	assert.False(t, result.Reported)
	_, armed := alarmDue(t, h, wf, "child-1")
	assert.True(t, armed)

	h.failDispatch = false
	err = o.runDeadline(t.Context())
	require.NoError(t, err)
	result = readJournal(t, h, wf, "child-1")
	assert.True(t, result.Reported)
	assert.Equal(t, []string{methodDone}, reportsToParent(t, h, "parent-1"))
	_, armed = alarmDue(t, h, wf, "child-1")
	assert.False(t, armed)
}

func TestSweepRetainsDescendantsUntilTheirRootTerminates(t *testing.T) {
	leafWF, err := New("leaf", WithSteps(Step("effect", WithRun(noopRun), WithCompensate(noopCompensate))))
	require.NoError(t, err)
	middleWF, err := New("middle", WithSteps(Child("leaf", WithDefinition(leafWF))))
	require.NoError(t, err)
	rootWF, err := New("root", WithSteps(Child("middle", WithDefinition(middleWF)), WaitForEvent("approval")))
	require.NoError(t, err)
	host := newFakeHost()
	root := newTestOrchestrator(t, rootWF, host, "root")
	middleID := childActorID("root", "root", "middle", 0)
	leafID := childActorID("middle", middleID, "leaf", 0)
	middle := newTestOrchestrator(t, middleWF, host, middleID)
	leaf := newTestOrchestrator(t, leafWF, host, leafID)

	// Complete both descendant workflows while the root remains open for a later external decision
	err = root.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}})
	require.NoError(t, err)
	deliverInstanceJob(t, host, middleWF, middleID, methodStart, middle)
	deliverInstanceJob(t, host, leafWF, leafID, methodStart, leaf)
	err = leaf.Job(t.Context(), methodDone, &payloadEnvelope{value: reportPayload{Step: "effect", Index: 0, Attempt: 1}})
	require.NoError(t, err)
	deliverInstanceJob(t, host, middleWF, middleID, methodDone, middle)
	deliverInstanceJob(t, host, rootWF, "root", methodDone, root)
	require.Equal(t, StatusRunning, readJournal(t, host, rootWF, "root").Status)
	require.Equal(t, StatusCompleted, readJournal(t, host, middleWF, middleID).Status)
	leafState := readJournal(t, host, leafWF, leafID)
	leafState.CompletedAt = time.Now().Add(-3 * defaultRetention)
	err = leaf.client.SetState(t.Context(), leafState, nil)
	require.NoError(t, err)

	// The leaf sweep must follow its completed parent to the still-active root before deciding it can purge
	sweepHost := &registryRoutingHost{fakeHost: host, workflows: map[string]*Workflow{builtinActorType(leafWF.baseType): leafWF}}
	removed, err := leafWF.Service(actor.NewService(sweepHost)).PurgeTerminated(t.Context())
	require.NoError(t, err)
	require.Zero(t, removed)
	require.Equal(t, StatusCompleted, readJournal(t, host, leafWF, leafID).Status)

	// Retained descendants must still be able to undo their effects when the root is subsequently cancelled
	err = root.Job(t.Context(), methodCancel, &payloadEnvelope{value: reasonPayload{Reason: "approval withdrawn"}})
	require.NoError(t, err)
	deliverInstanceJob(t, host, middleWF, middleID, methodUnwind, middle)
	deliverInstanceJob(t, host, leafWF, leafID, methodUnwind, leaf)
	require.NotEmpty(t, host.jobIDFor(builtinActorType(leafWF.undoType("")), workerActorID(leafID, "effect", 0), methodCompensate))
	err = leaf.Job(t.Context(), methodCompensated, &payloadEnvelope{value: compReportPayload{Step: "effect", Index: 0, Attempt: 1}})
	require.NoError(t, err)
	deliverInstanceJob(t, host, middleWF, middleID, methodCompensated, middle)
	deliverInstanceJob(t, host, rootWF, "root", methodCompensated, root)
	rootState := readJournal(t, host, rootWF, "root")
	require.Equal(t, StatusCancelled, rootState.Status)
	require.Equal(t, CompensationCompleted, rootState.Compensation)

	// Once the root terminates, the same retained chain no longer prevents collection
	active, err := leaf.parentStillRunning(t.Context(), leafState.Parent)
	require.NoError(t, err)
	require.False(t, active)
}

func TestPurgeRefusesCyclicAncestry(t *testing.T) {
	host := newFakeHost()
	wf, err := New("cycle", WithSteps(Step("effect", WithRun(noopRun))))
	require.NoError(t, err)
	st := instanceState{Status: StatusCompleted, Parent: &parentRef{Workflow: wf.name, InstanceID: "cycle"}}
	err = host.SetState(t.Context(), builtinActorType(wf.baseType), "cycle", st, nil)
	require.NoError(t, err)
	o := newTestOrchestrator(t, wf, host, "cycle")
	_, err = o.purge(t.Context(), purgePayload{})
	require.ErrorContains(t, err, "ancestry contains a cycle")
	require.Equal(t, StatusCompleted, readJournal(t, host, wf, "cycle").Status)
}

type deleteStateFailingHost struct {
	*fakeHost

	deleteErr error
}

func (h *deleteStateFailingHost) DeleteState(ctx context.Context, actorType string, actorID string) error {
	if h.deleteErr != nil {
		return h.deleteErr
	}
	return h.fakeHost.DeleteState(ctx, actorType, actorID)
}

func TestPurgeRetriesAFailedStateDeletion(t *testing.T) {
	host := &deleteStateFailingHost{fakeHost: newFakeHost()}
	wf, err := New("purge-retry", WithSteps(Step("effect", WithRun(noopRun))))
	require.NoError(t, err)
	o := newRoutedOrchestrator(t, wf, "instance", actor.NewService(host))
	err = o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}})
	require.NoError(t, err)
	err = o.Job(t.Context(), methodDone, &payloadEnvelope{value: reportPayload{Step: "effect", Index: 0, Attempt: 1}})
	require.NoError(t, err)

	// A provider failure must leave both the durable journal and the activation's retryable snapshot intact
	host.deleteErr = errors.New("injected deletion failure")
	_, err = o.purge(t.Context(), purgePayload{})
	require.ErrorIs(t, err, host.deleteErr)
	require.Equal(t, StatusCompleted, readJournal(t, host.fakeHost, wf, "instance").Status)
	host.deleteErr = nil
	result, err := o.purge(t.Context(), purgePayload{})
	require.NoError(t, err)
	require.Equal(t, purgeResult{Found: true}, result)
	var st instanceState
	err = host.GetState(t.Context(), builtinActorType(wf.baseType), "instance", &st)
	require.ErrorIs(t, err, actor.ErrStateNotFound)
}

type undoCleanupHost struct {
	*fakeHost

	failActorType string
}

func (h *undoCleanupHost) ListJobs(ctx context.Context, actorType string, actorID string) ([]actor.JobInfo, error) {
	if actorType == h.failActorType {
		return nil, errors.New("injected undo cleanup failure")
	}
	return h.fakeHost.ListJobs(ctx, actorType, actorID)
}

func TestSweepCollectsChildAfterParentJournalExpires(t *testing.T) {
	// Persist an old completed child with an absent parent, which models the parent's independent retention TTL expiring
	wf, err := New("orphan", WithSteps(Step("done", WithRun(noopRun))))
	require.NoError(t, err)
	host := &registryRoutingHost{fakeHost: newFakeHost(), workflows: map[string]*Workflow{builtinActorType(wf.baseType): wf}}
	svc := actor.NewService(host)
	child := newRoutedOrchestrator(t, wf, "child-1", svc)
	st := &instanceState{
		Workflow:    wf.name,
		Version:     1,
		Status:      StatusCompleted,
		CompletedAt: time.Now().Add(-3 * defaultRetention),
		Parent:      &parentRef{Workflow: "expired-parent", InstanceID: "parent-1", Step: "child"},
	}
	require.NoError(t, child.persist(t.Context(), st, time.Now()))
	require.Zero(t, host.ttls[key(builtinActorType(wf.baseType), "child-1")], "children have no TTL fallback")
	active, err := child.parentStillRunning(t.Context(), st.Parent)
	require.NoError(t, err)
	require.False(t, active, "the missing parent cannot need a future compensation")

	// The actual sweep must reclaim this child now that no parent remains to purge it recursively
	removed, err := wf.Service(svc).PurgeTerminated(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, removed, "the sweep skipped a permanently orphaned child")
	var remaining instanceState
	err = host.GetState(t.Context(), builtinActorType(wf.baseType), "child-1", &remaining)
	assert.ErrorIs(t, err, actor.ErrStateNotFound)
}

func TestPurgeRemovesRetainedWorkerAndUndoJobs(t *testing.T) {
	// Recreate a terminal compensated journal with retained jobs in all three actor families
	wf, err := New("purge-jobs", WithSteps(Step("charge", WithRun(noopRun), WithCompensate(noopCompensate))))
	require.NoError(t, err)
	host := newFakeHost()
	o := newTestOrchestrator(t, wf, host, "inst-1")
	st := &instanceState{
		Workflow:     wf.name,
		Version:      1,
		Status:       StatusCancelled,
		Compensation: CompensationCompleted,
		CompletedAt:  time.Now(),
		Steps:        []stepRecord{{Name: "charge", Kind: KindStep, Status: StepCompensated, Tasks: []taskRecord{{Index: 0, Done: true, Compensated: true, Comp: &compRecord{Done: true, Attempts: 1}}}}},
	}
	require.NoError(t, o.persist(t.Context(), st, time.Now()))
	retainedIDs := make([]string, 0, 3)
	for _, target := range []struct{ actorType, actorID, method string }{
		{builtinActorType(wf.baseType), "inst-1", methodDone},
		{builtinActorType(wf.workerType("")), workerActorID("inst-1", "charge", 0), methodRun},
		{builtinActorType(wf.undoType("")), workerActorID("inst-1", "charge", 0), methodCompensate},
	} {
		id, _, dispatchErr := host.Dispatch(t.Context(), target.actorType, target.actorID, target.method, nil, actor.JobProperties{})
		require.NoError(t, dispatchErr)
		host.deadLetter(id, "retained transport failure")
		retainedIDs = append(retainedIDs, id)
	}

	// Successful purge must remove every retained job before deleting the only journal that identifies its task actors
	result, err := o.purge(t.Context(), purgePayload{})
	require.NoError(t, err)
	require.Equal(t, purgeResult{Found: true}, result)
	for _, id := range retainedIDs {
		job, jobErr := host.GetJob(t.Context(), id)
		assert.ErrorIs(t, jobErr, actor.ErrJobNotFound, "purge left job %s for %s/%s", id, job.ActorType, job.ActorID)
	}
}

func TestPurgeUsesTheJournaledChildType(t *testing.T) {
	child, err := New("journaled-child", WithSteps(Step("work", WithRun(noopRun))))
	require.NoError(t, err)
	oldParent, err := New("changing-parent", WithVersion(1), WithSteps(Child("sub", WithDefinition(child))))
	require.NoError(t, err)
	newParent, err := New("changing-parent", WithVersion(2), WithSteps(Step("replacement", WithRun(noopRun))))
	require.NoError(t, err)

	// Persist a version-one parent and child while the serving parent definition no longer contains the child step
	host := &registryRoutingHost{
		fakeHost: newFakeHost(),
		workflows: map[string]*Workflow{
			builtinActorType(newParent.baseType): newParent,
			builtinActorType(child.baseType):     child,
		},
	}
	svc := actor.NewService(host)
	parentState := &instanceState{
		Workflow:     oldParent.name,
		Version:      1,
		Status:       StatusCompleted,
		Compensation: CompensationNone,
		CompletedAt:  time.Now(),
		Steps: []stepRecord{{
			Name:   "sub",
			Kind:   KindChild,
			Status: StepCompleted,
			Tasks: []taskRecord{{
				Index:     0,
				Done:      true,
				ChildID:   "child-1",
				ChildType: child.baseType,
			}},
		}},
	}
	parent := newRoutedOrchestrator(t, newParent, "parent-1", svc)
	require.NoError(t, parent.persist(t.Context(), parentState, time.Now()))
	childState := &instanceState{
		Workflow:     child.name,
		Version:      1,
		Status:       StatusCompleted,
		Compensation: CompensationNone,
		CompletedAt:  time.Now(),
		Parent:       &parentRef{Workflow: oldParent.name, InstanceID: "parent-1", Step: "sub"},
	}
	childOrchestrator := newRoutedOrchestrator(t, child, "child-1", svc)
	require.NoError(t, childOrchestrator.persist(t.Context(), childState, time.Now()))

	// Purging through version two must still remove the child named by the version-one journal
	require.NoError(t, newParent.Service(svc).Purge(t.Context(), "parent-1"))
	var remaining instanceState
	err = host.GetState(t.Context(), builtinActorType(child.baseType), "child-1", &remaining)
	assert.ErrorIs(t, err, actor.ErrStateNotFound)
}

type failingCleanupHost struct {
	*fakeHost

	failList bool
}

func (h *failingCleanupHost) ListJobs(ctx context.Context, actorType string, actorID string) ([]actor.JobInfo, error) {
	if h.failList {
		return nil, errors.New("injected job listing failure")
	}
	return h.fakeHost.ListJobs(ctx, actorType, actorID)
}

func TestTerminalCleanupFailureLeavesCancellationRetryable(t *testing.T) {
	host := &failingCleanupHost{fakeHost: newFakeHost()}
	wf, err := New("cleanup-retry", WithSteps(Step("effect", WithRun(noopRun), WithCompensate(noopCompensate))))
	require.NoError(t, err)
	o := newRoutedOrchestrator(t, wf, "instance", actor.NewService(host))
	require.NoError(t, o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}}))

	// A cleanup failure must leave the pre-cancellation journal durable so Francis can retry the same event
	host.failList = true
	err = o.Job(t.Context(), methodCancel, &payloadEnvelope{value: reasonPayload{Reason: "stop"}})
	require.Error(t, err)
	st := readJournal(t, host.fakeHost, wf, "instance")
	require.Equal(t, StatusRunning, st.Status)

	// Retrying after storage recovers publishes termination only after the queued work is gone
	host.failList = false
	require.NoError(t, o.Job(t.Context(), methodCancel, &payloadEnvelope{value: reasonPayload{Reason: "stop"}}))
	st = readJournal(t, host.fakeHost, wf, "instance")
	require.Equal(t, StatusCancelled, st.Status)
	jobs, err := host.ListJobs(t.Context(), builtinActorType(wf.workerType("")), workerActorID("instance", "effect", 0))
	require.NoError(t, err)
	require.Empty(t, jobs)
}

func TestCancelDoesNotLeaveQueuedForwardJob(t *testing.T) {
	host := newFakeHost()
	wf, err := New("cancel-queue", WithSteps(Step("a", WithRun(noopRun), WithCompensate(noopCompensate))))
	require.NoError(t, err)
	o := newTestOrchestrator(t, wf, host, "inst-1")
	err = o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}})
	require.NoError(t, err)
	err = o.Job(t.Context(), methodCancel, &payloadEnvelope{value: reasonPayload{Reason: "stop"}})
	require.NoError(t, err)
	st := readJournal(t, host, wf, "inst-1")
	require.Equal(t, StatusCancelled, st.Status)

	// Cancellation before execution must remove work that is still only queued
	jobs, err := host.ListJobs(t.Context(), builtinActorType(wf.workerType("")), workerActorID("inst-1", "a", 0))
	require.NoError(t, err)
	assert.Empty(t, jobs)
}

func TestOpenedTasksRetainEveryActorTypeNeededForCleanup(t *testing.T) {
	child, err := New("cleanup-child", WithSteps(Step("work", WithRun(noopRun))))
	require.NoError(t, err)
	wf, err := New("cleanup-types",
		WithCapability("gpu"),
		WithSteps(Parallel("work",
			Step("render", WithRun(noopRun), WithCompensate(noopCompensate), WithRequiredCapability("gpu")),
			Child("child", WithDefinition(child)),
		)),
	)
	require.NoError(t, err)
	st := startJournal(t, wf.def, time.Now())
	sr := st.step("work")
	require.NotNil(t, sr)
	require.Len(t, sr.Tasks, 2)

	require.Equal(t, wf.workerType("gpu"), sr.Tasks[0].WorkerType)
	require.Equal(t, wf.undoType("gpu"), sr.Tasks[0].UndoType)
	require.Equal(t, child.baseType, sr.Tasks[1].ChildType)
}

// purgeTrackingHost routes purge invocations to real orchestrators over itself, so a recursive purge reaches every level through the same instrumented host
type purgeTrackingHost struct {
	*fakeHost

	workflows map[string]*Workflow
	// reads counts journal reads per actor, which is what shows whether a child re-read its ancestry
	reads map[string]int
	// gateType, entered, and release hold purges of one actor type open, which is what shows whether they overlap
	gateType string
	entered  chan struct{}
	release  chan struct{}
}

func newPurgeTrackingHost(wfs ...*Workflow) *purgeTrackingHost {
	h := &purgeTrackingHost{
		fakeHost:  newFakeHost(),
		workflows: map[string]*Workflow{},
		reads:     map[string]int{},
	}
	for _, wf := range wfs {
		h.workflows[builtinActorType(wf.baseType)] = wf
	}
	return h
}

func (h *purgeTrackingHost) Invoke(ctx context.Context, actorType string, actorID string, method string, data any, opts ...actor.InvokeOption) (actor.Envelope, error) {
	if method != methodPurge {
		return h.fakeHost.Invoke(ctx, actorType, actorID, method, data, opts...)
	}

	// Hold the gated type's purges until the test releases them
	if h.gateType != "" && actorType == h.gateType {
		h.entered <- struct{}{}
		select {
		case <-h.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	o, ok := newOrchestrator(h.workflows[actorType], actorID, actor.NewService(h)).(*orchestrator)
	if !ok {
		return nil, errors.New("workflow factory did not return an orchestrator")
	}
	result, err := o.Invoke(ctx, method, &payloadEnvelope{value: data})
	return &fakeEnvelope{value: result}, err
}

func (h *purgeTrackingHost) GetState(ctx context.Context, actorType string, actorID string, dest any) error {
	h.mu.Lock()
	h.reads[key(actorType, actorID)]++
	h.mu.Unlock()
	return h.fakeHost.GetState(ctx, actorType, actorID, dest)
}

func (h *purgeTrackingHost) readsOf(wf *Workflow, instanceID string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.reads[key(builtinActorType(wf.baseType), instanceID)]
}

func (h *purgeTrackingHost) resetReads() {
	h.mu.Lock()
	defer h.mu.Unlock()
	clear(h.reads)
}

func (h *purgeTrackingHost) hasJournal(wf *Workflow, instanceID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.state[key(builtinActorType(wf.baseType), instanceID)]
	return ok
}

// persistTerminated writes a completed journal whose children are the given instances of child
func persistTerminated(t *testing.T, svc *actor.Service, wf *Workflow, instanceID string, parent *parentRef, child *Workflow, childIDs ...string) {
	t.Helper()

	st := &instanceState{
		Workflow:     wf.name,
		Version:      1,
		Status:       StatusCompleted,
		Compensation: CompensationNone,
		CompletedAt:  time.Now(),
		Parent:       parent,
	}
	if len(childIDs) > 0 {
		sr := stepRecord{Name: "children", Kind: KindForEach, Status: StepCompleted}
		for i, id := range childIDs {
			sr.Tasks = append(sr.Tasks, taskRecord{Index: i, Done: true, ChildID: id, ChildType: child.baseType})
		}
		st.Steps = []stepRecord{sr}
	}
	o := newRoutedOrchestrator(t, wf, instanceID, svc)
	require.NoError(t, o.persist(t.Context(), st, time.Now()))
}

func TestPurgeRemovesChildrenConcurrently(t *testing.T) {
	leaf, err := New("concurrent-leaf", WithSteps(Step("work", WithRun(noopRun))))
	require.NoError(t, err)
	root, err := New("concurrent-root", WithSteps(Step("plan", WithRun(noopRun)), ForEach("children", WithItemsFrom("plan"), WithChild(leaf))))
	require.NoError(t, err)

	// Every leaf purge is held open, so a purge that invokes its children one at a time never gets past the first
	const width = 4
	host := newPurgeTrackingHost(root, leaf)
	host.gateType = builtinActorType(leaf.baseType)
	host.entered = make(chan struct{}, width)
	host.release = make(chan struct{})
	svc := actor.NewService(host)
	childIDs := make([]string, width)
	for i := range width {
		childIDs[i] = workerActorID("root-1", "children", i)
		persistTerminated(t, svc, leaf, childIDs[i], &parentRef{Workflow: root.name, InstanceID: "root-1", Step: "children", Index: i}, nil)
	}
	persistTerminated(t, svc, root, "root-1", nil, leaf, childIDs...)

	done := make(chan error, 1)
	go func() {
		done <- root.Service(svc).Purge(t.Context(), "root-1")
	}()
	for range width {
		select {
		case <-host.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the parent did not purge its children concurrently")
		}
	}
	close(host.release)
	require.NoError(t, <-done)

	assert.False(t, host.hasJournal(root, "root-1"))
	for _, id := range childIDs {
		assert.False(t, host.hasJournal(leaf, id), "child %s was not purged", id)
	}
}

func TestPurgedChildrenDoNotReReadTheirAncestry(t *testing.T) {
	leaf, err := New("ancestry-leaf", WithSteps(Step("work", WithRun(noopRun))))
	require.NoError(t, err)
	mid, err := New("ancestry-mid", WithSteps(Step("plan", WithRun(noopRun)), ForEach("children", WithItemsFrom("plan"), WithChild(leaf))))
	require.NoError(t, err)
	root, err := New("ancestry-root", WithSteps(Child("sub", WithDefinition(mid))))
	require.NoError(t, err)

	// Build a terminated three-level tree, which is the shape where every leaf used to read both of its ancestors
	host := newPurgeTrackingHost(root, mid, leaf)
	svc := actor.NewService(host)
	leafIDs := []string{"leaf-0", "leaf-1", "leaf-2"}
	for i, id := range leafIDs {
		persistTerminated(t, svc, leaf, id, &parentRef{Workflow: mid.name, InstanceID: "mid-1", Step: "children", Index: i, Depth: 2}, nil)
	}
	persistTerminated(t, svc, mid, "mid-1", &parentRef{Workflow: root.name, InstanceID: "root-1", Step: "sub", Depth: 1}, leaf, leafIDs...)
	persistTerminated(t, svc, root, "root-1", nil, mid, "mid-1")

	// The setup's own persists read each committed journal to compute its history, so only reads made by the purge count
	host.resetReads()
	require.NoError(t, root.Service(svc).Purge(t.Context(), "root-1"))

	// Each journal is read once, by its own purge, because a parent's purge tells its children their ancestry is already settled
	assert.Equal(t, 1, host.readsOf(root, "root-1"))
	assert.Equal(t, 1, host.readsOf(mid, "mid-1"))
	assert.False(t, host.hasJournal(root, "root-1"))
	assert.False(t, host.hasJournal(mid, "mid-1"))
	for _, id := range leafIDs {
		assert.False(t, host.hasJournal(leaf, id), "leaf %s was not purged", id)
	}
}

func TestPurgeChecksAncestryUnlessItsOwnParentAsks(t *testing.T) {
	leaf, err := New("vouch-leaf", WithSteps(Step("work", WithRun(noopRun))))
	require.NoError(t, err)
	parent, err := New("vouch-parent", WithSteps(Child("sub", WithDefinition(leaf))))
	require.NoError(t, err)

	// A running parent can still reopen its completed child, so the child must be retained
	host := newPurgeTrackingHost(parent, leaf)
	svc := actor.NewService(host)
	running := newRoutedOrchestrator(t, parent, "parent-1", svc)
	require.NoError(t, running.persist(t.Context(), &instanceState{Workflow: parent.name, Version: 1, Status: StatusRunning}, time.Now()))
	persistTerminated(t, svc, leaf, "leaf-1", &parentRef{Workflow: parent.name, InstanceID: "parent-1", Step: "sub"}, nil)

	// A caller, or anything claiming to be a different parent, gets the full ancestry check
	for _, req := range []purgePayload{
		{},
		{ParentWorkflow: parent.name, ParentInstanceID: "someone-else"},
		{ParentWorkflow: "other-workflow", ParentInstanceID: "parent-1"},
	} {
		o := newRoutedOrchestrator(t, leaf, "leaf-1", svc)
		result, pErr := o.purge(t.Context(), req)
		require.NoError(t, pErr)
		assert.Equal(t, purgeResult{Found: true, Active: true}, result, "request %+v", req)
		assert.True(t, host.hasJournal(leaf, "leaf-1"))
	}
}

func TestRunDeadlineRecoversDeadLetteredForwardAndUndoWorkers(t *testing.T) {
	host := newFakeHost()
	wf, err := New("dead-worker-recovery", WithSteps(
		Step("first", WithRun(noopRun), WithCompensate(noopCompensate), WithMaxAttempts(2)),
		Step("second", WithRun(noopRun)),
	))
	require.NoError(t, err)

	// Start the instance and simulate the forward worker job dead-lettering while best-effort worker.JobFailed also failed
	o1 := newTestOrchestrator(t, wf, host, "inst-1")
	err = o1.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}})
	require.NoError(t, err)

	workerID := workerActorID("inst-1", "first", 0)
	runJobID := host.jobIDFor(builtinActorType(wf.workerType("")), workerID, methodRun)
	require.NotEmpty(t, runJobID)
	host.deadLetter(runJobID, "outage")

	// Activate a fresh orchestrator so unsavedDispatches is empty, and run the deadline recovery
	o2 := newTestOrchestrator(t, wf, host, "inst-1")
	err = o2.Alarm(t.Context(), alarmDeadline, &payloadEnvelope{value: deadlinePayload{Recurring: true}})
	require.NoError(t, err)

	st := readJournal(t, host, wf, "inst-1")
	assert.Equal(t, 2, st.step("first").Tasks[0].Attempts)

	// Complete attempt 2 of "first", then fail "second" so "first" enters compensation
	err = o2.Job(t.Context(), methodDone, &payloadEnvelope{value: reportPayload{Step: "first", Index: 0, Attempt: 2, Output: json.RawMessage(`"ok"`)}})
	require.NoError(t, err)
	err = o2.Job(t.Context(), methodDone, &payloadEnvelope{value: reportPayload{Step: "second", Index: 0, Attempt: 1, Error: "boom"}})
	require.NoError(t, err)

	st = readJournal(t, host, wf, "inst-1")
	require.Equal(t, StatusCompensating, st.Status)

	// Dead-letter the undo worker job without delivering methodCompensated, then verify runDeadline recovers compensation too
	undoJobID := host.jobIDFor(builtinActorType(wf.undoType("")), workerID, methodCompensate)
	require.NotEmpty(t, undoJobID)
	host.deadLetter(undoJobID, "undo outage")

	o3 := newTestOrchestrator(t, wf, host, "inst-1")
	err = o3.Alarm(t.Context(), alarmDeadline, &payloadEnvelope{value: deadlinePayload{Recurring: true}})
	require.NoError(t, err)

	st = readJournal(t, host, wf, "inst-1")
	require.NotNil(t, st.step("first").Tasks[0].Comp)
	assert.Equal(t, 2, st.step("first").Tasks[0].Comp.Attempts)
}

func TestCompletedSingleTaskStepIsNotRedispatchedAfterIdleEviction(t *testing.T) {
	host := &dispatchCountingHost{fakeHost: newFakeHost(), dispatchCalls: map[string]int{}}
	wf, err := New("long-step", WithSteps(
		Step("slow", WithRun(noopRun)),
		Step("next", WithRun(noopRun)),
	))
	require.NoError(t, err)

	svc := actor.NewService(host)
	o1 := newRoutedOrchestrator(t, wf, "inst-1", svc)
	err = o1.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1}})
	require.NoError(t, err)
	require.Equal(t, 1, host.dispatchCalls[methodRun])

	// Simulate the worker completing after >5m idle eviction before methodDone runs on a fresh orchestrator activation
	workerID := workerActorID("inst-1", "slow", 0)
	runJobID := host.jobIDFor(builtinActorType(wf.workerType("")), workerID, methodRun)
	require.NotEmpty(t, runJobID)
	host.completeJob(runJobID)

	o2 := newRoutedOrchestrator(t, wf, "inst-1", svc)
	err = o2.Alarm(t.Context(), alarmDeadline, &payloadEnvelope{value: deadlinePayload{Recurring: true}})
	require.NoError(t, err)

	assert.Equal(t, 1, host.dispatchCalls[methodRun], "completed worker attempt must not be dispatched a second time")
}

func TestOversizedJournalStripsPayloadsAndCancelsLiveChildren(t *testing.T) {
	host := newFakeHost()
	child, err := New("child-wf", WithSteps(WaitForEvent("park")))
	require.NoError(t, err)
	parent, err := New("parent-wf",
		WithMaxJournalSize(2048),
		WithSteps(
			Parallel("both",
				Child("kid", WithDefinition(child)),
				Step("big", WithRun(noopRun)),
			),
		),
	)
	require.NoError(t, err)

	o := newTestOrchestrator(t, parent, host, "p1")
	err = o.Job(t.Context(), methodStart, &payloadEnvelope{value: startPayload{Version: 1, Input: json.RawMessage(`"seed"`)}})
	require.NoError(t, err)

	bigOut := json.RawMessage(`"` + strings.Repeat("x", 3000) + `"`)
	err = o.Job(t.Context(), methodDone, &payloadEnvelope{value: reportPayload{Step: "both", Index: 1, Attempt: 1, Output: bigOut}})
	require.NoError(t, err)

	st := readJournal(t, host, parent, "p1")
	assert.Equal(t, StatusFailed, st.Status)
	assert.Empty(t, st.Input)
	assert.Empty(t, st.step("both").Tasks[1].Output)
	size, err := journalSize(&st)
	require.NoError(t, err)
	assert.LessOrEqual(t, size, 2048)

	kidID := childActorID("parent-wf", "p1", "both", 0)
	cancelJobID := host.jobIDFor(builtinActorType(child.baseType), kidID, methodCancel)
	assert.NotEmpty(t, cancelJobID, "live child workflow must receive a cancel job when parent fails oversized")
}
