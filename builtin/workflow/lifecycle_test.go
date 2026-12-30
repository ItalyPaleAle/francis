package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/actor"
	"github.com/italypaleale/francis/builtin/workflow"
)

// TestPurgeTerminatedSweepsPastRetention verifies the sweep removes terminated instances whose retention has elapsed and leaves the rest alone
func TestPurgeTerminatedSweepsPastRetention(t *testing.T) {
	// A terminated journal is written with a TTL of twice its retention, so each completed instance must be swept between one and two retentions after its own completion
	const (
		sweepRetention = 10 * time.Second
		sweepInstances = 3
	)

	wf, err := workflow.New("sweepable",
		// Keep failed instances for an hour so one can sit alongside the short-lived completed instances without expiring
		workflow.WithRetention(workflow.RetentionPolicy{
			Completed: sweepRetention,
			Failed:    time.Hour,
		}),
		// Give every concurrent instance its own execution slot so worker queueing does not serialize them
		workflow.WithConcurrency(sweepInstances+1),
		workflow.WithSteps(
			workflow.Step("done", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				var mode string
				dErr := tk.DecodeInput(&mode)
				if dErr != nil {
					return nil, errors.Join(actor.ErrJobPermanentFailure, dErr)
				}
				if mode == "keep" {
					return nil, errors.Join(actor.ErrJobPermanentFailure, errors.New("keep"))
				}
				return "ok", nil
			})),
		),
	)
	require.NoError(t, err)

	host := startHost(t, wf)
	svc := wf.Service(host.Service())

	// Terminate one failed instance up front so every sweep sees a terminated record whose retention has not elapsed
	keepID, _, err := svc.Start(t.Context(), "keep")
	require.NoError(t, err)
	awaitStatus(t, svc, keepID, workflow.StatusFailed)

	// Start the completing instances concurrently so the sweep covers multiple terminated journals
	type startResult struct {
		id  string
		err error
	}
	starts := make(chan startResult, sweepInstances)
	for range sweepInstances {
		go func() {
			id, _, sErr := svc.Start(t.Context(), nil)
			starts <- startResult{id: id, err: sErr}
		}()
	}
	ids := make([]string, sweepInstances)
	for i := range ids {
		res := <-starts
		require.NoError(t, res.err)
		require.NotEmpty(t, res.id)
		ids[i] = res.id
	}

	// Watch each instance independently so a slow completion cannot push an earlier one past its two-retention TTL backstop
	type completionResult struct {
		id     string
		status workflow.InstanceStatus
		err    error
	}
	completions := make(chan completionResult, len(ids))
	watchCtx, cancelWatchers := context.WithCancel(t.Context())
	defer cancelWatchers()
	for _, id := range ids {
		go func(instanceID string) {
			deadline := time.Now().Add(20 * time.Second)
			var last workflow.InstanceStatus
			for time.Now().Before(deadline) {
				status, gErr := svc.GetStatus(watchCtx, instanceID)
				if gErr == nil {
					last = status
					if status.Status == workflow.StatusCompleted {
						completions <- completionResult{id: instanceID, status: status}
						return
					}
				}
				select {
				case <-watchCtx.Done():
					return
				case <-time.After(50 * time.Millisecond):
				}
			}
			completions <- completionResult{
				id:  instanceID,
				err: fmt.Errorf("instance %s did not reach %q, last status was %q", instanceID, workflow.StatusCompleted, last.Status),
			}
		}(id)
	}

	// Schedule a sweep shortly after each observed completion crosses its retention window
	completed := 0
	sweepTimes := make([]time.Time, 0, len(ids))
	removed := 0
	for completed < len(ids) || len(sweepTimes) > 0 {
		var sweepDue <-chan time.Time
		if len(sweepTimes) > 0 {
			wait := max(time.Until(sweepTimes[0]), time.Duration(0))
			sweepDue = time.After(wait)
		}

		select {
		case result := <-completions:
			require.NoError(t, result.err)
			require.False(t, result.status.CompletedAt.IsZero(), "a completed instance records when it completed")
			sweepTimes = append(sweepTimes, result.status.CompletedAt.Add(sweepRetention+250*time.Millisecond))
			slices.SortFunc(sweepTimes, func(a time.Time, b time.Time) int { return a.Compare(b) })
			completed++
		case <-sweepDue:
			n, pErr := svc.PurgeTerminated(t.Context())
			require.NoError(t, pErr)
			removed += n
			sweepTimes = sweepTimes[1:]
		}
	}
	assert.Equal(t, sweepInstances, removed)

	// Confirm the expired instances are gone while the failed instance within its retention window remains
	for _, id := range ids {
		_, err = svc.GetStatus(t.Context(), id)
		require.ErrorIs(t, err, workflow.ErrInstanceNotFound)
	}
	page, err := svc.List(t.Context(), &workflow.ListOptions{Limit: 50})
	require.NoError(t, err)
	require.Len(t, page.Instances, 1)
	assert.Equal(t, keepID, page.Instances[0].InstanceID)

	// Sweeping again removes nothing while the remaining instance is still within retention
	removed, err = svc.PurgeTerminated(t.Context())
	require.NoError(t, err)
	assert.Zero(t, removed)
}

// TestRequiredCapabilityRunsOnACapableHost verifies a step that requires a capability runs on a host that advertises it
func TestRequiredCapabilityRunsOnACapableHost(t *testing.T) {
	var ran atomic.Bool

	wf, err := workflow.New("capable",
		workflow.WithCapability("gpu"),
		workflow.WithSteps(
			workflow.Step("encode",
				workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
					ran.Store(true)
					return "encoded", nil
				}),
				workflow.WithRequiredCapability("gpu"),
			),
		),
	)
	require.NoError(t, err)

	host := startHost(t, wf)
	svc := wf.Service(host.Service())

	id, _, err := svc.Start(t.Context(), nil)
	require.NoError(t, err)

	awaitStatus(t, svc, id, workflow.StatusCompleted)
	assert.True(t, ran.Load())
}

// TestCompensationRunsOnTheUndoQueueOfTheSameCapability verifies a step's compensation is routed to the undo queue of the capability the forward task had
func TestCompensationRunsOnTheUndoQueueOfTheSameCapability(t *testing.T) {
	var undone atomic.Bool

	wf, err := workflow.New("capable-undo",
		workflow.WithCapability("gpu"),
		workflow.WithSteps(
			workflow.Step("encode",
				workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
					return "encoded", nil
				}),
				workflow.WithCompensate(func(ctx context.Context, c workflow.Compensation) error {
					undone.Store(true)
					return nil
				}),
				workflow.WithRequiredCapability("gpu"),
			),
			workflow.Step("publish", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				return nil, errors.Join(actor.ErrJobPermanentFailure, errors.New("nope"))
			})),
		),
	)
	require.NoError(t, err)

	host := startHost(t, wf)
	svc := wf.Service(host.Service())

	id, _, err := svc.Start(t.Context(), nil)
	require.NoError(t, err)

	status := awaitStatus(t, svc, id, workflow.StatusFailed)
	assert.Equal(t, workflow.CompensationCompleted, status.Compensation)
	assert.True(t, undone.Load())
}

// TestCompensateOnFailure verifies a step whose effect may be partial is compensated even when it failed
func TestCompensateOnFailure(t *testing.T) {
	var undone atomic.Bool

	wf, err := workflow.New("partial-effect",
		workflow.WithSteps(
			workflow.Step("half-done",
				workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
					// The side effect landed before the failure, which is exactly the case the option exists for
					return nil, errors.Join(actor.ErrJobPermanentFailure, errors.New("failed after writing"))
				}),
				workflow.WithCompensate(func(ctx context.Context, c workflow.Compensation) error {
					undone.Store(true)
					return nil
				}),
				workflow.WithCompensateOnFailure(),
			),
		),
	)
	require.NoError(t, err)

	host := startHost(t, wf)
	svc := wf.Service(host.Service())

	id, _, err := svc.Start(t.Context(), nil)
	require.NoError(t, err)

	status := awaitStatus(t, svc, id, workflow.StatusFailed)
	assert.Equal(t, workflow.CompensationCompleted, status.Compensation)
	assert.True(t, undone.Load(), "a step that opted in is compensated even though it failed")
}

// TestAFailedStepIsNotCompensatedByDefault verifies the saga convention holds: a step that did not complete is taken not to have taken effect
func TestAFailedStepIsNotCompensatedByDefault(t *testing.T) {
	var undone atomic.Bool

	wf, err := workflow.New("saga-convention",
		workflow.WithSteps(
			workflow.Step("charge",
				workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
					return nil, errors.Join(actor.ErrJobPermanentFailure, errors.New("declined"))
				}),
				workflow.WithCompensate(func(ctx context.Context, c workflow.Compensation) error {
					undone.Store(true)
					return nil
				}),
			),
		),
	)
	require.NoError(t, err)

	host := startHost(t, wf)
	svc := wf.Service(host.Service())

	id, _, err := svc.Start(t.Context(), nil)
	require.NoError(t, err)

	status := awaitStatus(t, svc, id, workflow.StatusFailed)
	assert.Equal(t, workflow.CompensationNone, status.Compensation)
	assert.False(t, undone.Load(), "nothing was charged, so nothing is refunded")
}

// TestUnwindingACompletedChild verifies compensating a child step asks the child to undo itself, popping its own stack in reverse
func TestUnwindingACompletedChild(t *testing.T) {
	var (
		mu   sync.Mutex
		undo []string
	)

	record := func(name string) {
		mu.Lock()
		undo = append(undo, name)
		mu.Unlock()
	}

	child, err := workflow.New("child-with-undo",
		workflow.WithOutput("creds"),
		workflow.WithSteps(
			workflow.Step("cluster",
				workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
					return "cluster-1", nil
				}),
				workflow.WithCompensate(func(ctx context.Context, c workflow.Compensation) error {
					record("delete-cluster")
					return nil
				}),
			),
			workflow.Step("creds",
				workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
					return "creds-1", nil
				}),
				workflow.WithCompensate(func(ctx context.Context, c workflow.Compensation) error {
					record("revoke-creds")
					return nil
				}),
			),
		),
	)
	require.NoError(t, err)

	parent, err := workflow.New("parent-with-undo",
		workflow.WithSteps(
			workflow.Child("provision", workflow.WithDefinition(child)),
			workflow.Step("verify", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				return nil, errors.Join(actor.ErrJobPermanentFailure, errors.New("verification failed"))
			})),
		),
	)
	require.NoError(t, err)

	host := startHost(t, child, parent)
	parentSvc := parent.Service(host.Service())
	childSvc := child.Service(host.Service())

	id, _, err := parentSvc.Start(t.Context(), nil, workflow.WithInstanceID("tenant-2"))
	require.NoError(t, err)

	status := awaitStatus(t, parentSvc, id, workflow.StatusFailed)
	assert.Equal(t, workflow.CompensationCompleted, status.Compensation)

	// The child popped its own stack in reverse, which is the whole point of it having one
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"revoke-creds", "delete-cluster"}, undo)

	childID := stepView(t, status, "provision").ChildIDs[0]
	childStatus, err := childSvc.GetStatus(t.Context(), childID)
	require.NoError(t, err)
	assert.Equal(t, workflow.StatusCancelled, childStatus.Status)
	assert.Equal(t, workflow.CompensationCompleted, childStatus.Compensation)
}

// TestAFailingChildFailsTheParentTask verifies a child that terminates failed is a failure of the parent's task, which the parent's own step policy then decides what to make of
func TestAFailingChildFailsTheParentTask(t *testing.T) {
	child, err := workflow.New("failing-child",
		workflow.WithSteps(
			workflow.Step("boom", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				return nil, errors.Join(actor.ErrJobPermanentFailure, errors.New("child failed"))
			})),
		),
	)
	require.NoError(t, err)

	parent, err := workflow.New("parent-of-failing",
		workflow.WithSteps(
			workflow.Child("sub", workflow.WithDefinition(child)),
			workflow.Step("never", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				return "should not run", nil
			})),
		),
	)
	require.NoError(t, err)

	host := startHost(t, child, parent)
	svc := parent.Service(host.Service())

	id, _, err := svc.Start(t.Context(), nil)
	require.NoError(t, err)

	status := awaitStatus(t, svc, id, workflow.StatusFailed)
	assert.Equal(t, workflow.StepFailed, stepView(t, status, "sub").Status)
	assert.Equal(t, workflow.StepSkipped, stepView(t, status, "never").Status)
}

// TestFanOutOfChildren verifies one child instance is started per element of the upstream step's output, each getting its own item as its input
func TestFanOutOfChildren(t *testing.T) {
	child, err := workflow.New("shipment",
		workflow.WithSteps(
			workflow.Step("ship", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				var box string
				rErr := tk.DecodeInput(&box)
				if rErr != nil {
					return nil, errors.Join(actor.ErrJobPermanentFailure, rErr)
				}
				return "shipped-" + box, nil
			})),
		),
	)
	require.NoError(t, err)

	parent, err := workflow.New("order",
		workflow.WithConcurrency(4),
		workflow.WithSteps(
			workflow.Step("plan", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				return []string{"a", "b", "c"}, nil
			})),
			workflow.ForEach("ship",
				workflow.WithItemsFrom("plan"),
				workflow.WithChild(child),
				workflow.WithMaxParallel(2),
			),
			workflow.Step("collect", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				var results []string
				rErr := tk.DecodeOutput("ship", &results)
				if rErr != nil {
					return nil, errors.Join(actor.ErrJobPermanentFailure, rErr)
				}
				return results, nil
			})),
		),
	)
	require.NoError(t, err)

	host := startHost(t, child, parent)
	svc := parent.Service(host.Service())

	id, _, err := svc.Start(t.Context(), nil)
	require.NoError(t, err)

	status := awaitStatus(t, svc, id, workflow.StatusCompleted)
	ship := stepView(t, status, "ship")
	assert.Equal(t, 3, ship.Tasks)
	assert.Equal(t, 3, ship.Completed)
	assert.Len(t, ship.ChildIDs, 3)

	// Every child is locatable from the parent's journal, so they can be listed
	page, err := svc.List(t.Context(), &workflow.ListOptions{Limit: 50})
	require.NoError(t, err)
	assert.Len(t, page.Instances, 1, "the parent's own listing does not include its children, which have their own workflow name")
}

// TestDefinitionsAndForgetVersion verifies the registry records what has been deployed and refuses to forget a version that still has instances
func TestDefinitionsAndForgetVersion(t *testing.T) {
	wf, err := workflow.New("registered",
		workflow.WithVersion(7),
		workflow.WithSteps(
			workflow.Step("only", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				return "ok", nil
			})),
		),
	)
	require.NoError(t, err)

	host := startHost(t, wf)
	svc := wf.Service(host.Service())

	id, _, err := svc.Start(t.Context(), nil)
	require.NoError(t, err)
	awaitStatus(t, svc, id, workflow.StatusCompleted)

	defs, err := svc.Definitions(t.Context())
	require.NoError(t, err)
	require.Len(t, defs, 1)
	assert.Equal(t, 7, defs[0].Version)
	assert.NotEmpty(t, defs[0].Fingerprint)
	assert.False(t, defs[0].Conflicts)

	// Forgetting a version under a running instance would let a different graph claim its number
	err = svc.ForgetVersion(t.Context(), 7)
	require.ErrorIs(t, err, workflow.ErrVersionInUse)

	require.NoError(t, svc.Purge(t.Context(), id))
	require.NoError(t, svc.ForgetVersion(t.Context(), 7))

	defs, err = svc.Definitions(t.Context())
	require.NoError(t, err)
	require.Len(t, defs, 1)
	assert.Equal(t, 7, defs[0].Version)
	assert.False(t, defs[0].Conflicts, "resetting this host's own version installs its graph atomically")
}

// TestOutputSizeCapFailsTheAttemptPermanently verifies the cap is enforced on the worker, before the orchestrator ever has to serialize the value
func TestOutputSizeCapFailsTheAttemptPermanently(t *testing.T) {
	wf, err := workflow.New("bounded-output",
		workflow.WithMaxOutputSize(64),
		workflow.WithSteps(
			workflow.Step("big", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				return make([]int, 100), nil
			}), workflow.WithMaxAttempts(5)),
		),
	)
	require.NoError(t, err)

	host := startHost(t, wf)
	svc := wf.Service(host.Service())

	id, _, err := svc.Start(t.Context(), nil)
	require.NoError(t, err)

	status := awaitStatus(t, svc, id, workflow.StatusFailed)
	big := stepView(t, status, "big")
	assert.Contains(t, big.Error, "too large")

	// A value that cannot be stored fails the same way on every attempt, so the attempts are not spent on it
	assert.Equal(t, 1, big.Attempts)
}

// TestInputSizeCapIsEnforcedAtStart verifies the workflow input is capped where it is cheapest to refuse, since it is shipped in every task's payload
func TestInputSizeCapIsEnforcedAtStart(t *testing.T) {
	wf, err := workflow.New("bounded-input",
		workflow.WithMaxInputSize(32),
		workflow.WithSteps(
			workflow.Step("only", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				return nil, nil
			})),
		),
	)
	require.NoError(t, err)

	host := startHost(t, wf)
	svc := wf.Service(host.Service())

	_, _, err = svc.Start(t.Context(), make([]int, 100))
	require.ErrorIs(t, err, workflow.ErrInputTooLarge)
}

// TestPurgeRefusesAChildOfARunningParent verifies a child is never removed from under a parent that might still unwind it
func TestPurgeRefusesAChildOfARunningParent(t *testing.T) {
	child, err := workflow.New("purge-child",
		workflow.WithSteps(
			workflow.Step("quick", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				return "done", nil
			})),
		),
	)
	require.NoError(t, err)

	release := make(chan struct{})
	parent, err := workflow.New("purge-parent",
		workflow.WithSteps(
			workflow.Child("sub", workflow.WithDefinition(child)),
			// Holding the parent open keeps it running while the child has already terminated
			workflow.Step("hold", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				select {
				case <-release:
				case <-time.After(20 * time.Second):
				}
				return "held", nil
			})),
		),
	)
	require.NoError(t, err)

	host := startHost(t, child, parent)
	parentSvc := parent.Service(host.Service())
	childSvc := child.Service(host.Service())

	id, _, err := parentSvc.Start(t.Context(), nil, workflow.WithInstanceID("tenant-3"))
	require.NoError(t, err)

	// Wait for the child to terminate while its parent is still going
	var childID string
	require.Eventually(t, func() bool {
		status, sErr := parentSvc.GetStatus(t.Context(), id)
		if sErr != nil || len(status.Steps) == 0 {
			return false
		}

		sub := stepView(t, status, "sub")
		if len(sub.ChildIDs) == 0 {
			return false
		}
		childID = sub.ChildIDs[0]

		childStatus, cErr := childSvc.GetStatus(t.Context(), childID)
		return cErr == nil && childStatus.Status == workflow.StatusCompleted
	}, 20*time.Second, 50*time.Millisecond)

	// The child has terminated, but its parent has not, so the parent's own purge is what must reach it
	err = childSvc.Purge(t.Context(), childID)
	require.ErrorIs(t, err, workflow.ErrInstanceActive)

	close(release)
	awaitStatus(t, parentSvc, id, workflow.StatusCompleted)

	// Purging the parent removes the child with it
	require.NoError(t, parentSvc.Purge(t.Context(), id))

	_, err = childSvc.GetStatus(t.Context(), childID)
	require.ErrorIs(t, err, workflow.ErrInstanceNotFound)
}

// TestMaxDepthRefusesADeeperChain verifies a definition that references itself is stopped by the depth limit, and that the refusal reaches the parent as a failure rather than stalling it
func TestMaxDepthRefusesADeeperChain(t *testing.T) {
	var runs atomic.Int32

	// The leaf is what a deeper chain would reach, and it must never run
	leaf, err := workflow.New("depth-leaf",
		workflow.WithMaxDepth(1),
		workflow.WithSteps(
			workflow.Step("work", workflow.WithRun(func(ctx context.Context, tk workflow.Task) (any, error) {
				runs.Add(1)
				return "leaf", nil
			})),
		),
	)
	require.NoError(t, err)

	middle, err := workflow.New("depth-middle",
		workflow.WithMaxDepth(1),
		workflow.WithSteps(
			workflow.Child("leaf", workflow.WithDefinition(leaf)),
		),
	)
	require.NoError(t, err)

	root, err := workflow.New("depth-root",
		workflow.WithMaxDepth(1),
		workflow.WithSteps(
			workflow.Child("middle", workflow.WithDefinition(middle)),
		),
	)
	require.NoError(t, err)

	host := startHost(t, leaf, middle, root)
	rootSvc := root.Service(host.Service())
	middleSvc := middle.Service(host.Service())

	id, _, err := rootSvc.Start(t.Context(), nil, workflow.WithInstanceID("deep-1"))
	require.NoError(t, err)

	// The middle instance is at depth 1 and allowed, but the leaf it would start is at depth 2 and refused
	status := awaitStatus(t, rootSvc, id, workflow.StatusFailed)
	assert.Equal(t, workflow.StepFailed, stepView(t, status, "middle").Status)

	middleID := stepView(t, status, "middle").ChildIDs[0]
	middleStatus, err := middleSvc.GetStatus(t.Context(), middleID)
	require.NoError(t, err)
	assert.Equal(t, workflow.StatusFailed, middleStatus.Status)

	assert.Zero(t, runs.Load(), "the leaf beyond the depth limit must never run")
}
