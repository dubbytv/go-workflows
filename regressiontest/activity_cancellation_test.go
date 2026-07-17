// Regression test for #468 (fixed in this fork): a long-running activity's
// context should observe cancellation when its parent workflow instance is
// canceled, not just when the worker process itself shuts down. Uses the
// real worker/client stack end to end (backend/sqlite's in-memory backend),
// not a unit test of ExtendActivityTask in isolation, since the actual bug
// is about what an activity function's own ctx.Done() observes -- that can
// only be proven by really running one.
package regressiontest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cschleiden/go-workflows/backend"
	"github.com/cschleiden/go-workflows/backend/sqlite"
	"github.com/cschleiden/go-workflows/client"
	"github.com/cschleiden/go-workflows/worker"
	"github.com/cschleiden/go-workflows/workflow"
	"github.com/google/uuid"
)

var observedCancellation atomic.Bool

func LongRunningActivity(ctx context.Context) error {
	select {
	case <-ctx.Done():
		observedCancellation.Store(true)
		return ctx.Err()
	case <-time.After(30 * time.Second):
		return nil
	}
}

func CancellableWorkflow(ctx workflow.Context) error {
	_, err := workflow.ExecuteActivity[any](ctx, workflow.DefaultActivityOptions, LongRunningActivity).Get(ctx)
	return err
}

func TestActivityContext_ObservesInstanceCancellation(t *testing.T) {
	observedCancellation.Store(false)

	b := sqlite.NewInMemoryBackend(sqlite.WithBackendOptions(
		backend.WithStickyTimeout(0),
	))
	defer func() {
		_ = b.Close()
	}()

	// A short heartbeat interval so the fix (piggybacked on
	// ExtendActivityTask) actually fires quickly enough for a test, rather
	// than the library's own 25s default.
	w := worker.New(b, &worker.Options{
		WorkflowWorkerOptions: worker.WorkflowWorkerOptions{
			WorkflowPollers:           worker.DefaultOptions.WorkflowPollers,
			WorkflowPollingInterval:   worker.DefaultOptions.WorkflowPollingInterval,
			WorkflowHeartbeatInterval: worker.DefaultOptions.WorkflowHeartbeatInterval,
			WorkflowExecutorCacheSize: worker.DefaultOptions.WorkflowExecutorCacheSize,
		},
		ActivityWorkerOptions: worker.ActivityWorkerOptions{
			ActivityPollers:           worker.DefaultOptions.ActivityPollers,
			ActivityPollingInterval:   worker.DefaultOptions.ActivityPollingInterval,
			ActivityHeartbeatInterval: 200 * time.Millisecond,
		},
	})

	if err := w.RegisterWorkflow(CancellableWorkflow); err != nil {
		t.Fatalf("registering workflow: %v", err)
	}
	if err := w.RegisterActivity(LongRunningActivity); err != nil {
		t.Fatalf("registering activity: %v", err)
	}

	ctx, cancelWorker := context.WithCancel(context.Background())
	defer cancelWorker()
	if err := w.Start(ctx); err != nil {
		t.Fatalf("starting worker: %v", err)
	}

	c := client.New(b)
	instance, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
		InstanceID: uuid.NewString(),
	}, CancellableWorkflow)
	if err != nil {
		t.Fatalf("starting workflow instance: %v", err)
	}

	// Give the worker a moment to actually dispatch the activity and enter
	// its select{} before canceling -- otherwise this test might cancel
	// before the activity is even running, proving nothing.
	time.Sleep(300 * time.Millisecond)

	if err := c.CancelWorkflowInstance(ctx, instance); err != nil {
		t.Fatalf("canceling workflow instance: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if observedCancellation.Load() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if !observedCancellation.Load() {
		t.Fatal("LongRunningActivity's own ctx.Done() never fired after the parent instance was canceled -- #468 regression")
	}

	if _, err := client.GetWorkflowResult[any](ctx, c, instance, 10*time.Second); err == nil {
		t.Fatal("expected the workflow instance to finish with a cancellation-related error")
	} else if !errors.Is(err, context.Canceled) && !errors.Is(err, workflow.Canceled) {
		t.Logf("workflow finished with error %v (not context.Canceled/workflow.Canceled, but that's the workflow's own error type, not this test's actual regression check)", err)
	}
}
