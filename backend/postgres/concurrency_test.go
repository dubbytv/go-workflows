package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cschleiden/go-workflows/backend"
	"github.com/cschleiden/go-workflows/backend/history"
	"github.com/cschleiden/go-workflows/core"
	"github.com/cschleiden/go-workflows/workflow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// Regression test for #489 (fixed in this fork): concurrent
// CreateWorkflowInstance calls with the same instance_id and different
// execution_ids must result in exactly one active instance, not two --
// per the issue's own suggested regression test. This cannot be proven by
// a sequential test (the existing CreateWorkflowInstance_SameInstanceIDErrors
// test in backend/test/backendtest.go only exercises one call completing
// before the next starts); it requires two transactions genuinely
// interleaved, which only a real concurrent test against a real Postgres
// instance can produce.
func TestPostgresBackend_ConcurrentCreateWorkflowInstance_OnlyOneSucceeds(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	require.NoError(t, err)
	defer adminDB.Close()

	dbName := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = adminDB.Exec("CREATE DATABASE " + dbName)
	require.NoError(t, err)
	defer func() {
		_, _ = adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)")
	}()

	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName, WithBackendOptions(backend.WithStickyTimeout(0)))
	defer b.Close()

	instanceID := uuid.NewString()
	const concurrency = 20

	var wg sync.WaitGroup
	errs := make([]error, concurrency)
	// A barrier so every goroutine issues its CreateWorkflowInstance call
	// as close to simultaneously as possible, maximizing the chance of
	// genuinely interleaved transactions rather than accidentally
	// serialized ones.
	start := make(chan struct{})

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = b.CreateWorkflowInstance(
				context.Background(),
				core.NewWorkflowInstance(instanceID, uuid.NewString()),
				history.NewHistoryEvent(1, time.Now(), history.EventType_WorkflowExecutionStarted, &history.ExecutionStartedAttributes{
					Queue: workflow.QueueDefault,
				}),
			)
		}(i)
	}
	close(start)
	wg.Wait()

	succeeded, alreadyExists, other := 0, 0, 0
	for _, err := range errs {
		switch err {
		case nil:
			succeeded++
		case backend.ErrInstanceAlreadyExists:
			alreadyExists++
		default:
			other++
			t.Logf("unexpected error: %v", err)
		}
	}

	require.Equal(t, 1, succeeded, "exactly one concurrent CreateWorkflowInstance call should succeed")
	require.Equal(t, concurrency-1, alreadyExists, "every other call should get ErrInstanceAlreadyExists")
	require.Zero(t, other, "no call should fail with any other error")

	// Confirm the database itself agrees: exactly one active row for this
	// instance_id, not just that the API returned the right errors.
	db, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=%s sslmode=disable", testUser, testPassword, dbName))
	require.NoError(t, err)
	defer db.Close()

	var activeCount int
	err = db.QueryRow("SELECT COUNT(*) FROM instances WHERE instance_id = $1 AND state = $2", instanceID, core.WorkflowInstanceStateActive).Scan(&activeCount)
	require.NoError(t, err)
	require.Equal(t, 1, activeCount, "exactly one active instance row should exist for this instance_id")
}
