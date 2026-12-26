package server

import (
	"context"
	"testing"
	"time"

	githubv63 "github.com/google/go-github/v63/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func localRunningRunFixture(runID, jobID int64, runnerName string) onDemandRunFixture {
	return onDemandRunFixture{
		Run: &githubv63.WorkflowRun{ID: githubv63.Int64(runID), Status: githubv63.String("in_progress")},
		Jobs: []*githubv63.WorkflowJob{{
			ID:         githubv63.Int64(jobID),
			Status:     githubv63.String("in_progress"),
			Labels:     []string{"fire-1x2"},
			RunnerName: githubv63.String(runnerName),
		}},
	}
}

func addLocalMachine(pool *Pool, name string) {
	pool.machinesMu.Lock()
	pool.machines[name] = &Machine{Name: name, Pool: pool.config.Name}
	pool.machinesMu.Unlock()
}

func removeLocalMachine(pool *Pool, name string) {
	pool.machinesMu.Lock()
	delete(pool.machines, name)
	pool.machinesMu.Unlock()
}

func TestOnDemandExitOfLocalVMEndsItsJobDemand(t *testing.T) {
	api := newFakeWorkflowRunsAPI(localRunningRunFixture(1, 11, "fire-1x2-local"))
	controller, pool, now := newForeignRunnerTestController(t, api)
	addLocalMachine(pool, "fire-1x2-local")

	require.NoError(t, controller.reconcileOnce(context.Background()))
	require.Equal(t, 1, pool.GetDesiredReplicas())

	// The job finishes and the ephemeral VM exits. Before the fix the job kept
	// demand until the next scan and the pool started a replacement VM.
	removeLocalMachine(pool, "fire-1x2-local")
	*now = now.Add(10 * time.Second)
	controller.handleMachineExit(pool.config.Name, "fire-1x2-local")
	assert.Equal(t, 0, pool.GetDesiredReplicas())

	// A scan that read the job before it finished cannot bring the demand back.
	*now = now.Add(time.Minute)
	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 0, pool.GetDesiredReplicas())
}

func TestOnDemandUnlinkedExitHoldsUntilAScanStartsAfterIt(t *testing.T) {
	api := newFakeWorkflowRunsAPI(queuedRunFixture(1, 11, 12))
	controller, pool, now := newForeignRunnerTestController(t, api)

	require.NoError(t, controller.reconcileOnce(context.Background()))
	require.Equal(t, 2, pool.GetDesiredReplicas())

	// A VM took job 11 between scans, ran it and exited.
	*now = now.Add(30 * time.Second)
	controller.handleMachineExit(pool.config.Name, "fire-1x2-fast")
	assert.Equal(t, 1, pool.GetDesiredReplicas(), "one counted job is done")

	// A scan that started before the exit still lists both jobs as queued.
	listRuns := controller.listWorkflowRunsFn
	controller.listWorkflowRunsFn = func(ctx context.Context, id int64, owner, repo, status string) ([]*githubv63.WorkflowRun, error) {
		*now = now.Add(time.Second)
		return listRuns(ctx, id, owner, repo, status)
	}
	exitedAt := *now
	*now = exitedAt.Add(-5 * time.Second)
	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, pool.GetDesiredReplicas(), "a scan that began before the exit keeps the hold")

	// The next scan begins after the exit and lists only job 12.
	api.jobs[1] = api.jobs[1][1:]
	api.jobByID = map[int64]*githubv63.WorkflowJob{11: {ID: githubv63.Int64(11), Status: githubv63.String("completed")}}
	*now = exitedAt.Add(time.Minute)
	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, pool.GetDesiredReplicas())
	controller.mu.Lock()
	assert.Empty(t, controller.unattributedExits)
	controller.mu.Unlock()
}

func TestOnDemandMissingJobLookup(t *testing.T) {
	for _, tc := range []struct {
		name     string
		lookedUp *githubv63.WorkflowJob
		want     int
	}{
		{name: "completed job ends demand at once", lookedUp: &githubv63.WorkflowJob{ID: githubv63.Int64(11), Status: githubv63.String("completed")}, want: 0},
		{name: "still queued job keeps demand", lookedUp: &githubv63.WorkflowJob{ID: githubv63.Int64(11), Status: githubv63.String("queued"), Labels: []string{"fire-1x2"}}, want: 1},
		{name: "job running on another host drops demand", lookedUp: &githubv63.WorkflowJob{
			ID: githubv63.Int64(11), Status: githubv63.String("in_progress"), Labels: []string{"fire-1x2"},
			RunnerID: githubv63.Int64(77), RunnerName: githubv63.String("fire-1x2-other"),
		}, want: 0},
		{name: "failed lookup keeps the grace", lookedUp: nil, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := newFakeWorkflowRunsAPI(queuedRunFixture(1, 11))
			controller, pool, now := newForeignRunnerTestController(t, api)
			require.NoError(t, controller.reconcileOnce(context.Background()))
			require.Equal(t, 1, pool.GetDesiredReplicas())

			api.jobs[1] = nil
			if tc.lookedUp != nil {
				api.jobByID = map[int64]*githubv63.WorkflowJob{11: tc.lookedUp}
			}
			*now = now.Add(time.Minute)
			require.NoError(t, controller.reconcileOnce(context.Background()))
			assert.Equal(t, tc.want, pool.GetDesiredReplicas())
		})
	}
}

func TestOnDemandMissingJobLookupIsBounded(t *testing.T) {
	ids := make([]int64, 0, onDemandMaxMissingJobLookups+10)
	for i := range onDemandMaxMissingJobLookups + 10 {
		ids = append(ids, int64(100+i))
	}
	api := newFakeWorkflowRunsAPI(queuedRunFixture(1, ids...))
	controller, _, now := newForeignRunnerTestController(t, api)
	require.NoError(t, controller.reconcileOnce(context.Background()))

	lookups := 0
	controller.getWorkflowJobFn = func(context.Context, int64, string, string, int64) (*githubv63.WorkflowJob, error) {
		lookups++
		return &githubv63.WorkflowJob{Status: githubv63.String("completed")}, nil
	}
	api.jobs[1] = nil
	*now = now.Add(time.Minute)
	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, onDemandMaxMissingJobLookups, lookups)
}

func TestPoolCallsExitHookOnlyForVMsThatExitOnTheirOwn(t *testing.T) {
	pool := newTestPool(t, "fire-1x2", 2048, 1, NewCapacityManager(nil))
	exited := make(chan string, 2)
	pool.onMachineExit = func(_, runnerName string) { exited <- runnerName }

	natural := newFakeMachineRuntime()
	pool.trackMachine(&Machine{Name: "natural", Pool: pool.config.Name, waitFunc: natural.wait, stopFunc: natural.stop})
	scaledDown := newFakeMachineRuntime()
	pool.trackMachine(&Machine{Name: "scaled-down", Pool: pool.config.Name, waitFunc: scaledDown.wait, stopFunc: scaledDown.stop})

	pool.machinesMu.Lock()
	pool.machines["scaled-down"].stopping = true
	pool.machinesMu.Unlock()
	require.NoError(t, scaledDown.stop())
	require.NoError(t, natural.stop())

	select {
	case name := <-exited:
		assert.Equal(t, "natural", name)
	case <-time.After(time.Second):
		t.Fatal("exit hook was not called for the VM that exited on its own")
	}
	require.Eventually(t, func() bool { return pool.GetCurrentSize() == 0 }, time.Second, 10*time.Millisecond)
	select {
	case name := <-exited:
		t.Fatalf("exit hook was called for %s, which scale down stopped", name)
	case <-time.After(100 * time.Millisecond):
	}
}
