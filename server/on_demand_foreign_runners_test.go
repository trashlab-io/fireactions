package server

import (
	"context"
	"errors"
	"testing"
	"time"

	githubv63 "github.com/google/go-github/v63/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func queuedRunFixture(runID int64, jobIDs ...int64) onDemandRunFixture {
	fixture := onDemandRunFixture{
		Run: &githubv63.WorkflowRun{ID: githubv63.Int64(runID), Status: githubv63.String("queued")},
	}
	for _, jobID := range jobIDs {
		fixture.Jobs = append(fixture.Jobs, &githubv63.WorkflowJob{
			ID:     githubv63.Int64(jobID),
			Status: githubv63.String("queued"),
			Labels: []string{"fire-1x2"},
		})
	}
	return fixture
}

func orgRunner(id int64, name string, busy bool, labels ...string) *githubv63.Runner {
	runner := &githubv63.Runner{
		ID:     githubv63.Int64(id),
		Name:   githubv63.String(name),
		Status: githubv63.String("online"),
		Busy:   githubv63.Bool(busy),
	}
	for _, label := range labels {
		runner.Labels = append(runner.Labels, &githubv63.RunnerLabels{Name: githubv63.String(label)})
	}
	return runner
}

func newForeignRunnerTestController(t *testing.T, api *fakeWorkflowRunsAPI) (*onDemandController, *Pool, *time.Time) {
	t.Helper()

	controller, pool := newOnDemandScanTestController(t)
	api.install(controller)
	now := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	controller.nowFn = func() time.Time { return now }
	return controller, pool, &now
}

func TestOnDemandIdleRunnerOfAnotherHostCoversQueuedJob(t *testing.T) {
	api := newFakeWorkflowRunsAPI(queuedRunFixture(1, 11, 12))
	api.orgRunners = []*githubv63.Runner{
		orgRunner(901, "fire-1x2-other-host-idle", false, "self-hosted", "fireactions", "fire-1x2"),
	}
	controller, pool, _ := newForeignRunnerTestController(t, api)

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, pool.GetDesiredReplicas(), "the idle runner of the other host takes one of the two queued jobs")
}

func TestOnDemandIgnoresBusyOtherPoolAndLocalRunners(t *testing.T) {
	api := newFakeWorkflowRunsAPI(queuedRunFixture(1, 11, 12))
	api.orgRunners = []*githubv63.Runner{
		orgRunner(901, "fire-1x2-other-host-busy", true, "self-hosted", "fireactions", "fire-1x2"),
		orgRunner(902, "fire-4x8-other-host-idle", false, "self-hosted", "fireactions", "fire-4x8"),
		orgRunner(903, "namespace-runner", false, "namespace-profile-build"),
		orgRunner(904, "fire-1x2-local", false, "self-hosted", "fireactions", "fire-1x2"),
	}
	controller, pool, _ := newForeignRunnerTestController(t, api)
	pool.machinesMu.Lock()
	pool.machines["fire-1x2-local"] = &Machine{Name: "fire-1x2-local", RunnerID: 904, Pool: pool.config.Name}
	pool.machinesMu.Unlock()

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 2, pool.GetDesiredReplicas(), "busy runners, runners of other pools and local runners cover no job")
}

func TestOnDemandStopsCountingRunnerThatStaysIdle(t *testing.T) {
	api := newFakeWorkflowRunsAPI(queuedRunFixture(1, 11))
	api.orgRunners = []*githubv63.Runner{
		orgRunner(901, "fire-1x2-other-host-stuck", false, "self-hosted", "fireactions", "fire-1x2"),
	}
	controller, pool, now := newForeignRunnerTestController(t, api)

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 0, pool.GetDesiredReplicas())

	*now = now.Add(onDemandForeignIdleRunnerGrace)
	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 0, pool.GetDesiredReplicas(), "the runner is still inside the grace window")

	*now = now.Add(time.Second)
	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, pool.GetDesiredReplicas(), "a runner idle past the grace window no longer covers the job")
}

func TestOnDemandRunnerSeenBusyAgainStartsANewGraceWindow(t *testing.T) {
	api := newFakeWorkflowRunsAPI(queuedRunFixture(1, 11))
	idle := orgRunner(901, "fire-1x2-other-host", false, "self-hosted", "fireactions", "fire-1x2")
	api.orgRunners = []*githubv63.Runner{idle}
	controller, pool, now := newForeignRunnerTestController(t, api)

	require.NoError(t, controller.reconcileOnce(context.Background()))
	idle.Busy = githubv63.Bool(true)
	*now = now.Add(time.Minute)
	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, pool.GetDesiredReplicas())

	idle.Busy = githubv63.Bool(false)
	*now = now.Add(onDemandForeignIdleRunnerGrace)
	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 0, pool.GetDesiredReplicas(), "the idle time restarts when the runner was busy in between")
}

func TestOnDemandRunnerListFailureCountsEveryQueuedJob(t *testing.T) {
	api := newFakeWorkflowRunsAPI(queuedRunFixture(1, 11, 12))
	api.orgRunners = []*githubv63.Runner{
		orgRunner(901, "fire-1x2-other-host-idle", false, "self-hosted", "fireactions", "fire-1x2"),
	}
	api.orgRunnersErr = errors.New("403 Resource not accessible by integration")
	controller, pool, _ := newForeignRunnerTestController(t, api)

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 2, pool.GetDesiredReplicas())
}

func TestOnDemandIdleRunnersDoNotCoverRunningJobs(t *testing.T) {
	fixture := queuedRunFixture(1, 11)
	fixture.Run.Status = githubv63.String("in_progress")
	fixture.Jobs = append(fixture.Jobs, &githubv63.WorkflowJob{
		ID:         githubv63.Int64(12),
		Status:     githubv63.String("in_progress"),
		Labels:     []string{"fire-1x2"},
		RunnerID:   githubv63.Int64(904),
		RunnerName: githubv63.String("fire-1x2-local"),
	})
	api := newFakeWorkflowRunsAPI(fixture)
	api.orgRunners = []*githubv63.Runner{
		orgRunner(901, "fire-1x2-other-host-a", false, "self-hosted", "fireactions", "fire-1x2"),
		orgRunner(902, "fire-1x2-other-host-b", false, "self-hosted", "fireactions", "fire-1x2"),
	}
	controller, pool, _ := newForeignRunnerTestController(t, api)
	pool.machinesMu.Lock()
	pool.machines["fire-1x2-local"] = &Machine{Name: "fire-1x2-local", RunnerID: 904, Pool: pool.config.Name}
	pool.machinesMu.Unlock()

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, pool.GetDesiredReplicas(), "the local running job keeps its VM; the queued job is covered")
}

func TestPoolDemandReplicasKeepsExistingLocalVMs(t *testing.T) {
	demand := poolDemandEntry{count: 3, covered: 2}
	assert.Equal(t, 1, demand.replicas(0), "covered jobs start no new VM")
	assert.Equal(t, 2, demand.replicas(2), "local VMs are not removed while a job may still need them")
	assert.Equal(t, 3, demand.replicas(5), "the target never exceeds the job count")
	assert.Equal(t, 0, poolDemandEntry{}.replicas(4))
}

func TestOnDemandOwnStartingRunnerIsNotForeign(t *testing.T) {
	api := newFakeWorkflowRunsAPI(queuedRunFixture(1, 11, 12))
	api.orgRunners = []*githubv63.Runner{
		// Registered by this host through its JIT config; the VM is still booting.
		orgRunner(905, "fire-1x2-local-booting", false, "self-hosted", "fireactions", "fire-1x2"),
	}
	controller, pool, _ := newForeignRunnerTestController(t, api)
	pool.markStartingRunner("fire-1x2-local-booting")

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 2, pool.GetDesiredReplicas(), "this host's own booting runner covers no job")

	pool.unmarkStartingRunner("fire-1x2-local-booting")
	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, pool.GetDesiredReplicas())
}
