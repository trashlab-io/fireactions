package server

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	githubv63 "github.com/google/go-github/v63/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type onDemandRunFixture struct {
	Run  *githubv63.WorkflowRun   `json:"run"`
	Jobs []*githubv63.WorkflowJob `json:"jobs"`
}

// fakeWorkflowRunsAPI answers run and job list calls like the GitHub API: a run
// is only returned for the status filter that matches its current status.
type fakeWorkflowRunsAPI struct {
	runs []*githubv63.WorkflowRun
	jobs map[int64][]*githubv63.WorkflowJob
	// hiddenRuns are runs that the status-filtered list leaves out. Only the
	// unfiltered list of recent runs returns them.
	hiddenRuns []*githubv63.WorkflowRun
	// recentListCall counts the unfiltered list calls.
	recentListCall int
	runListCall    map[string]int
	jobListCall    map[int64]int
	// orgRunners is the organization runner list; orgRunnersErr fails that call.
	orgRunners    []*githubv63.Runner
	orgRunnersErr error
	// jobByID answers job lookups; a missing ID fails the lookup.
	jobByID map[int64]*githubv63.WorkflowJob
}

func newFakeWorkflowRunsAPI(fixtures ...onDemandRunFixture) *fakeWorkflowRunsAPI {
	api := &fakeWorkflowRunsAPI{
		jobs:        make(map[int64][]*githubv63.WorkflowJob),
		runListCall: make(map[string]int),
		jobListCall: make(map[int64]int),
	}
	for _, fixture := range fixtures {
		api.runs = append(api.runs, fixture.Run)
		api.jobs[fixture.Run.GetID()] = fixture.Jobs
	}
	return api
}

func (a *fakeWorkflowRunsAPI) install(controller *onDemandController) {
	controller.installationIDs["test-org"] = 1
	controller.listRepositoriesFn = func(context.Context, int64) ([]*githubv63.Repository, error) {
		return []*githubv63.Repository{{
			Name:  githubv63.String("repo"),
			Owner: &githubv63.User{Login: githubv63.String("test-org")},
		}}, nil
	}
	controller.listWorkflowRunsFn = func(_ context.Context, _ int64, _, _, status string) ([]*githubv63.WorkflowRun, error) {
		a.runListCall[status]++
		var runs []*githubv63.WorkflowRun
		for _, run := range a.runs {
			if run.GetStatus() == status {
				runs = append(runs, run)
			}
		}
		return runs, nil
	}
	controller.listRecentWorkflowRunsFn = func(context.Context, int64, string, string) ([]*githubv63.WorkflowRun, error) {
		a.recentListCall++
		return append(append([]*githubv63.WorkflowRun{}, a.runs...), a.hiddenRuns...), nil
	}
	controller.listWorkflowJobsFn = func(_ context.Context, _ int64, _, _ string, runID int64) ([]*githubv63.WorkflowJob, error) {
		a.jobListCall[runID]++
		return a.jobs[runID], nil
	}
	controller.listOrgRunnersFn = func(context.Context, int64, string) ([]*githubv63.Runner, error) {
		return a.orgRunners, a.orgRunnersErr
	}
	controller.getWorkflowJobFn = func(_ context.Context, _ int64, _, _ string, jobID int64) (*githubv63.WorkflowJob, error) {
		if job, ok := a.jobByID[jobID]; ok {
			return job, nil
		}
		return nil, errors.New("not found")
	}
}

func loadOnDemandRunFixture(t *testing.T, name string) onDemandRunFixture {
	t.Helper()

	data, err := os.ReadFile(filepath.Join("testdata", "on_demand", name))
	require.NoError(t, err)

	var fixture onDemandRunFixture
	require.NoError(t, json.Unmarshal(data, &fixture))
	require.NotNil(t, fixture.Run)
	return fixture
}

func newOnDemandScanTestController(t *testing.T) (*onDemandController, *Pool) {
	t.Helper()

	server, _, _ := newOnDemandTestServer(t)
	pool := newTestPool(t, "fire-1x2", 2048, 1, NewCapacityManager(nil))
	server.pools[pool.config.Name] = pool
	return newOnDemandController(server), pool
}

func withOnDemandWorkflowRunStatuses(t *testing.T, statuses []string) {
	t.Helper()

	previous := onDemandWorkflowRunStatuses
	onDemandWorkflowRunStatuses = statuses
	t.Cleanup(func() { onDemandWorkflowRunStatuses = previous })
}

func TestOnDemandReconcileFindsQueuedJobInPendingRunReplay(t *testing.T) {
	for _, name := range []string{
		"run_41395664158_pending_queued_job.json",
		"run_41115104748_pending_queued_job.json",
	} {
		t.Run(name, func(t *testing.T) {
			fixture := loadOnDemandRunFixture(t, name)
			require.Equal(t, "pending", fixture.Run.GetStatus())
			require.Len(t, fixture.Jobs, 1)
			require.Equal(t, "queued", fixture.Jobs[0].GetStatus())

			t.Run("previous statuses miss the job", func(t *testing.T) {
				withOnDemandWorkflowRunStatuses(t, []string{"queued", "in_progress"})
				controller, pool := newOnDemandScanTestController(t)
				api := newFakeWorkflowRunsAPI(fixture)
				api.install(controller)
				// The scan of that time had no unfiltered list of recent runs.
				controller.listRecentWorkflowRunsFn = noRecentWorkflowRuns

				require.NoError(t, controller.reconcileOnce(context.Background()))
				assert.Equal(t, 0, pool.GetDesiredReplicas())
				assert.Zero(t, api.jobListCall[fixture.Run.GetID()])
			})

			t.Run("current statuses find the job", func(t *testing.T) {
				controller, pool := newOnDemandScanTestController(t)
				api := newFakeWorkflowRunsAPI(fixture)
				api.install(controller)

				require.NoError(t, controller.reconcileOnce(context.Background()))
				assert.Equal(t, 1, pool.GetDesiredReplicas())
				assert.Equal(t, 1, api.jobListCall[fixture.Run.GetID()])
			})
		})
	}
}

func TestOnDemandReconcileScansEveryRunStatusOnce(t *testing.T) {
	controller, _ := newOnDemandScanTestController(t)
	api := newFakeWorkflowRunsAPI()
	api.install(controller)

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, map[string]int{"queued": 1, "in_progress": 1, "pending": 1, "waiting": 1}, api.runListCall)
}

func TestOnDemandReconcileIgnoresJobsBlockedInPendingOrWaitingRuns(t *testing.T) {
	controller, pool := newOnDemandScanTestController(t)
	api := newFakeWorkflowRunsAPI(
		onDemandRunFixture{
			// A run held by a concurrency group: its jobs are pending, not queued.
			Run: &githubv63.WorkflowRun{ID: githubv63.Int64(1), Status: githubv63.String("pending")},
			Jobs: []*githubv63.WorkflowJob{{
				ID: githubv63.Int64(11), Status: githubv63.String("pending"), Labels: []string{"fire-1x2"},
			}},
		},
		onDemandRunFixture{
			// A run waiting for environment approval: the gated job waits and a
			// sibling job that does not need approval is already queued.
			Run: &githubv63.WorkflowRun{ID: githubv63.Int64(2), Status: githubv63.String("waiting")},
			Jobs: []*githubv63.WorkflowJob{
				{ID: githubv63.Int64(21), Status: githubv63.String("waiting"), Labels: []string{"fire-1x2"}},
				{ID: githubv63.Int64(22), Status: githubv63.String("queued"), Labels: []string{"fire-1x2"}},
				{ID: githubv63.Int64(23), Status: githubv63.String("completed"), Labels: []string{"fire-1x2"}},
				{ID: githubv63.Int64(24), Status: githubv63.String("queued"), Labels: []string{"ubuntu-latest"}},
			},
		},
	)
	api.install(controller)

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, pool.GetDesiredReplicas(), "only the queued job with a pool label creates demand")
}

func TestOnDemandReconcileDropsJobInWaitingRunAssignedToAnotherHost(t *testing.T) {
	controller, pool := newOnDemandScanTestController(t)
	api := newFakeWorkflowRunsAPI(onDemandRunFixture{
		Run: &githubv63.WorkflowRun{ID: githubv63.Int64(3), Status: githubv63.String("waiting")},
		Jobs: []*githubv63.WorkflowJob{{
			ID:         githubv63.Int64(31),
			Status:     githubv63.String("in_progress"),
			Labels:     []string{"fire-1x2"},
			RunnerID:   githubv63.Int64(777),
			RunnerName: githubv63.String("fire-1x2-other-host"),
		}},
	})
	api.install(controller)

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 0, pool.GetDesiredReplicas())
}

func TestOnDemandReconcileListsJobsOnceWhenRunAppearsUnderTwoStatuses(t *testing.T) {
	controller, pool := newOnDemandScanTestController(t)
	run := &githubv63.WorkflowRun{ID: githubv63.Int64(4), Status: githubv63.String("pending")}
	api := newFakeWorkflowRunsAPI(onDemandRunFixture{
		Run: run,
		Jobs: []*githubv63.WorkflowJob{{
			ID: githubv63.Int64(41), Status: githubv63.String("queued"), Labels: []string{"fire-1x2"},
		}},
	})
	api.install(controller)
	listRuns := controller.listWorkflowRunsFn
	controller.listWorkflowRunsFn = func(ctx context.Context, installationID int64, owner, repo, status string) ([]*githubv63.WorkflowRun, error) {
		// The run moves from queued to pending between the two list calls.
		if status == "queued" {
			api.runListCall[status]++
			return []*githubv63.WorkflowRun{run}, nil
		}
		return listRuns(ctx, installationID, owner, repo, status)
	}

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, api.jobListCall[run.GetID()])
	assert.Equal(t, 1, pool.GetDesiredReplicas())
}

func TestOnDemandReconcileFindsQueuedJobInRunMissingFromStatusList(t *testing.T) {
	controller, pool := newOnDemandScanTestController(t)
	api := newFakeWorkflowRunsAPI(onDemandRunFixture{
		Run: &githubv63.WorkflowRun{ID: githubv63.Int64(1), Status: githubv63.String("completed")},
		Jobs: []*githubv63.WorkflowJob{{
			ID: githubv63.Int64(11), Status: githubv63.String("completed"), Labels: []string{"fire-1x2"},
		}},
	})
	// GitHub left this queued run out of the queued list, as it did for
	// merged-PR notification runs that waited up to 75 minutes.
	hidden := &githubv63.WorkflowRun{ID: githubv63.Int64(2), Status: githubv63.String("queued")}
	api.hiddenRuns = []*githubv63.WorkflowRun{hidden}
	api.jobs[2] = []*githubv63.WorkflowJob{{
		ID: githubv63.Int64(21), Status: githubv63.String("queued"), Labels: []string{"fire-1x2"},
	}}
	api.install(controller)

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, api.recentListCall)
	assert.Equal(t, 1, pool.GetDesiredReplicas(), "the hidden run's queued job creates demand")
	assert.Equal(t, 1, api.jobListCall[2])
	assert.Zero(t, api.jobListCall[1], "completed recent runs are not scanned")
}

func TestOnDemandReconcileListsJobsOnceWhenRunIsInStatusAndRecentLists(t *testing.T) {
	controller, pool := newOnDemandScanTestController(t)
	api := newFakeWorkflowRunsAPI(onDemandRunFixture{
		Run: &githubv63.WorkflowRun{ID: githubv63.Int64(3), Status: githubv63.String("queued")},
		Jobs: []*githubv63.WorkflowJob{{
			ID: githubv63.Int64(31), Status: githubv63.String("queued"), Labels: []string{"fire-1x2"},
		}},
	})
	api.install(controller)

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, api.jobListCall[3])
	assert.Equal(t, 1, pool.GetDesiredReplicas())
}

func TestOnDemandReconcileFailsScanWhenRecentRunListFails(t *testing.T) {
	controller, _ := newOnDemandScanTestController(t)
	api := newFakeWorkflowRunsAPI()
	api.install(controller)
	controller.listRecentWorkflowRunsFn = func(context.Context, int64, string, string) ([]*githubv63.WorkflowRun, error) {
		return nil, errors.New("boom")
	}

	assert.ErrorContains(t, controller.reconcileOnce(context.Background()), "listing recent workflow runs")
}

func TestOnDemandReconcileSkipsRunWhoseJobListFails(t *testing.T) {
	controller, pool := newOnDemandScanTestController(t)
	api := newFakeWorkflowRunsAPI(
		onDemandRunFixture{
			Run: &githubv63.WorkflowRun{ID: githubv63.Int64(1), Status: githubv63.String("queued")},
		},
		onDemandRunFixture{
			Run: &githubv63.WorkflowRun{ID: githubv63.Int64(2), Status: githubv63.String("queued")},
			Jobs: []*githubv63.WorkflowJob{{
				ID: githubv63.Int64(21), Status: githubv63.String("queued"), Labels: []string{"fire-1x2"},
			}},
		},
	)
	api.install(controller)
	listJobs := controller.listWorkflowJobsFn
	controller.listWorkflowJobsFn = func(ctx context.Context, id int64, owner, repo string, runID int64) ([]*githubv63.WorkflowJob, error) {
		if runID == 1 {
			return nil, errors.New("giving up after 6 attempt(s)")
		}
		return listJobs(ctx, id, owner, repo, runID)
	}

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, pool.GetDesiredReplicas(), "the other run's queued job still creates demand")
}

func TestOnDemandReconcileStopsScanOnRateLimitFromJobList(t *testing.T) {
	controller, _ := newOnDemandScanTestController(t)
	api := newFakeWorkflowRunsAPI(onDemandRunFixture{
		Run: &githubv63.WorkflowRun{ID: githubv63.Int64(1), Status: githubv63.String("queued")},
	})
	api.install(controller)
	controller.listWorkflowJobsFn = func(context.Context, int64, string, string, int64) ([]*githubv63.WorkflowJob, error) {
		return nil, &githubv63.RateLimitError{Message: "rate limited"}
	}

	assert.Error(t, controller.reconcileOnce(context.Background()))
}

// twoQueuedRunsAPI has two queued runs, each with one queued fire-1x2 job.
func twoQueuedRunsAPI() *fakeWorkflowRunsAPI {
	return newFakeWorkflowRunsAPI(
		onDemandRunFixture{
			Run: &githubv63.WorkflowRun{ID: githubv63.Int64(1), Status: githubv63.String("queued")},
			Jobs: []*githubv63.WorkflowJob{{
				ID: githubv63.Int64(11), Status: githubv63.String("queued"), Labels: []string{"fire-1x2"},
			}},
		},
		onDemandRunFixture{
			Run: &githubv63.WorkflowRun{ID: githubv63.Int64(2), Status: githubv63.String("queued")},
			Jobs: []*githubv63.WorkflowJob{{
				ID: githubv63.Int64(21), Status: githubv63.String("queued"), Labels: []string{"fire-1x2"},
			}},
		},
	)
}

func TestOnDemandReconcileAppliesQueuedJobDemandBeforeScanEnds(t *testing.T) {
	controller, pool := newOnDemandScanTestController(t)
	api := twoQueuedRunsAPI()
	api.install(controller)
	listJobs := controller.listWorkflowJobsFn
	desiredWhenListingRun2 := -1
	controller.listWorkflowJobsFn = func(ctx context.Context, id int64, owner, repo string, runID int64) ([]*githubv63.WorkflowJob, error) {
		if runID == 2 {
			desiredWhenListingRun2 = pool.GetDesiredReplicas()
		}
		return listJobs(ctx, id, owner, repo, runID)
	}

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, desiredWhenListingRun2, "run 1's queued job has a VM target before the scan lists run 2")
	assert.Equal(t, 2, pool.GetDesiredReplicas())
	assert.Equal(t, 1, api.jobListCall[1])
	assert.Equal(t, 1, api.jobListCall[2])
}

func TestOnDemandReconcileKeepsEarlyDemandWhenScanStopsOnRateLimit(t *testing.T) {
	controller, pool := newOnDemandScanTestController(t)
	api := twoQueuedRunsAPI()
	api.install(controller)
	listJobs := controller.listWorkflowJobsFn
	controller.listWorkflowJobsFn = func(ctx context.Context, id int64, owner, repo string, runID int64) ([]*githubv63.WorkflowJob, error) {
		if runID == 2 {
			return nil, &githubv63.RateLimitError{Message: "rate limited"}
		}
		return listJobs(ctx, id, owner, repo, runID)
	}

	assert.Error(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 1, pool.GetDesiredReplicas(), "a queued job found before the error keeps its demand, as from a queued webhook")
}

func TestOnDemandReconcileDoesNotApplyEarlyDemandForRecentlyCompletedJob(t *testing.T) {
	controller, pool := newOnDemandScanTestController(t)
	api := twoQueuedRunsAPI()
	api.install(controller)
	// A completed webhook arrived for job 11 after GitHub built the job list.
	controller.removeJob(11)
	listJobs := controller.listWorkflowJobsFn
	desiredWhenListingRun2 := -1
	controller.listWorkflowJobsFn = func(ctx context.Context, id int64, owner, repo string, runID int64) ([]*githubv63.WorkflowJob, error) {
		if runID == 2 {
			desiredWhenListingRun2 = pool.GetDesiredReplicas()
		}
		return listJobs(ctx, id, owner, repo, runID)
	}

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 0, desiredWhenListingRun2)
	assert.Equal(t, 1, pool.GetDesiredReplicas(), "only job 21 has demand")
}

func TestOnDemandReconcileAppliesInProgressJobsOnlyAtScanEnd(t *testing.T) {
	controller, pool := newOnDemandScanTestController(t)
	api := newFakeWorkflowRunsAPI(
		onDemandRunFixture{
			Run: &githubv63.WorkflowRun{ID: githubv63.Int64(1), Status: githubv63.String("in_progress")},
			Jobs: []*githubv63.WorkflowJob{{
				ID: githubv63.Int64(11), Status: githubv63.String("in_progress"), Labels: []string{"fire-1x2"},
				RunnerID: githubv63.Int64(5), RunnerName: githubv63.String("fire-1x2-local"),
			}},
		},
		onDemandRunFixture{
			Run: &githubv63.WorkflowRun{ID: githubv63.Int64(2), Status: githubv63.String("in_progress")},
		},
	)
	api.install(controller)
	listJobs := controller.listWorkflowJobsFn
	desiredWhenListingRun2 := -1
	controller.listWorkflowJobsFn = func(ctx context.Context, id int64, owner, repo string, runID int64) ([]*githubv63.WorkflowJob, error) {
		if runID == 2 {
			desiredWhenListingRun2 = pool.GetDesiredReplicas()
		}
		return listJobs(ctx, id, owner, repo, runID)
	}

	require.NoError(t, controller.reconcileOnce(context.Background()))
	assert.Equal(t, 0, desiredWhenListingRun2, "running jobs already have a runner")
}
