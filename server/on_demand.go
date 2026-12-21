package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"

	githubv63 "github.com/google/go-github/v63/github"
	"github.com/rs/zerolog"
)

const (
	onDemandReconcileInterval  = 2 * time.Minute
	onDemandRepositoryCacheTTL = 15 * time.Minute
	onDemandMissingJobGrace    = 2 * onDemandReconcileInterval
	onDemandCompletedJobWindow = 2 * onDemandReconcileInterval
	// A runner started by another host covers a queued job only while it has been
	// idle for less than this window. Healthy runners take a queued job within
	// seconds, so a runner that stays idle longer is treated as broken, and the
	// queued job creates demand on this host again.
	onDemandForeignIdleRunnerGrace = 2 * onDemandReconcileInterval
	// onDemandMaxMissingJobLookups bounds the GitHub calls one scan makes to
	// check jobs that left the scan.
	onDemandMaxMissingJobLookups = 50
)

// onDemandWorkflowRunStatuses lists the run statuses scanned for queued jobs.
// GitHub can keep a run pending or waiting while one of its jobs is already
// queued, so scanning only queued and in-progress runs misses that job.
// The per-job status and pool checks still decide which jobs create demand.
var onDemandWorkflowRunStatuses = []string{"queued", "in_progress", "pending", "waiting"}

type repositoryCacheEntry struct {
	repositories []*githubv63.Repository
	expiresAt    time.Time
}

type jobDemandEntry struct {
	organization string
	poolName     string
	runner       demandRunnerMetadata
	// queued is true while no runner has taken the job. Only queued jobs can be
	// covered by an idle runner of another host.
	queued bool
	// localRunner is the name of the runner on this host that runs the job.
	// When that VM exits, the job is done and its demand ends at once.
	localRunner string
	// owner and repo locate the job for a status lookup when it leaves the scan.
	owner      string
	repo       string
	lastSeenAt time.Time
}

type poolDemandEntry struct {
	count int
	// covered is the number of queued jobs that idle runners of other hosts can
	// take. This host does not start new VMs for them.
	covered int
	// exited is the number of VMs of this host that exited after a job since the
	// last scan, for jobs the scan did not link to them. Each exit means one
	// counted job is done.
	exited  int
	runners []demandRunnerMetadata
}

type onDemandController struct {
	server        *Server
	logger        *zerolog.Logger
	webhookSecret []byte
	pollInterval  time.Duration

	mu              sync.Mutex
	jobs            map[int64]*jobDemandEntry
	completedJobs   map[int64]time.Time
	installationIDs map[string]int64
	repositoryCache map[int64]repositoryCacheEntry
	// foreignIdleRunners maps a pool name to the idle runners of other hosts with
	// that pool label, by runner ID, with the time this host first saw each idle.
	foreignIdleRunners map[string]map[int64]time.Time
	// unattributedExits maps a pool name to the exit times of VMs of this host
	// that ran a job the scan had not linked to them.
	unattributedExits map[string][]time.Time
	nowFn             func() time.Time

	listRepositoriesFn func(context.Context, int64) ([]*githubv63.Repository, error)
	listWorkflowRunsFn func(context.Context, int64, string, string, string) ([]*githubv63.WorkflowRun, error)
	// listRecentWorkflowRunsFn lists the newest runs of a repository without a status filter.
	listRecentWorkflowRunsFn func(context.Context, int64, string, string) ([]*githubv63.WorkflowRun, error)
	listWorkflowJobsFn       func(context.Context, int64, string, string, int64) ([]*githubv63.WorkflowJob, error)
	listOrgRunnersFn         func(context.Context, int64, string) ([]*githubv63.Runner, error)
	getWorkflowJobFn         func(context.Context, int64, string, string, int64) (*githubv63.WorkflowJob, error)
}

func newOnDemandController(server *Server) *onDemandController {
	logger := server.logger.With().Str("component", "on-demand").Logger()
	controller := &onDemandController{
		server:             server,
		logger:             &logger,
		webhookSecret:      []byte(server.config.GitHub.WebhookSecret),
		pollInterval:       onDemandReconcileInterval,
		jobs:               make(map[int64]*jobDemandEntry),
		completedJobs:      make(map[int64]time.Time),
		installationIDs:    make(map[string]int64),
		repositoryCache:    make(map[int64]repositoryCacheEntry),
		foreignIdleRunners: make(map[string]map[int64]time.Time),
		unattributedExits:  make(map[string][]time.Time),
		nowFn:              time.Now,
	}
	controller.listRepositoriesFn = controller.listRepositories
	controller.listWorkflowRunsFn = controller.listWorkflowRuns
	controller.listRecentWorkflowRunsFn = controller.listRecentWorkflowRuns
	controller.listWorkflowJobsFn = controller.listWorkflowJobs
	controller.listOrgRunnersFn = controller.listOrganizationRunners
	controller.getWorkflowJobFn = controller.getWorkflowJob
	return controller
}

func (c *onDemandController) Initialize(ctx context.Context) error {
	pools := c.server.snapshotPools()
	for _, pool := range pools {
		metricOnDemandJobsActive.WithLabelValues(pool.config.Name, pool.config.Runner.Organization).Set(0)
		metricOnDemandJobsCoveredElsewhere.WithLabelValues(pool.config.Name, pool.config.Runner.Organization).Set(0)

		if _, ok := c.installationIDs[pool.config.Runner.Organization]; ok {
			continue
		}

		installation, _, err := c.server.github.Apps.FindOrganizationInstallation(ctx, pool.config.Runner.Organization)
		if err != nil {
			return fmt.Errorf("finding GitHub installation for organization %q: %w", pool.config.Runner.Organization, err)
		}

		c.installationIDs[pool.config.Runner.Organization] = installation.GetID()
	}

	return nil
}

func (c *onDemandController) Run(ctx context.Context) {
	go func() {
		for {
			delay := c.reconcile(ctx)
			// Wait after the scan finishes so slow scans cannot trigger back-to-back polling.
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
}

func (c *onDemandController) HandleGitHubWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	payload, err := githubv63.ValidatePayload(r, c.webhookSecret)
	if err != nil {
		metricOnDemandWebhookEvents.WithLabelValues("unknown", "invalid_signature").Inc()
		c.logger.Warn().Err(err).Msg("Rejected GitHub webhook with invalid signature")
		http.Error(w, "invalid webhook signature", http.StatusUnauthorized)
		return
	}

	webhookType := githubv63.WebHookType(r)
	if webhookType != "workflow_job" {
		metricOnDemandWebhookEvents.WithLabelValues(webhookType, "ignored").Inc()
		w.WriteHeader(http.StatusAccepted)
		return
	}

	event, err := githubv63.ParseWebHook(webhookType, payload)
	if err != nil {
		metricOnDemandWebhookEvents.WithLabelValues(webhookType, "parse_error").Inc()
		c.logger.Error().Err(err).Msg("Failed to parse GitHub workflow_job webhook")
		http.Error(w, "invalid webhook payload", http.StatusBadRequest)
		return
	}

	workflowJobEvent, ok := event.(*githubv63.WorkflowJobEvent)
	if !ok {
		metricOnDemandWebhookEvents.WithLabelValues(webhookType, "parse_error").Inc()
		http.Error(w, "invalid workflow_job payload", http.StatusBadRequest)
		return
	}

	if err := c.processWorkflowJobEvent(workflowJobEvent); err != nil {
		metricOnDemandWebhookEvents.WithLabelValues(workflowJobEvent.GetAction(), "error").Inc()
		c.logger.Error().Err(err).Msg("Failed to process GitHub workflow_job webhook")
		http.Error(w, "failed to process webhook", http.StatusInternalServerError)
		return
	}

	metricOnDemandWebhookEvents.WithLabelValues(workflowJobEvent.GetAction(), "accepted").Inc()
	w.WriteHeader(http.StatusAccepted)
}

func (c *onDemandController) processWorkflowJobEvent(event *githubv63.WorkflowJobEvent) error {
	if event == nil || event.WorkflowJob == nil {
		return nil
	}

	jobID := event.WorkflowJob.GetID()
	if jobID == 0 {
		return nil
	}

	switch event.GetAction() {
	case "queued", "in_progress":
		organization := c.organizationFromEvent(event)
		poolName, matchResult := c.matchPool(organization, event.WorkflowJob.Labels)
		if matchResult != "matched" {
			c.logger.Info().
				Int64("job_id", jobID).
				Str("organization", organization).
				Str("result", matchResult).
				Strs("labels", event.WorkflowJob.Labels).
				Msg("Ignoring workflow job for on-demand scaling")
			return nil
		}

		if event.GetAction() == "in_progress" && c.workflowJobAssignedToAnotherHost(event.WorkflowJob) {
			c.logger.Info().
				Int64("job_id", jobID).
				Int64("runner_id", event.WorkflowJob.GetRunnerID()).
				Str("runner_name", event.WorkflowJob.GetRunnerName()).
				Str("pool", poolName).
				Str("organization", organization).
				Msg("Dropping workflow job demand assigned to another host")
			c.dropJob(jobID)
			return nil
		}

		c.logger.Info().
			Int64("job_id", jobID).
			Str("pool", poolName).
			Str("organization", organization).
			Str("action", event.GetAction()).
			Msg("Matched workflow job to pool")
		c.upsertJob(jobID, &jobDemandEntry{
			organization: organization,
			poolName:     poolName,
			queued:       event.GetAction() == "queued",
			owner:        event.GetRepo().GetOwner().GetLogin(),
			repo:         event.GetRepo().GetName(),
			runner: demandRunnerMetadataFromWorkflowJob(
				poolName,
				jobID,
				event.WorkflowJob.GetWorkflowName(),
				event.WorkflowJob.GetName(),
			),
		})
	case "completed":
		c.removeJob(jobID)
	default:
		return nil
	}

	return nil
}

func (c *onDemandController) reconcile(ctx context.Context) time.Duration {
	if err := c.reconcileOnce(ctx); err != nil {
		metricOnDemandReconciliations.WithLabelValues("error").Inc()
		var rateLimit *githubv63.RateLimitError
		if errors.As(err, &rateLimit) {
			delay := max(c.pollInterval, rateLimit.Rate.Reset.Sub(c.now())+time.Second)
			c.logger.Warn().Err(err).Dur("retry_after", delay).
				Msg("GitHub API quota exhausted; delaying on-demand reconciliation")
			return delay
		}
		c.logger.Error().Err(err).Msg("On-demand reconciliation failed")
		return c.pollInterval
	}

	metricOnDemandReconciliations.WithLabelValues("success").Inc()
	return c.pollInterval
}

// isGitHubQuotaError reports whether err is a GitHub primary or secondary
// rate limit. The scan stops on these, so the controller can wait for the
// quota to reset instead of spending more calls.
func isGitHubQuotaError(err error) bool {
	var rateLimit *githubv63.RateLimitError
	var abuse *githubv63.AbuseRateLimitError
	return errors.As(err, &rateLimit) || errors.As(err, &abuse)
}

func (c *onDemandController) reconcileOnce(ctx context.Context) error {
	scanStartedAt := c.now()
	reconciledJobs := make(map[int64]*jobDemandEntry)
	assignedElsewhere := make(map[int64]struct{})
	// A run can change status between list calls and appear in two lists.
	scannedRuns := make(map[int64]struct{})
	newQueued := make(map[int64]*jobDemandEntry)

	for organization, installationID := range c.installationIDs {
		repositories, err := c.cachedRepositories(ctx, installationID)
		if err != nil {
			return fmt.Errorf("listing repositories for organization %q: %w", organization, err)
		}

		for _, repository := range repositories {
			owner := repository.GetOwner().GetLogin()
			name := repository.GetName()

			var runs []*githubv63.WorkflowRun
			for _, status := range onDemandWorkflowRunStatuses {
				statusRuns, err := c.listWorkflowRunsFn(ctx, installationID, owner, name, status)
				if err != nil {
					return fmt.Errorf("listing workflow runs for %s/%s status %q: %w", owner, name, status, err)
				}
				runs = append(runs, statusRuns...)
			}

			// The status filter can leave out a run that is not done. Such a
			// run's jobs created no demand until a spare runner took them,
			// sometimes after more than an hour. The newest runs, listed
			// without a filter, catch these runs.
			recentRuns, err := c.listRecentWorkflowRunsFn(ctx, installationID, owner, name)
			if err != nil {
				return fmt.Errorf("listing recent workflow runs for %s/%s: %w", owner, name, err)
			}
			for _, run := range recentRuns {
				if run.GetStatus() != "completed" {
					runs = append(runs, run)
				}
			}

			for _, run := range runs {
				if _, ok := scannedRuns[run.GetID()]; ok {
					continue
				}
				scannedRuns[run.GetID()] = struct{}{}

				jobs, err := c.listWorkflowJobsFn(ctx, installationID, owner, name, run.GetID())
				if err != nil {
					if isGitHubQuotaError(err) || ctx.Err() != nil {
						return fmt.Errorf("listing workflow jobs for %s/%s run %d: %w", owner, name, run.GetID(), err)
					}
					// One run whose job list keeps failing must not stop the
					// whole scan. On 2026-12-04 GitHub failed the job list of
					// a few runs for about an hour, every scan stopped at
					// them, and no queued job of any run got a VM. Jobs of the
					// skipped run that this host already counts stay under
					// the missing-job lookup.
					c.logger.Warn().Err(err).Int64("run_id", run.GetID()).
						Str("repository", owner+"/"+name).
						Msg("Listing workflow jobs failed; skipping the run in this scan")
					metricOnDemandSkippedRuns.Inc()
					continue
				}

				for _, job := range jobs {
					if job == nil || job.GetID() == 0 {
						continue
					}
					if job.GetStatus() != "queued" && job.GetStatus() != "in_progress" {
						continue
					}

					poolName, matchResult := c.matchPool(organization, job.Labels)
					if matchResult != "matched" {
						continue
					}

					entry, ownership := c.demandEntryForJob(organization, owner, name, poolName, job)
					decision := "keep"
					if entry == nil {
						decision = "drop"
						assignedElsewhere[job.GetID()] = struct{}{}
					}

					c.logger.Info().
						Int64("run_id", run.GetID()).
						Str("run_status", run.GetStatus()).
						Int64("job_id", job.GetID()).
						Int64("runner_id", job.GetRunnerID()).
						Str("runner_name", job.GetRunnerName()).
						Str("repository", owner+"/"+name).
						Str("organization", organization).
						Str("pool", poolName).
						Str("status", job.GetStatus()).
						Str("runner_ownership", ownership).
						Str("decision", decision).
						Str("workflow_name", job.GetWorkflowName()).
						Str("job_name", job.GetName()).
						Strs("labels", job.Labels).
						Msg("Reconciled workflow job demand")

					if entry != nil {
						reconciledJobs[job.GetID()] = entry
						if entry.queued {
							newQueued[job.GetID()] = entry
						}
					}
				}
				// Start VMs for this run's new queued jobs now, as a queued
				// webhook would, instead of after the rest of the scan. The
				// hosts get no webhooks, and a scan lists the jobs of every
				// open run one call at a time, so it takes about 30 s. The
				// merge at the end of the scan still settles all demand.
				c.addQueuedJobs(newQueued)
				clear(newQueued)
			}
		}
	}

	foreignIdle := make(map[string][]int64)
	for organization, installationID := range c.installationIDs {
		runners, err := c.listOrgRunnersFn(ctx, installationID, organization)
		if err != nil {
			// Without the runner list this host counts every queued job, as before.
			c.logger.Warn().Err(err).Str("organization", organization).
				Msg("Listing organization runners failed; idle runners of other hosts are not counted")
			continue
		}
		for poolName, ids := range c.foreignIdleRunnersByPool(organization, runners) {
			foreignIdle[poolName] = append(foreignIdle[poolName], ids...)
		}
	}

	completed := c.lookupMissingJobs(ctx, reconciledJobs, assignedElsewhere)

	c.mergeScan(reconciledJobs, assignedElsewhere, completed, foreignIdle, scanStartedAt, c.now())
	return nil
}

// demandEntryForJob returns the demand entry of a queued or in-progress job
// that matches a pool, and its runner ownership. It returns nil when another
// host runs the job.
func (c *onDemandController) demandEntryForJob(organization, owner, repo, poolName string, job *githubv63.WorkflowJob) (*jobDemandEntry, string) {
	ownership := "queued"
	localRunner := ""
	if job.GetStatus() == "in_progress" {
		ownership = c.workflowJobRunnerOwnership(job)
		switch ownership {
		case "other":
			return nil, ownership
		case "local":
			localRunner = job.GetRunnerName()
		}
	}

	return &jobDemandEntry{
		organization: organization,
		poolName:     poolName,
		queued:       job.GetStatus() == "queued",
		localRunner:  localRunner,
		owner:        owner,
		repo:         repo,
		runner: demandRunnerMetadataFromWorkflowJob(
			poolName,
			job.GetID(),
			job.GetWorkflowName(),
			job.GetName(),
		),
	}, ownership
}

// lookupMissingJobs reads, by ID, the tracked jobs that this scan did not list.
// A job leaves the scan when it finishes or is cancelled; without the lookup its
// demand stayed for onDemandMissingJobGrace, and the host started VMs for jobs
// that were already done. A job that GitHub still reports as queued or in
// progress goes back into the scan result. A failed lookup keeps the grace.
// It returns the IDs of jobs that GitHub reports as completed.
func (c *onDemandController) lookupMissingJobs(ctx context.Context, reconciledJobs map[int64]*jobDemandEntry, assignedElsewhere map[int64]struct{}) map[int64]struct{} {
	type missingJob struct {
		id    int64
		entry jobDemandEntry
	}

	c.mu.Lock()
	missing := make([]missingJob, 0)
	for jobID, entry := range c.jobs {
		if entry == nil || entry.owner == "" || entry.repo == "" {
			continue
		}
		if _, ok := reconciledJobs[jobID]; ok {
			continue
		}
		if _, ok := assignedElsewhere[jobID]; ok {
			continue
		}
		missing = append(missing, missingJob{id: jobID, entry: *entry})
	}
	c.mu.Unlock()
	sort.Slice(missing, func(i, j int) bool { return missing[i].id < missing[j].id })
	if len(missing) > onDemandMaxMissingJobLookups {
		missing = missing[:onDemandMaxMissingJobLookups]
	}

	completed := make(map[int64]struct{})
	for _, item := range missing {
		installationID, ok := c.installationIDs[item.entry.organization]
		if !ok {
			continue
		}
		job, err := c.getWorkflowJobFn(ctx, installationID, item.entry.owner, item.entry.repo, item.id)
		if err != nil || job == nil {
			c.logger.Warn().Err(err).Int64("job_id", item.id).
				Msg("Looking up missing workflow job failed; keeping its demand within the grace window")
			continue
		}

		switch job.GetStatus() {
		case "queued", "in_progress":
			entry, _ := c.demandEntryForJob(item.entry.organization, item.entry.owner, item.entry.repo, item.entry.poolName, job)
			if entry == nil {
				assignedElsewhere[item.id] = struct{}{}
			} else {
				reconciledJobs[item.id] = entry
			}
		case "completed":
			completed[item.id] = struct{}{}
		}
		// Other statuses (waiting, pending, requested) keep the grace behavior.
	}

	return completed
}

// handleMachineExit ends the demand of the job that a VM of this host ran, when
// the VM exits on its own after the job. Without this, the host counted the
// finished job until its next scan and started a replacement VM that stayed idle.
func (c *onDemandController) handleMachineExit(poolName, runnerName string) {
	now := c.now()

	c.mu.Lock()
	linked := false
	for jobID, entry := range c.jobs {
		if entry != nil && entry.localRunner != "" && entry.localRunner == runnerName {
			delete(c.jobs, jobID)
			c.completedJobs[jobID] = now
			linked = true
		}
	}
	if !linked {
		c.unattributedExits[poolName] = append(c.unattributedExits[poolName], now)
	}
	poolDemand := c.poolDemandLocked()
	c.mu.Unlock()

	c.logger.Info().Str("pool", poolName).Str("runner_name", runnerName).Bool("linked_job", linked).
		Msg("Ended workflow job demand for exited VM")
	c.applyPoolDemand(poolDemand)
}

// foreignIdleRunnersByPool returns, per pool, the IDs of runners that are not
// busy, carry the pool label and do not belong to a VM on this host. Each
// Fireactions host scans the same queued jobs, so without this every host
// starts a VM for each queued job and all but one of them stay idle.
func (c *onDemandController) foreignIdleRunnersByPool(organization string, runners []*githubv63.Runner) map[string][]int64 {
	result := make(map[string][]int64)
	for _, runner := range runners {
		if runner == nil || runner.GetID() == 0 || runner.GetBusy() {
			continue
		}
		labels := make([]string, 0, len(runner.Labels))
		for _, label := range runner.Labels {
			labels = append(labels, label.GetName())
		}
		poolName, matchResult := c.matchPool(organization, labels)
		if matchResult != "matched" {
			continue
		}
		if c.server.ownsRunner(runner.GetID(), runner.GetName()) {
			continue
		}
		result[poolName] = append(result[poolName], runner.GetID())
	}
	return result
}

func (c *onDemandController) upsertJob(jobID int64, entry *jobDemandEntry) {
	now := c.now()

	c.mu.Lock()
	c.pruneCompletedJobsLocked(now)
	if completedAt, ok := c.completedJobs[jobID]; ok && now.Sub(completedAt) <= onDemandCompletedJobWindow {
		poolDemand := c.poolDemandLocked()
		c.mu.Unlock()
		c.applyPoolDemand(poolDemand)
		return
	}

	delete(c.completedJobs, jobID)
	entry.lastSeenAt = now
	c.jobs[jobID] = entry
	poolDemand := c.poolDemandLocked()
	c.mu.Unlock()

	c.applyPoolDemand(poolDemand)
}

// addQueuedJobs adds the queued jobs that a running scan found and that this
// host does not track yet, and applies the new demand at once. Tracked jobs
// and jobs that finished within onDemandCompletedJobWindow are left alone.
func (c *onDemandController) addQueuedJobs(jobs map[int64]*jobDemandEntry) {
	if len(jobs) == 0 {
		return
	}
	added, poolDemand := c.addQueuedJobsLocked(jobs)
	if added == 0 {
		return
	}

	metricOnDemandEarlyJobs.Add(float64(added))
	c.applyPoolDemand(poolDemand)
}

// addQueuedJobsLocked takes c.mu, adds the new jobs and returns how many it
// added and the pool demand to apply after the lock is released.
func (c *onDemandController) addQueuedJobsLocked(jobs map[int64]*jobDemandEntry) (int, map[string]poolDemandEntry) {
	now := c.now()

	c.mu.Lock()
	defer c.mu.Unlock()

	c.pruneCompletedJobsLocked(now)
	added := 0
	for jobID, entry := range jobs {
		if _, ok := c.jobs[jobID]; ok {
			continue
		}
		if completedAt, ok := c.completedJobs[jobID]; ok && now.Sub(completedAt) <= onDemandCompletedJobWindow {
			continue
		}
		entryCopy := *entry
		entryCopy.lastSeenAt = now
		c.jobs[jobID] = &entryCopy
		added++
	}
	if added == 0 {
		return 0, nil
	}
	return added, c.poolDemandLocked()
}

func (c *onDemandController) removeJob(jobID int64) {
	now := c.now()

	c.mu.Lock()
	delete(c.jobs, jobID)
	c.completedJobs[jobID] = now
	c.pruneCompletedJobsLocked(now)
	poolDemand := c.poolDemandLocked()
	c.mu.Unlock()

	c.applyPoolDemand(poolDemand)
}

func (c *onDemandController) dropJob(jobID int64) {
	c.mu.Lock()
	delete(c.jobs, jobID)
	poolDemand := c.poolDemandLocked()
	c.mu.Unlock()

	c.applyPoolDemand(poolDemand)
}

// mergeScan merges one scan into the tracked jobs. scanStartedAt is when the
// scan began: VM exits before it are reflected in the scan's job list.
func (c *onDemandController) mergeScan(jobs map[int64]*jobDemandEntry, assignedElsewhere, completed map[int64]struct{}, foreignIdle map[string][]int64, scanStartedAt, now time.Time) {
	c.mu.Lock()
	c.pruneCompletedJobsLocked(now)
	c.updateForeignIdleRunnersLocked(foreignIdle, now)
	for jobID := range completed {
		c.completedJobs[jobID] = now
	}
	c.pruneUnattributedExitsLocked(scanStartedAt)

	mergedJobs := make(map[int64]*jobDemandEntry, len(c.jobs)+len(jobs))
	for jobID, existing := range c.jobs {
		if existing == nil {
			continue
		}
		if _, ok := completed[jobID]; ok {
			c.logger.Info().
				Int64("job_id", jobID).
				Str("pool", existing.poolName).
				Str("job_name", existing.runner.JobName).
				Msg("Dropping workflow job demand for a completed job")
			continue
		}
		if _, ok := assignedElsewhere[jobID]; ok {
			c.logger.Info().
				Int64("job_id", jobID).
				Str("organization", existing.organization).
				Str("pool", existing.poolName).
				Str("workflow_name", existing.runner.WorkflowName).
				Str("job_name", existing.runner.JobName).
				Msg("Dropping cached workflow job demand assigned to another host")
			continue
		}
		missingFor := now.Sub(existing.lastSeenAt)
		if missingFor > onDemandMissingJobGrace {
			c.logger.Info().
				Int64("job_id", jobID).
				Dur("missing_for", missingFor).
				Str("organization", existing.organization).
				Str("pool", existing.poolName).
				Str("workflow_name", existing.runner.WorkflowName).
				Str("job_name", existing.runner.JobName).
				Msg("Expiring missing workflow job demand")
			continue
		}
		if _, ok := jobs[jobID]; !ok {
			c.logger.Info().
				Int64("job_id", jobID).
				Dur("missing_for", missingFor).
				Dur("missing_grace", onDemandMissingJobGrace).
				Str("organization", existing.organization).
				Str("pool", existing.poolName).
				Str("workflow_name", existing.runner.WorkflowName).
				Str("job_name", existing.runner.JobName).
				Msg("Preserving missing workflow job demand")
		}

		entryCopy := *existing
		mergedJobs[jobID] = &entryCopy
	}

	for jobID, job := range jobs {
		if _, ok := assignedElsewhere[jobID]; ok {
			continue
		}
		if job == nil {
			continue
		}
		if completedAt, ok := c.completedJobs[jobID]; ok && now.Sub(completedAt) <= onDemandCompletedJobWindow {
			continue
		}

		entryCopy := *job
		entryCopy.lastSeenAt = now
		mergedJobs[jobID] = &entryCopy
	}

	c.jobs = mergedJobs
	poolDemand := c.poolDemandLocked()
	c.mu.Unlock()

	c.applyPoolDemand(poolDemand)
}

func (c *onDemandController) workflowJobAssignedToAnotherHost(job *githubv63.WorkflowJob) bool {
	return c.workflowJobRunnerOwnership(job) == "other"
}

func (c *onDemandController) workflowJobRunnerOwnership(job *githubv63.WorkflowJob) string {
	if job == nil {
		return "unassigned"
	}

	runnerID := job.GetRunnerID()
	runnerName := job.GetRunnerName()
	if runnerID == 0 && runnerName == "" {
		return "unassigned"
	}

	if c.server.ownsRunner(runnerID, runnerName) {
		return "local"
	}

	return "other"
}

func (c *onDemandController) pruneCompletedJobsLocked(now time.Time) {
	for jobID, completedAt := range c.completedJobs {
		if now.Sub(completedAt) > onDemandCompletedJobWindow {
			delete(c.completedJobs, jobID)
		}
	}
}

// pruneUnattributedExitsLocked forgets VM exits that happened before the scan
// began. The jobs those VMs ran are no longer queued or in progress there.
func (c *onDemandController) pruneUnattributedExitsLocked(scanStartedAt time.Time) {
	for poolName, exits := range c.unattributedExits {
		kept := exits[:0]
		for _, exitedAt := range exits {
			if !exitedAt.Before(scanStartedAt) {
				kept = append(kept, exitedAt)
			}
		}
		if len(kept) == 0 {
			delete(c.unattributedExits, poolName)
		} else {
			c.unattributedExits[poolName] = kept
		}
	}
}

// updateForeignIdleRunnersLocked records the idle runners of other hosts seen in
// this scan. A runner keeps the time it was first seen idle; a runner that is
// busy, gone or owned by this host is forgotten.
func (c *onDemandController) updateForeignIdleRunnersLocked(foreignIdle map[string][]int64, now time.Time) {
	updated := make(map[string]map[int64]time.Time, len(foreignIdle))
	for poolName, ids := range foreignIdle {
		previous := c.foreignIdleRunners[poolName]
		seen := make(map[int64]time.Time, len(ids))
		for _, id := range ids {
			if firstSeen, ok := previous[id]; ok {
				seen[id] = firstSeen
			} else {
				seen[id] = now
			}
		}
		updated[poolName] = seen
	}
	c.foreignIdleRunners = updated
}

// foreignIdleRunnerCountLocked returns the idle runners of other hosts that can
// still take a queued job of the pool: runners idle for longer than the grace
// window are not counted.
func (c *onDemandController) foreignIdleRunnerCountLocked(poolName string, now time.Time) int {
	count := 0
	for _, firstSeen := range c.foreignIdleRunners[poolName] {
		if now.Sub(firstSeen) <= onDemandForeignIdleRunnerGrace {
			count++
		}
	}
	return count
}

func (c *onDemandController) poolDemandLocked() map[string]poolDemandEntry {
	now := c.now()
	poolDemand := make(map[string]poolDemandEntry)
	jobIDs := make([]int64, 0, len(c.jobs))
	for jobID := range c.jobs {
		jobIDs = append(jobIDs, jobID)
	}
	sort.Slice(jobIDs, func(i, j int) bool {
		return jobIDs[i] < jobIDs[j]
	})

	// Idle runners of other hosts cover the newest queued jobs, so the oldest
	// queued jobs keep demand on this host.
	covered := make(map[int64]struct{})
	available := make(map[string]int)
	for i := len(jobIDs) - 1; i >= 0; i-- {
		job := c.jobs[jobIDs[i]]
		if job == nil || !job.queued {
			continue
		}
		left, ok := available[job.poolName]
		if !ok {
			left = c.foreignIdleRunnerCountLocked(job.poolName, now)
		}
		if left > 0 {
			covered[jobIDs[i]] = struct{}{}
			left--
		}
		available[job.poolName] = left
	}

	for _, jobID := range jobIDs {
		job := c.jobs[jobID]
		if job == nil {
			continue
		}
		demand := poolDemand[job.poolName]
		demand.count++
		if _, ok := covered[jobID]; ok {
			demand.covered++
		} else if job.runner.Prefix != "" {
			demand.runners = append(demand.runners, job.runner)
		}
		poolDemand[job.poolName] = demand
	}
	for poolName, exits := range c.unattributedExits {
		demand := poolDemand[poolName]
		demand.exited = len(exits)
		poolDemand[poolName] = demand
	}

	return poolDemand
}

// replicas returns the VM target for a pool. Covered jobs do not start new VMs,
// but VMs that already exist on this host stay up to the job count. When two
// hosts start a VM for the same job, both then see the other VM as idle; if both
// removed their VM, the job would lose its runner.
func (d poolDemandEntry) replicas(localVMs int) int {
	need := max(d.count-d.exited, 0)
	replicas := max(need-d.covered, 0)
	if floor := min(need, localVMs); replicas < floor {
		replicas = floor
	}
	return replicas
}

func (c *onDemandController) now() time.Time {
	if c.nowFn == nil {
		return time.Now().UTC()
	}

	return c.nowFn().UTC()
}

func (c *onDemandController) applyPoolDemand(poolDemand map[string]poolDemandEntry) {
	for _, pool := range c.server.snapshotPools() {
		demand := poolDemand[pool.config.Name]
		localVMs := pool.GetCurrentSize() + int(pool.pendingCreates.Load())
		pool.SetDemandReplicasWithRunnerMetadata(demand.replicas(localVMs), demand.runners)
		metricOnDemandJobsActive.WithLabelValues(pool.config.Name, pool.config.Runner.Organization).Set(float64(demand.count))
		metricOnDemandJobsCoveredElsewhere.WithLabelValues(pool.config.Name, pool.config.Runner.Organization).Set(float64(demand.covered))
	}
}

func (c *onDemandController) organizationFromEvent(event *githubv63.WorkflowJobEvent) string {
	if event.GetOrg().GetLogin() != "" {
		return event.GetOrg().GetLogin()
	}

	return event.GetRepo().GetOwner().GetLogin()
}

func (c *onDemandController) matchPool(organization string, labels []string) (string, string) {
	matches := make(map[string]struct{})
	for _, label := range labels {
		pool, err := c.server.findPool(label)
		if err != nil {
			continue
		}
		if pool.config.Runner.Organization != organization {
			continue
		}

		matches[pool.config.Name] = struct{}{}
	}

	switch len(matches) {
	case 0:
		return "", "unmatched"
	case 1:
		for poolName := range matches {
			return poolName, "matched"
		}
	}

	return "", "ambiguous"
}

func (c *onDemandController) cachedRepositories(ctx context.Context, installationID int64) ([]*githubv63.Repository, error) {
	if entry, ok := c.repositoryCache[installationID]; ok && c.now().Before(entry.expiresAt) {
		return entry.repositories, nil
	}

	repositories, err := c.listRepositoriesFn(ctx, installationID)
	if err != nil {
		return nil, err
	}
	c.repositoryCache[installationID] = repositoryCacheEntry{
		repositories: repositories,
		expiresAt:    c.now().Add(onDemandRepositoryCacheTTL),
	}
	return repositories, nil
}

func (c *onDemandController) listRepositories(ctx context.Context, installationID int64) ([]*githubv63.Repository, error) {
	client := c.server.github.Installation(installationID)
	options := &githubv63.ListOptions{PerPage: 100}
	repositories := make([]*githubv63.Repository, 0)

	for {
		result, response, err := client.Apps.ListRepos(ctx, options)
		if err != nil {
			return nil, err
		}

		repositories = append(repositories, result.Repositories...)
		if response.NextPage == 0 {
			return repositories, nil
		}

		options.Page = response.NextPage
	}
}

func (c *onDemandController) listWorkflowRuns(ctx context.Context, installationID int64, owner, repo, status string) ([]*githubv63.WorkflowRun, error) {
	client := c.server.github.Installation(installationID)
	options := &githubv63.ListWorkflowRunsOptions{
		Status: status,
		ListOptions: githubv63.ListOptions{
			PerPage: 100,
		},
	}
	runs := make([]*githubv63.WorkflowRun, 0)

	for {
		result, response, err := client.Actions.ListRepositoryWorkflowRuns(ctx, owner, repo, options)
		if err != nil {
			return nil, err
		}

		runs = append(runs, result.WorkflowRuns...)
		if response.NextPage == 0 {
			return runs, nil
		}

		options.Page = response.NextPage
	}
}

// onDemandRecentRunsPageSize is the number of newest runs each scan lists
// without a status filter. One page costs one GitHub call per repository.
const onDemandRecentRunsPageSize = 100

func (c *onDemandController) listRecentWorkflowRuns(ctx context.Context, installationID int64, owner, repo string) ([]*githubv63.WorkflowRun, error) {
	client := c.server.github.Installation(installationID)
	result, _, err := client.Actions.ListRepositoryWorkflowRuns(ctx, owner, repo, &githubv63.ListWorkflowRunsOptions{
		ListOptions: githubv63.ListOptions{PerPage: onDemandRecentRunsPageSize},
	})
	if err != nil {
		return nil, err
	}
	return result.WorkflowRuns, nil
}

func (c *onDemandController) listOrganizationRunners(ctx context.Context, installationID int64, organization string) ([]*githubv63.Runner, error) {
	client := c.server.github.Installation(installationID)
	options := &githubv63.ListRunnersOptions{
		ListOptions: githubv63.ListOptions{
			PerPage: 100,
		},
	}
	runners := make([]*githubv63.Runner, 0)

	for {
		result, response, err := client.Actions.ListOrganizationRunners(ctx, organization, options)
		if err != nil {
			return nil, err
		}

		runners = append(runners, result.Runners...)
		if response.NextPage == 0 {
			return runners, nil
		}

		options.Page = response.NextPage
	}
}

func (c *onDemandController) getWorkflowJob(ctx context.Context, installationID int64, owner, repo string, jobID int64) (*githubv63.WorkflowJob, error) {
	client := c.server.github.Installation(installationID)
	job, _, err := client.Actions.GetWorkflowJobByID(ctx, owner, repo, jobID)
	return job, err
}

func (c *onDemandController) listWorkflowJobs(ctx context.Context, installationID int64, owner, repo string, runID int64) ([]*githubv63.WorkflowJob, error) {
	client := c.server.github.Installation(installationID)
	options := &githubv63.ListWorkflowJobsOptions{
		ListOptions: githubv63.ListOptions{
			PerPage: 100,
		},
	}
	jobs := make([]*githubv63.WorkflowJob, 0)

	for {
		result, response, err := client.Actions.ListWorkflowJobs(ctx, owner, repo, runID, options)
		if err != nil {
			return nil, err
		}

		jobs = append(jobs, result.Jobs...)
		if response.NextPage == 0 {
			return jobs, nil
		}

		options.Page = response.NextPage
	}
}
