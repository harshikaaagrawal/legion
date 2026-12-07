// Production deploys (CONTRACT.md "Sources" > "Containment", ported from the delivery-timeline
// prototype's collector/src/collector/containment.py): which deploy runs of the configured deploy
// repository reached production, judged by their production jobs. Unlike the prototype, which
// matches alternate spellings of one job (APPLY_JOBS), this schema configures a list of exact
// production job names (delivery_settings.production_job_names). Which deploy shipped a pull
// request is not decided here: it is the first deploy whose commit holds the pull request's merge
// (pull_request_deploys, deploy_attribution.go).
package delivery

import (
	"cmp"
	"slices"
	"strings"
	"time"
)

// Apply is one successful production deploy: the run that shipped it, when it completed, and when
// GitHub created the run (DeliveryRun.Created), which bounds the runs a window reads.
type Apply struct {
	RunID       int64
	CompletedAt time.Time
	CreatedAt   time.Time
}

// UnmatchedRun is a successfully concluded run that holds no production job and is not shown to
// have skipped it, with the name of every job ProductionApplies was given of it: a misconfigured
// or renamed production_job_names setting otherwise produces zero deploys forever, silently, so
// each caller warns about it, naming every job the run actually has (the Python prototype's own
// `successful_applies` raises for this case). A caller that read the run's jobs by
// Production.JudgedJobNames was given none but its skipped callers, so it reads the run's every
// job before it names them (api's productionApplies).
type UnmatchedRun struct {
	Run      DeliveryRun
	JobNames []string
}

// JudgedJobNames is every job name ProductionApplies reads of a run under p: each listed name,
// and each name GitHub lists a skipped call of a reusable workflow holding a listed job under
// (skippedCaller), which for a listed `deploy / production / apply` is `deploy / production` and
// `deploy`. Given only a run's jobs of these names (ListRunJobsForRuns), ProductionApplies answers
// the deploys, the unmatched runs and the runs missing their apply step it answers given every
// job: Production.Job and Production.Conclusion read listed jobs alone, `real` records listed
// names alone, and a skipped call is one of the callers named here. Only an unmatched run's
// JobNames is narrower.
func (p Production) JudgedJobNames() []string {
	names := slices.Clone(p.JobNames)
	for _, name := range p.JobNames {
		for i := range len(name) {
			if strings.HasPrefix(name[i:], " / ") {
				names = append(names, name[:i])
			}
		}
	}
	return names
}

// ProductionRuns is ProductionApplies' verdict on a listing of runs: every deploy, in compareApplies'
// order; every successfully concluded run that holds no production job and is not shown to have
// skipped it; and every run whose production job succeeded, read for the configured apply step, while
// listing no step of that name (a misnamed step would otherwise count no deploy, silently).
type ProductionRuns struct {
	Applies     []Apply
	Unmatched   []UnmatchedRun
	StepMissing []DeliveryRun
}

// ProductionApplies judges runs by production (Production.Job, Production.Conclusion). A run is a
// deploy when its production job's conclusion as Production.Conclusion reads it is success and the
// job has a CompletedAt. A successful run holding no listed job is unmatched unless it skipped the
// caller of a listed name (skippedCaller) that `real` records: every selected listed name and every
// listed name a successful job holds in any run. Without that, a typo whose first part names a job a
// run skipped would read as a skipped call in every run and never be named. The cost is that a
// listing in which no run holds a listed job, such as a stretch with no production deploy, sets
// apart each of its successful runs. Unmatched runs keep runs' order.
func ProductionApplies(runs []DeliveryRun, jobsByRun map[int64][]DeliveryRunJob, production Production) ProductionRuns {
	var judged ProductionRuns
	type missing struct {
		run        DeliveryRun
		skippedFor []string
	}
	var missed []missing
	real := map[string]bool{}
	for _, run := range runs {
		jobs := jobsByRun[run.RunID]
		for _, job := range jobs {
			if job.Conclusion != nil && *job.Conclusion == DeliveryJobConclusionSuccess &&
				slices.Contains(production.JobNames, job.Name) {
				real[job.Name] = true
			}
		}
		match := production.Job(jobs)
		if match == nil {
			if run.Conclusion != nil && *run.Conclusion == DeliveryRunConclusionSuccess {
				m := missing{run: run}
				for _, job := range jobs {
					for _, name := range production.JobNames {
						if skippedCaller(job, name) {
							m.skippedFor = append(m.skippedFor, name)
						}
					}
				}
				missed = append(missed, m)
			}
			continue
		}
		// The selected fallback can be unsuccessful but still proves this listed name is not a typo.
		real[match.Name] = true
		if production.ApplyStep != nil && match.Conclusion != nil && *match.Conclusion == DeliveryJobConclusionSuccess &&
			match.ApplyStep != nil && *match.ApplyStep == *production.ApplyStep && match.ApplyStepConclusion == nil {
			judged.StepMissing = append(judged.StepMissing, run)
		}
		conclusion := production.Conclusion(*match)
		if conclusion == nil || *conclusion != DeliveryJobConclusionSuccess || match.CompletedAt == nil {
			continue
		}
		judged.Applies = append(judged.Applies, Apply{RunID: run.RunID, CompletedAt: *match.CompletedAt, CreatedAt: run.Created()})
	}
	for _, m := range missed {
		if slices.ContainsFunc(m.skippedFor, func(name string) bool { return real[name] }) {
			continue
		}
		names := make([]string, 0, len(jobsByRun[m.run.RunID]))
		for _, job := range jobsByRun[m.run.RunID] {
			names = append(names, job.Name)
		}
		judged.Unmatched = append(judged.Unmatched, UnmatchedRun{Run: m.run, JobNames: names})
	}
	slices.SortFunc(judged.Applies, compareApplies)
	return judged
}

// compareApplies orders applies by when each completed, then by run id. GitHub times a job's
// completion to the second, so two production deploys can complete together; the run id tells them
// apart, so the order does not rest on the order the runs were listed in,
// which changes as the live hub narrows a window it read (narrowedTo) with no stored row changed.
func compareApplies(a, b Apply) int {
	return cmp.Or(a.CompletedAt.Compare(b.CompletedAt), cmp.Compare(a.RunID, b.RunID))
}

// skippedCaller reports whether job could be a skipped call of a reusable workflow that holds a
// listed production job. GitHub names a reusable workflow's job `<caller> / <job>`, but when it
// skips the calling job it runs none of the called workflow's jobs and lists the call under its
// caller's name alone. So a production job named `production-apply / production-apply` appears in
// a run that skipped it as `production-apply`, and one nested deeper, `deploy / production / apply`,
// as `deploy / production` (or `deploy`, when the outer call was skipped). The name alone cannot
// tell such a call from an unrelated skipped job that shares the first part of a typo, which is why
// ProductionApplies also asks that some run hold the listed name.
func skippedCaller(job DeliveryRunJob, productionJobName string) bool {
	return job.Conclusion != nil && *job.Conclusion == DeliveryJobConclusionSkipped &&
		strings.HasPrefix(productionJobName, job.Name+" / ")
}

// ComputeDeployedStatus is the PR's deploy state: DeployedStatusNotTracked for a PR of a repository
// that is neither the deploy repository nor one of deployedRepos, the repositories that have a deploy
// (ReadDeployedRepositories): there is nothing watching it -- never "waiting", which would inflate a
// count that should only ever shrink to zero as deploys catch up; DeployedStatusDeployed when a
// deploy is attributed to it (pr.Deploy); DeployedStatusWaiting otherwise. Named distinctly from the
// DeployedStatus type (model.go) it returns, since Go does not allow a function and a type to share
// one identifier.
func ComputeDeployedStatus(pr DeliveryPullRequest, deployRepo string, deployedRepos map[string]bool) DeployedStatus {
	if pr.Repo != deployRepo && !deployedRepos[strings.ToLower(pr.Repo)] {
		return DeployedStatusNotTracked
	}
	if pr.Deploy != nil {
		return DeployedStatusDeployed
	}
	return DeployedStatusWaiting
}
