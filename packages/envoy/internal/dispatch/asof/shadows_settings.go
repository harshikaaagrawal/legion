package asof

import "slices"

// projectDefaultsRecordedFrom is when Dispatch began to record a project's default assignee in
// events: 2026-11-15T07:01:28Z, the time of production's first
// settings.project_default_assignee.updated (event 563,436). Migration 20261111210103 filled the
// column with no event before then, so a default no event at or before the cut names is the
// present one only for a cut from this time on (decision 2).
const projectDefaultsRecordedFrom = `'2026-11-15T07:01:28Z'::timestamptz`

// projectDefaultRepoMigration is migration 20261119000230, which added and filled
// projects.default_repo without an event. projectDefaultRepoBegan is its applied_at in
// schema_migrations. From then on every write of the column appends a project.updated that
// carries the project. A cut before the migration reads null, as with default_assignee before
// projectDefaultsRecordedFrom. A later cut also reads null if the project's first create or
// update event since the migration is still after the cut: no event records the migration's value.
const (
	projectDefaultRepoMigration = "20261119000230"
	projectDefaultRepoBegan     = `(select m.applied_at from public.schema_migrations m where m.version = ` + projectDefaultRepoMigration + `)`
)

// projectTypes are the events of a project's create and update, which carry the project, and
// defaultAssigneeTypes the event of its default assignee's change: the events of a project's own
// settings that projectsShadow and projectRankOrdersShadow read. The predicate of the partial
// index events_project_setting names exactly projectSettingTypes, in this order, so that the
// planner can prove that the index serves each read of them, which names one of the two lists: a
// change here needs a new index.
var (
	projectTypes         = []string{"project.created", "project.updated"}
	defaultAssigneeTypes = []string{"settings.project_default_assignee.updated"}
	projectSettingTypes  = slices.Concat(projectTypes, defaultAssigneeTypes)
)

// projectList and defaultAssigneeList are projectTypes and defaultAssigneeTypes as SQL lists
// (sqlList), each quoted once.
var (
	projectList         = sqlList(projectTypes)
	defaultAssigneeList = sqlList(defaultAssigneeTypes)
)

// ProjectSettingTypes are the event types projectsShadow and projectRankOrdersShadow read a
// project's settings from, in the order of the predicate of events_project_setting.
func ProjectSettingTypes() []string { return slices.Clone(projectSettingTypes) }

// projectsShadow is decision 2's projects: each project created at or before the cut.
//   - default_assignee: the newest settings.project_default_assignee.updated at the cut; else the
//     present value, when no such event of the project is later than the cut and the cut is at or
//     after projectDefaultsRecordedFrom; else null, which no row holds (the column is not null):
//     the default is unknown, and the field it decides is absent (reason D).
//   - gated_steps: the newest project.created or project.updated at the cut (each carries the
//     project, api/project_gated_steps.go), '{}' in a payload written before the column existed;
//     else the present value when no such event is later than the cut; else '{}'.
//   - default_repo: the newest project.created or project.updated at the cut written at or after
//     projectDefaultRepoBegan gives its default_repo (null if the payload omits it).
//     Otherwise, use the present value if the cut is at or after that time and no such event
//     is later than the cut. In all other cases the default is unknown and reads as null,
//     as default_assignee does before Dispatch records it. An issue that names no repository of
//     its own, and has no issue above it that names one, resolves to none at such a cut.
//   - next_number: the present value less the project's issue.created events after the cut,
//     since each create numbers its issue in the transaction that appends it (api/issue_create.go).
//   - last_seq: the newest seq of the project's own events at the cut, as the append sets it.
//   - key, name and created_at: no write changes them.
//   - proven_sessions: the newest project.created or project.updated at the cut (each write of
//     the setting appends project.updated with the row, api/project_proven_sessions.go), false in
//     a payload written before the column existed, when no project had it on; else the present
//     value when no such event is later than the cut; else false.
//   - owner, visibility, slack_channels and slack_channels_changed_at: the row's, as they stand
//     now. They decide who may see the project and where its credentials may post, and no event
//     records them (project.access_changed names the change and no value). Who may see what is
//     read as it stands now at a cut, as graph_nodes' visibility is (CutReadTables), so an answer
//     at a cut gives nothing its reader may not see today. No read at a cut reads them yet.
//
// Each column read from events is a scalar subquery of the select list, so a statement that
// joins a project for its key alone reads none of its events.
func projectsShadow(cut string) string {
	return `select p.key as key,
		p.name as name,
		p.next_number - (
			select count(*) from public.events e
			where e.type = 'issue.created' and e.created_at > ` + cut + ` and e.payload->>'project' = p.key
		)::integer as next_number,
		p.created_at as created_at,
		coalesce((select e.seq from public.events e where e.project_key = p.key and e.created_at <= ` + cut + `
			order by e.seq desc limit 1), 0) as last_seq,
		coalesce(
			(select e.payload->>'assignee' from public.events e
				where e.project_key = p.key and e.type in ` + defaultAssigneeList + ` and e.created_at <= ` + cut + `
				order by e.seq desc limit 1),
			case when ` + cut + ` >= ` + projectDefaultsRecordedFrom + ` and not exists (
				select from public.events e
				where e.project_key = p.key and e.type in ` + defaultAssigneeList + ` and e.created_at > ` + cut + `)
			then p.default_assignee end) as default_assignee,
		coalesce(
			(select ` + textArray(`e.payload->'gated_steps'`) + ` from public.events e
				where e.project_key = p.key and e.type in ` + projectList + ` and e.created_at <= ` + cut + `
				order by e.seq desc limit 1),
			case when not exists (
				select from public.events e
				where e.project_key = p.key and e.type in ` + projectList + ` and e.created_at > ` + cut + `)
			then p.gated_steps else '{}'::text[] end) as gated_steps,
		p.owner as owner,
		p.visibility as visibility,
		p.slack_channels as slack_channels,
		p.slack_channels_changed_at as slack_channels_changed_at,
		case
			when exists (
				select from public.events e
				where e.project_key = p.key and e.type in ` + projectList + ` and e.created_at <= ` + cut + `
					and e.created_at >= ` + projectDefaultRepoBegan + `)
			then (select e.payload->>'default_repo' from public.events e
				where e.project_key = p.key and e.type in ` + projectList + ` and e.created_at <= ` + cut + `
					and e.created_at >= ` + projectDefaultRepoBegan + `
				order by e.seq desc limit 1)
			when ` + cut + ` >= ` + projectDefaultRepoBegan + ` and not exists (
				select from public.events e
				where e.project_key = p.key and e.type in ` + projectList + ` and e.created_at > ` + cut + `)
			then p.default_repo
			else null::text
		end as default_repo,
		coalesce(
			(select coalesce((e.payload->>'proven_sessions')::boolean, false) from public.events e
				where e.project_key = p.key and e.type in ` + projectList + ` and e.created_at <= ` + cut + `
				order by e.seq desc limit 1),
			case when not exists (
				select from public.events e
				where e.project_key = p.key and e.type in ` + projectList + ` and e.created_at > ` + cut + `)
			then p.proven_sessions else false end) as proven_sessions
	from public.projects p
	where p.created_at <= ` + cut
}

// projectRankOrdersShadow is decision 2's project_rank_orders: the row of each project created at
// or before the cut that has a row now, or whose newest project.created or project.updated at the
// cut carries the setting. A project with no row, or a row that holds null, reads priority_first
// (deliveryrank.SettingColumn). The create writes each project's row, holding null
// (api/projects.go), no route writes a setting into it, and no event records a write of the
// table, but each project.created and project.updated carries the setting as SettingColumn read
// it in the transaction that appended the event (api/projects.go, api/owner.go's loadProject).
//   - project_key: the project's key.
//   - rank_order: the newest project.created or project.updated at the cut, if it carries the
//     setting. Older payloads omit it. If the event has no setting, or there is no event at the
//     cut, use the present row's value when no such event is later than the cut. Otherwise the
//     setting is unknown, and reads null, so the project reads priority_first.
//
// An event that carries priority_first gives the project that value, though its row may have held
// null or been missing then: the event carries what SettingColumn read, and such a project reads
// priority_first through SettingColumn either way. The rows come from projects, so a row whose key
// names no project (the table has no foreign key) has no row here; no read joins it, since
// deliveryrank.SettingJoin reads the table from a project. A lateral join reads each project's
// newest such event once, for the select list and the where clause alike, and a subquery checks
// for a later one; events_project_setting serves both, as it serves the projects shadow's
// subqueries.
func projectRankOrdersShadow(cut string) string {
	return `select p.key as project_key,
		coalesce(newest.rank_order,
			case when not exists (
				select from public.events e
				where e.project_key = p.key and e.type in ` + projectList + ` and e.created_at > ` + cut + `)
			then r.rank_order end) as rank_order
	from public.projects p
	left join public.project_rank_orders r on r.project_key = p.key
	left join lateral (
		select e.payload->>'rank_order' as rank_order from public.events e
		where e.project_key = p.key and e.type in ` + projectList + ` and e.created_at <= ` + cut + `
		order by e.seq desc limit 1
	) newest on true
	where p.created_at <= ` + cut + ` and (r.project_key is not null or newest.rank_order is not null)`
}

// priorityTuplesShadow is each tuple written at or before the cut. The log is append-only, and
// at is the writer's clock (api/priorities.go, writeIssueAdvances), later than its transaction's
// start: a tuple whose write began before the cut and stated a later time is not seen (decision
// 2, the error is that transaction's length).
func priorityTuplesShadow(cut string) string {
	return "select * from public.priority_tuples where at <= " + cut
}
