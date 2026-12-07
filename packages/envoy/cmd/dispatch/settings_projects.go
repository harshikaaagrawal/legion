package main

var _ = declareSettingGroup(settingGroup{
	Order: 70,
	Settings: []setting{
		{Name: "DISPATCH_PROJECT_OWNER_FALLBACK", Required: "when a project has no owner: the boot refuses to serve while one has none",
			Description: "The lowercase email of a full member who has signed in, whom the boot makes the owner of every project with no owner: a project whose default assignee had never signed in when migration `20261116015736_project_access` gave each project its default assignee as owner. Unset, or naming nobody who is a full member, the boot refuses to start naming each such project and both repairs, this setting and `envoy-dispatch project-owner <KEY> <email>`. A value that is not a lowercase email refuses startup."},
		{Name: "DISPATCH_NEW_ISSUE_LABEL", Default: "the issue carries no label", Required: "no",
			Description: "Label an issue carries that the search bar files from the words a person typed, when those words match nothing the bar found; it is added to that issue alone."},
		{Name: "DISPATCH_NEW_ISSUE_SESSION", Default: "the issue is made and no conversation is started on it", Required: "no",
			Description: "Envoy session an issue the search bar files from a person's typed words is routed to, written as the session's own id: the bar sets the issue's route to it and posts the person's words to it as the issue's first message."},
		{Name: "DISPATCH_SPEC_ROOTS", Default: "no document is judged for the form of The Spec", Required: "no",
			Description: "Issue keys of the roots of The Spec, separated by commas. Dispatch judges the spec and Verification documents under each root, and the root's terms.md. It refuses an approval request or an approval when one of their texts breaks the form of The Spec. `backfill-block-ids` and `backfill-anchor-blocks` read it too: a settlement they run carries an approval only through the same form gate."},
		{Name: "DISPATCH_PARENT_STATUS_RULE", Default: "`off`", Required: "no",
			Description: "`on` refuses a write that leaves a parent's status out of line with its children's, and runs the one-time fix of the pairs that break it at boot. Turn it on only when two conditions hold. First, each Legion daemon that writes to this Dispatch runs the releases with the daemon's side of the rule, which send the options of `POST /api/v1/issues/{key}/status-change`. Second, each project's instructions retry a failed root architect with a status write of `todo` alone, not `backlog` and then `todo`, and that project's daemon and controller have read them. The rule refuses that `backlog` while an issue under the root is in work. Turn it on by a rollout that stops every process of the earlier setting first. The fix runs once per database, so turning the setting off and on again runs nothing: a parent and a child that came to break the rule while it was off still break it once it is on again. The rule judges each status change of such a child against its parent, a move within a group too, so a daemon's move of the child from `in_progress` to `testing` under a `done` parent is refused with `409 PARENT_STATUS_CONFLICT` until a person takes the child off that parent (`dispatch issue-update <child> --parent \"\"`, or another parent) or closes it. A value other than `on` or `off` refuses startup."},
	},
})
