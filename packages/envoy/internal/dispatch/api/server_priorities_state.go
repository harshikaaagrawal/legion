package api

// serverPrioritiesState holds the process cache for priority-membership reads.
type serverPrioritiesState struct {
	// priorityMembers is what this process has read of the fill of priority_members, which the
	// priorities read reads its member issues from once the fill is done (priorityMembersFilled):
	// a done read is kept for the process's life, a not-done one for a second.
	priorityMembers fillRecordRead
	// priorityMembersFields is the same of the fill of the issue fields priority_members stores,
	// which the priorities read takes from the table rather than from issues once that fill is
	// done too (priorityMembersFieldsFilled).
	priorityMembersFields fillRecordRead
	// issueResolved is what this process has read of the fill of issue_resolved, which a listing
	// that names an `advances` key reads each row's repository, priority and component owner from
	// once the fill is done (issueResolvedFilled): a done read is kept for the process's life, a
	// not-done one for a second.
	issueResolved fillRecordRead
}
