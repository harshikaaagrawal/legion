package workspace

import "strings"

// byCommitID is the revset of the commits ids name, each a full commit id of 40 or 64 hex digits
// (SHA-1 or SHA-256), written `commit_id(<id>)` and joined with ` | `. jj resolves a bare word as a
// tag, then a bookmark, then a Git ref, and as a commit id only after those, so a tag or a bookmark
// named with a commit's id would take the commit's place; commit_id() names the commit alone, as
// cmd/legion's jjCommitIDs does for the push's reads. commit_id() of a commit the repository does
// not hold answers no commit, where a bare id fails the command, so a caller names with it only a
// commit the repository holds.
func byCommitID(ids ...string) string {
	var revset strings.Builder
	for i, id := range ids {
		if i > 0 {
			revset.WriteString(" | ")
		}
		revset.WriteString("commit_id(")
		revset.WriteString(id)
		revset.WriteString(")")
	}
	return revset.String()
}
