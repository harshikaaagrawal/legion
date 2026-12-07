package github

import (
	"strconv"
	"strings"
)

// The two artifacts of one job attempt, paired by their complete name suffix <job>-<attempt>: the
// results artifact (the job's request record s3-requests.jsonl, and one directory per invocation
// of the job with its manifest.json, bep.json, compact log and reports) and the cache artifact
// (one directory per invocation, with its invocation-id.txt and bazel-new/). An invocation's two
// directories have the same name, its invocation token. An artifact of any other name is no
// member, and no pairing reads it.
const (
	ResultsPrefix = "bazel-results-"
	CachePrefix   = "bazel-cache-"
)

// Member is one artifact of a job family.
type Member struct {
	Artifact
	// Suffix is the name after the family's prefix: <job>-<attempt>.
	Suffix string
	// Job is the job token: the suffix before its last hyphen, which may hold hyphens itself.
	Job     string
	Attempt int
}

// ParseMember reads an artifact's name as a member of family (ResultsPrefix or CachePrefix).
func ParseMember(a Artifact, family string) (Member, bool) {
	suffix, ok := strings.CutPrefix(a.Name, family)
	if !ok {
		return Member{}, false
	}
	i := strings.LastIndexByte(suffix, '-')
	if i <= 0 {
		return Member{}, false
	}
	attempt, err := strconv.Atoi(suffix[i+1:])
	if err != nil || attempt < 1 || strconv.Itoa(attempt) != suffix[i+1:] {
		return Member{}, false
	}
	return Member{Artifact: a, Suffix: suffix, Job: suffix[:i], Attempt: attempt}, true
}
