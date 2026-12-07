package api

import "golang.org/x/sync/semaphore"

// serverSourceMapsState holds the concurrency limit for source map reads.
type serverSourceMapsState struct {
	// sourceMapReads holds the source map reads this process runs at once to maxSourceMapReads
	// (getSourceMap); register makes it.
	sourceMapReads *semaphore.Weighted
}
