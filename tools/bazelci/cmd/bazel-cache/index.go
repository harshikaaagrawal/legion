package main

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// rowSchema is the version of the index row's JSON this program writes and decodeRow takes.
const rowSchema = 1

// Status is a test result's status in the cache's terms.
const (
	statusPass    = "pass"
	statusFailure = "failure"
)

// row is one index row (bucket.Namespace.IndexRow): an executed test spawn of one attempt of a
// run, the daily comparison's way from an input key to the action digests earlier runs computed
// for it.
type row struct {
	Schema   int    `json:"schema_version"`
	InputKey string `json:"input_key"`
	// Digest and DigestSize are the action digest D of the spawn.
	Digest     string `json:"digest"`
	DigestSize int64  `json:"digest_size"`
	// Status is pass or failure: failure where any try failed, a pass on a later try and a
	// Playwright row that failed on a try included.
	Status string `json:"status"`
	Target string `json:"target"`
	// Shard and BazelRun are Bazel's shard and run numbers (from 1) of the TestResult.
	Shard    int32 `json:"shard"`
	BazelRun int32 `json:"bazel_run"`
	// Run and Attempt are GitHub's run and attempt; Job and Invocation the artifact's job and
	// invocation tokens, InvocationID Bazel's invocation UUID.
	Run          int64  `json:"run"`
	Attempt      int    `json:"attempt"`
	Job          string `json:"job"`
	Invocation   string `json:"invocation"`
	InvocationID string `json:"invocation_id"`
	HeadSHA      string `json:"head_sha"`
}

func (r row) encode() ([]byte, error) {
	r.Schema = rowSchema
	b, err := json.Marshal(r)
	return append(b, '\n'), err
}

// decodeRow reads an index row, refusing a field it does not know and another schema.
func decodeRow(b []byte) (row, error) {
	var r row
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return row{}, fmt.Errorf("index row: %w", err)
	}
	if r.Schema != rowSchema {
		return row{}, fmt.Errorf("index row: schema version %d, and this reader reads %d", r.Schema, rowSchema)
	}
	if r.Status != statusPass && r.Status != statusFailure {
		return row{}, fmt.Errorf("index row: status %q is neither %s nor %s", r.Status, statusPass, statusFailure)
	}
	return r, nil
}
