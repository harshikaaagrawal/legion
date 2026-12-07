package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bytehours"
)

// pricesRead is the day the prices below were read from AWS's Price List API, which the cost
// table prints beside them.
const pricesRead = "2026-12-06"

// The cache's own cost: the bucket's storage, its requests and the bytes the runners download
// from it, at AWS's list prices for S3 Standard in the bucket's region, us-east-1 (AWS Price List
// API, on the day pricesRead names).
const (
	// storagePerGBMonth is Standard storage, the first 50 TB a month; a GB is 2^30 bytes and a
	// month the hours of its calendar month (bytehours).
	storagePerGBMonth = 0.023
	// putPerThousand is PUT, COPY, POST and LIST requests, getPerThousand GET and every other
	// request, each per 1,000; DELETE is free. S3 bills a 4xx answer as it bills a 2xx, so a
	// lookup that misses (404) and a conditional create refused (412) are billed too
	// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/ErrorCodeBilling.html).
	putPerThousand = 0.005
	getPerThousand = 0.0004
	// egressPerGB is data transfer out to the internet after the first freeEgressGBPerMonth GB a
	// month: GitHub-hosted runners reach the bucket over the internet, so each byte a job
	// downloads from it is billed as egress.
	egressPerGB          = 0.09
	freeEgressGBPerMonth = 100
)

// actionResultBytes is the size of one ActionResult entry, ac/<D>: the median of the six entries
// of the captured disk cache, tools/bazelci/testdata/bazel/cold/disk-cache/ac (304, 319, 328, 333,
// 341 and 615 bytes; `find tools/bazelci/testdata/bazel/cold/disk-cache/ac -type f -printf '%s\n'`).
// Neither the compact log (whose spawn digest sizes the Action, not its result) nor the build
// events give an ActionResult's size, so every entry takes this one.
const actionResultBytes = 330

// Size is one test shard's outputs as its artifact's manifest records them: the blobs of the
// files its result names, their bytes, and each file by exec path.
type Size struct {
	Blobs int
	Bytes int64
	Files []File
}

// File is one output file and its bytes.
type File struct {
	Path  string
	Bytes int64
}

// Sizes holds each configured test target's Size by shard (index 0 is shard 1).
type Sizes map[Configured][]Size

// CacheCost is what the runs of one write path cost the bucket over the window.
type CacheCost struct {
	// Reads are the requests of the jobs' bazel-remote to the bucket: a lookup of each entry
	// (ac/<D>), a blob of each served test's outputs, and each blob a spawn that runs on the
	// runner reads from a served spawn; Misses are the lookups answered 404.
	Reads, Misses int64
	// Downloaded is the bytes the jobs read from the bucket.
	Downloaded int64
	// Writes are the upload job's writes: each blob and ActionResult it creates and each test's
	// index row; Refused are its conditional creates answered 412.
	Writes, Refused int64
	// StoredBytes and StoredObjects are what the bucket gains, each object counted once.
	StoredBytes, StoredObjects int64
}

// JobCost is what one job, over every run, read from the bucket.
type JobCost struct {
	Reads, Misses, Downloaded int64
}

// Usage is what the bucket meters over the window [Since, Until).
type Usage struct {
	Since, Until             time.Time
	Storage                  bytehours.Reading
	PutRequests, GetRequests int64
	DownloadedBytes          int64
}

// Bill is a Usage's charge in dollars at the list prices above.
type Bill struct {
	Storage, Requests, Egress float64
}

// bill prices u. The free egress is the window's share of the monthly 100 GB: the account's
// allowance, taken here as the bucket's alone.
func (u Usage) bill() Bill {
	free := freeEgressGBPerMonth * bytehours.GB * bytehours.Months(u.Since, u.Until)
	return Bill{
		Storage:  u.Storage.GBMonths * storagePerGBMonth,
		Requests: float64(u.PutRequests)*putPerThousand/1000 + float64(u.GetRequests)*getPerThousand/1000,
		Egress:   max(0, float64(u.DownloadedBytes)-free) / bytehours.GB * egressPerGB,
	}
}

// CostPerChange is a cost per merged change: storage in byte-hours and GB-months, S3 requests by
// price class, the bytes downloaded, and their dollars at the list prices above.
type CostPerChange struct {
	StorageByteHours float64 `json:"storage_byte_hours"`
	StorageGBMonths  float64 `json:"storage_gb_months"`
	PutRequests      float64 `json:"put_requests"`
	GetRequests      float64 `json:"get_requests"`
	DownloadedBytes  float64 `json:"downloaded_bytes"`
	StorageDollars   float64 `json:"storage_dollars"`
	RequestDollars   float64 `json:"request_dollars"`
	EgressDollars    float64 `json:"egress_dollars"`
	Dollars          float64 `json:"dollars"`
}

// perMerged divides u and its bill by the merged changes.
func perMerged(u Usage, merged int) CostPerChange {
	if merged == 0 {
		return CostPerChange{}
	}
	b, n := u.bill(), float64(merged)
	return CostPerChange{
		StorageByteHours: u.Storage.ByteHours / n,
		StorageGBMonths:  u.Storage.GBMonths / n,
		PutRequests:      float64(u.PutRequests) / n,
		GetRequests:      float64(u.GetRequests) / n,
		DownloadedBytes:  float64(u.DownloadedBytes) / n,
		StorageDollars:   b.Storage / n,
		RequestDollars:   b.Requests / n,
		EgressDollars:    b.Egress / n,
		Dollars:          (b.Storage + b.Requests + b.Egress) / n,
	}
}

// CostPerMerged is p's cost per merged change: every read of the jobs a GET-class request, every
// write and refused create of the upload job a PUT-class one.
func (r *Result) CostPerMerged(p writePath) CostPerChange {
	path := r.Paths[p]
	c := path.Cost
	return perMerged(Usage{Since: path.Since, Until: path.Until, Storage: path.Storage, PutRequests: c.Writes + c.Refused, GetRequests: c.Reads, DownloadedBytes: c.Downloaded}, r.Merged)
}

// Estimate is the replay's cost per merged change under each write path, which --cost-out writes
// and the cost reading prints beside its own (costs.go).
type Estimate struct {
	Since    time.Time                `json:"since"`
	Until    time.Time                `json:"until"`
	Merged   int                      `json:"merged"`
	Paths    map[string]CostPerChange `json:"paths"`
	Complete bool                     `json:"complete"`
	Missing  []string                 `json:"missing,omitempty"`
}

// Estimate is the replay's cost per merged change, by each path's label.
func (r *Result) Estimate(since, until time.Time) Estimate {
	e := Estimate{Since: since, Until: until, Merged: r.Merged, Paths: map[string]CostPerChange{}, Complete: len(r.Missing) == 0, Missing: r.Missing}
	for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
		e.Paths[pathLabel(p)] = r.CostPerMerged(p)
	}
	return e
}

func writeEstimate(path string, e Estimate) error {
	data, err := json.MarshalIndent(e, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

func readEstimate(path string) (Estimate, error) {
	var e Estimate
	err := readJSON(path, &e)
	return e, err
}

// costRow is one row of a table of costs per merged change.
type costRow struct {
	label string
	cost  CostPerChange
}

// printCostRows writes rows as a table, the S3 requests by price class.
func printCostRows(w io.Writer, rows []costRow) {
	fmt.Fprintf(w, "  %-48s %16s %10s %12s %12s %16s %10s %10s %10s %10s\n", "", "byte-hours", "GB-months", "S3 PUT-class", "S3 GET-class", "downloaded bytes", "storage $", "requests $", "egress $", "total $")
	for _, r := range rows {
		c := r.cost
		fmt.Fprintf(w, "  %-48s %16.0f %10.6f %12.1f %12.1f %16.0f %10.6f %10.6f %10.6f %10.6f\n", r.label, c.StorageByteHours, c.StorageGBMonths, c.PutRequests, c.GetRequests, c.DownloadedBytes, c.StorageDollars, c.RequestDollars, c.EgressDollars, c.Dollars)
	}
}

// printPrices writes the list prices the tables take.
func printPrices(w io.Writer) {
	fmt.Fprintf(w, "  prices: S3 Standard in us-east-1 (AWS Price List API, read %s): storage $%g a GB-month, from byte-hours over 2^30 bytes and the hours of each calendar month; S3 requests $%g per 1,000 PUT, COPY, POST and LIST and $%g per 1,000 GET and others, a 404 or 412 answer billed too; downloaded bytes $%g a GB of internet egress after the window's share of the first %d GB a month\n",
		pricesRead, storagePerGBMonth, putPerThousand, getPerThousand, egressPerGB, freeEgressGBPerMonth)
}
