#!/usr/bin/env bash
# Bazel's sharding protocol: touch the status file to say the test knows it is sharded.
[ -z "${TEST_SHARD_STATUS_FILE:-}" ] || touch "$TEST_SHARD_STATUS_FILE"
echo "sharded_test: shard ${TEST_SHARD_INDEX} of ${TEST_TOTAL_SHARDS} passes"
