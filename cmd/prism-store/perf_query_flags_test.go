package main

import "testing"

func TestPerfQueryFlagDefaultsMatchToday(t *testing.T) {
	clearStoreEnv(t)
	if skipQuerySnapshotFromEnv() {
		t.Fatal("HOT_SNAPSHOT_ON_QUERY default true means skip=false")
	}
	if !querySingleflightFromEnv() {
		t.Fatal("QUERY_SINGLEFLIGHT default true")
	}
	if sandboxPoolFromEnv() != "off" {
		t.Fatalf("pool=%q want off", sandboxPoolFromEnv())
	}
	if queryResultCacheFromEnv() {
		t.Fatal("QUERY_RESULT_CACHE default false")
	}
	if logsBloomPruneFromEnv() {
		t.Fatal("LOGS_BLOOM_PRUNE default false")
	}
}

func TestPerfQueryFlagOverrides(t *testing.T) {
	clearStoreEnv(t)
	t.Setenv("HOT_SNAPSHOT_ON_QUERY", "false")
	t.Setenv("QUERY_SINGLEFLIGHT", "false")
	t.Setenv("PRISM_SANDBOX_POOL", "bootstrap")
	t.Setenv("QUERY_RESULT_CACHE", "true")
	t.Setenv("LOGS_BLOOM_PRUNE", "true")
	if !skipQuerySnapshotFromEnv() {
		t.Fatal("HOT_SNAPSHOT_ON_QUERY=false should skip")
	}
	if querySingleflightFromEnv() {
		t.Fatal("QUERY_SINGLEFLIGHT=false")
	}
	if sandboxPoolFromEnv() != "bootstrap" {
		t.Fatalf("pool=%q", sandboxPoolFromEnv())
	}
	if !queryResultCacheFromEnv() || !logsBloomPruneFromEnv() {
		t.Fatal("cache and bloom prune should enable")
	}
}
