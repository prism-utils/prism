package main

import "strings"

// skipQuerySnapshotFromEnv reports HOT_SNAPSHOT_ON_QUERY inverted: default
// true keeps today's per-query export; false skips a fresh ticker snapshot.
func skipQuerySnapshotFromEnv() bool {
	return !envBool("HOT_SNAPSHOT_ON_QUERY", true)
}

func querySingleflightFromEnv() bool {
	return envBool("QUERY_SINGLEFLIGHT", true)
}

func sandboxPoolFromEnv() string {
	v := strings.ToLower(strings.TrimSpace(envOr("PRISM_SANDBOX_POOL", "off")))
	if v == "" {
		return "off"
	}
	return v
}

func queryResultCacheFromEnv() bool {
	return envBool("QUERY_RESULT_CACHE", false)
}

func logsBloomPruneFromEnv() bool {
	return envBool("LOGS_BLOOM_PRUNE", false)
}
