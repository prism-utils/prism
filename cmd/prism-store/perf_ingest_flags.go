package main

// skipInlineFlush reports whether metrics ingest should skip maybeFlushDue.
// Stub: always keep today's inline flush until the env mapping is wired.
func skipInlineFlush(runJobs bool) bool {
	_ = runJobs
	return false
}

// ingestIdempotencyEnabled reports INGEST_IDEMPOTENCY (default off).
func ingestIdempotencyEnabled() bool {
	return false
}
