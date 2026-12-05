package main

// skipInlineFlush maps INGEST_FLUSH_INLINE (default true = today's
// maybeFlushDue on ACK) onto engine.Config.SkipInlineFlush. Jobs off always
// keeps the inline flush so a missed window still lands L0 without a ticker.
func skipInlineFlush(runJobs bool) bool {
	if !runJobs {
		return false
	}
	return !envBool("INGEST_FLUSH_INLINE", true)
}

// ingestIdempotencyEnabled maps INGEST_IDEMPOTENCY (default false).
func ingestIdempotencyEnabled() bool {
	return envBool("INGEST_IDEMPOTENCY", false)
}
