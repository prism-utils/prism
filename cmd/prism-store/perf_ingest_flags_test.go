package main

import "testing"

func TestIngestFlushInlineDefaultDoesNotSkip(t *testing.T) {
	t.Setenv("INGEST_FLUSH_INLINE", "")
	if skipInlineFlush(true) {
		t.Fatal("default INGEST_FLUSH_INLINE must keep today's inline flush")
	}
	if skipInlineFlush(false) {
		t.Fatal("jobs off must keep inline flush")
	}
}

func TestIngestFlushInlineFalseSkipsOnlyWhenJobsOn(t *testing.T) {
	t.Setenv("INGEST_FLUSH_INLINE", "false")
	if !skipInlineFlush(true) {
		t.Fatal("INGEST_FLUSH_INLINE=false with jobs should skip inline flush")
	}
	if skipInlineFlush(false) {
		t.Fatal("jobs off must still inline-flush even when INGEST_FLUSH_INLINE=false")
	}
}

func TestIngestIdempotencyDefaultOff(t *testing.T) {
	t.Setenv("INGEST_IDEMPOTENCY", "")
	if ingestIdempotencyEnabled() {
		t.Fatal("INGEST_IDEMPOTENCY must default off")
	}
}

func TestIngestIdempotencyEnabledFromEnv(t *testing.T) {
	t.Setenv("INGEST_IDEMPOTENCY", "true")
	if !ingestIdempotencyEnabled() {
		t.Fatal("INGEST_IDEMPOTENCY=true should enable")
	}
}
