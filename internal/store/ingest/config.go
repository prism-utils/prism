package ingest

import "time"

// AuthMode selects how ingest requests are authenticated.
type AuthMode string

// Auth mode constants for ingest configuration.
const (
	AuthNone          AuthMode = "none"
	AuthBearer        AuthMode = "bearer"
	AuthMTLS          AuthMode = "mtls"
	AuthTrustedHeader AuthMode = "trusted-header"
)

// Config holds ingest validation and auth settings shared by HTTP and Flight.
type Config struct {
	AllowedArtifacts []string
	MaxBodyBytes     int64
	IngestToken      string
	AuthMode         AuthMode
	RoutePrefix      string
	// MaxSeriesPerTenant caps distinct (__name__, labels) in hot ∪ this window
	// for metrics artifacts only. 0 disables. New series over the cap are
	// dropped from the window; a window of only overflowing new series is 429.
	MaxSeriesPerTenant int64
	// MaxIngestBytesPerTenantPerMin is a per-tenant token bucket that refills
	// to this many accepted metrics ingest bytes each minute. 0 disables.
	// Over limit → 429. Logs and alert-events are not metered.
	MaxIngestBytesPerTenantPerMin int64
	Drop                          DropRecorder
	// Bytes is the token bucket. Nil until limits are enabled.
	Bytes *byteRate
	// Now overrides the clock for tests. Nil uses time.Now.
	Now func() time.Time
}
