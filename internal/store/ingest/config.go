package ingest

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
	// MaxSeriesPerTenant caps distinct (__name__, labels) in hot ∪ this window.
	// 0 disables. Over limit → 429, window not landed.
	MaxSeriesPerTenant int64
	// MaxIngestBytesPerTenant caps accepted ingest bytes per tenant for the
	// process lifetime. 0 disables. Over limit → 429.
	MaxIngestBytesPerTenant int64
	Drop                    DropRecorder
	// Bytes is process-lifetime accepted ingest bytes. Nil until limits
	// are enabled; Handler and Flight allocate it once on the pointer.
	Bytes *byteTracker
}
