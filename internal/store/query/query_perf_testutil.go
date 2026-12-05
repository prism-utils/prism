package query

import (
	"net/url"
	"strconv"
	"time"
)

const (
	flightTenant = "promql-tenant-a"
	bloomTenant  = "user-loki-3c1d"
)

var (
	flightBase = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	bloomBase  = time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
)

func bloomRangeURL(base, tenant, expr string) string {
	return base + "/" + tenant + "/loki/api/v1/query_range" +
		"?query=" + url.QueryEscape(expr) +
		"&start=" + strconv.FormatInt(bloomBase.Add(-time.Hour).UnixNano(), 10) +
		"&end=" + strconv.FormatInt(bloomBase.Add(2*time.Hour).UnixNano(), 10)
}
