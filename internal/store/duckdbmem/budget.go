package duckdbmem

import (
	"fmt"

	"github.com/prism-utils/prism/internal/config"
)

// DefaultEphemeralLimit caps in-memory DuckDB when DUCKDB_MEMORY_LIMIT is unset.
const DefaultEphemeralLimit = "128MB"

// SplitBudget derives engine vs extra-instance DuckDB memory_limit strings.
//
// DUCKDB_MEMORY_LIMIT is the total DuckDB budget for the tenant engine plus
// one extra instance (/sql sandbox, COUNT DISTINCT parquet, merge, rollup).
// The extra instance gets one third (or PRISM_EPHEMERAL_DUCKDB_MEMORY), and
// the engine gets the remainder. Extra is clamped to half the budget so the
// engine keeps at least as much as the extra instance.
//
// 768Mi writer (apps 35/40/25): GOMEMLIMIT=268MiB, DuckDB total=307MB,
// engine=205MB, ephemeral=102MB. Peak 205MB+102MB+268MiB ≈ 561Mi, under 90%
// of 768Mi (691Mi).
func SplitBudget(total, ephemeralOverride string) (engine, ephemeral string) {
	totalB := config.ParseByteSizeOrZero(total)
	if totalB <= 0 {
		if ephemeralOverride != "" {
			return total, ephemeralOverride
		}
		return total, DefaultEphemeralLimit
	}
	totalMB := totalB / 1_000_000
	if totalMB < 1 {
		totalMB = 1
	}
	ephMB := totalMB / 3
	if o := config.ParseByteSizeOrZero(ephemeralOverride); o > 0 {
		ephMB = o / 1_000_000
		if ephMB < 1 {
			ephMB = 1
		}
	}
	if ephMB < 1 {
		ephMB = 1
	}
	maxEph := totalMB / 2
	if maxEph < 1 {
		maxEph = 1
	}
	if ephMB > maxEph {
		ephMB = maxEph
	}
	engMB := totalMB - ephMB
	if engMB < 1 {
		engMB = 1
		if ephMB > totalMB-1 && totalMB > 1 {
			ephMB = totalMB - 1
		}
	}
	return fmt.Sprintf("%dMB", engMB), fmt.Sprintf("%dMB", ephMB)
}
