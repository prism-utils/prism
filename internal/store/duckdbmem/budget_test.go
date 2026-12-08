package duckdbmem

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSplitBudget_768WriterEnginePlusEphemeralFits90Percent(t *testing.T) {
	t.Parallel()
	engine, ephemeral := SplitBudget("307MB", "")
	require.Equal(t, "205MB", engine)
	require.Equal(t, "102MB", ephemeral)

	// 768Mi cgroup, apps 35/40/25: GOMEMLIMIT=268MiB, DuckDB total=307MB.
	// engine 205MB + ephemeral 102MB + 268MiB = 561Mi < 0.90*768Mi (691Mi).
	const gomem = 268 * 1024 * 1024
	engineB := int64(205) * 1_000_000
	ephB := int64(102) * 1_000_000
	peak := engineB + ephB + gomem
	limit90 := int64(768*1024*1024) * 90 / 100
	require.LessOrEqual(t, peak, limit90)
}

func TestSplitBudget_overrideClampedToHalf(t *testing.T) {
	t.Parallel()
	engine, ephemeral := SplitBudget("307MB", "64MB")
	require.Equal(t, "243MB", engine)
	require.Equal(t, "64MB", ephemeral)

	engine, ephemeral = SplitBudget("307MB", "200MB")
	require.Equal(t, "154MB", engine)
	require.Equal(t, "153MB", ephemeral)
}

func TestSplitBudget_unsetTotalStillCapsEphemeral(t *testing.T) {
	t.Parallel()
	engine, ephemeral := SplitBudget("", "")
	require.Empty(t, engine)
	require.Equal(t, "128MB", ephemeral)

	engine, ephemeral = SplitBudget("", "96MB")
	require.Empty(t, engine)
	require.Equal(t, "96MB", ephemeral)
}
