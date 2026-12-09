package engine

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOpenTenant_setsTempDirectoryUnderOSTempDirWhenCapsUnset(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	te, err := openTenant(dir, testTenant, Config{DataDir: dir})
	require.NoError(t, err)
	t.Cleanup(func() { closeTenantDB(te) })

	var got string
	err = te.db.QueryRowContext(context.Background(), "SELECT current_setting('temp_directory')").Scan(&got)
	require.NoError(t, err)
	want := filepath.Join(filepath.Clean(os.TempDir()), "duckdb-engine")
	require.Equal(t, want, filepath.Clean(got), "caps unset must still SET temp_directory under TMPDIR")
}

func TestOpenTenant_unsetThreadsPreservesDefault(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	te, err := openTenant(dir, testTenant, Config{DataDir: dir})
	require.NoError(t, err)
	t.Cleanup(func() { closeTenantDB(te) })

	var threads string
	err = te.db.QueryRowContext(context.Background(), "SELECT current_setting('threads')").Scan(&threads)
	require.NoError(t, err)
	n, err := strconv.Atoi(threads)
	require.NoError(t, err)
	require.Positive(t, n, "unset config should leave DuckDB default threads")
}

func TestOpenTenant_appliedThreadsSetting(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	const want = 2
	te, err := openTenant(dir, testTenant, Config{DataDir: dir, Threads: want})
	require.NoError(t, err)
	t.Cleanup(func() { closeTenantDB(te) })

	var threads string
	err = te.db.QueryRowContext(context.Background(), "SELECT current_setting('threads')").Scan(&threads)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(want), threads)
}

func TestEngineWithThreads_appliedAtOpen(t *testing.T) {
	t.Parallel()
	start := testNow(t)
	e := New(Config{DataDir: t.TempDir(), HotWindow: time.Minute, Threads: 3}, start)
	t.Cleanup(func() { _ = e.Close() })

	var threads string
	err := e.WithRead(testTenant, func(db *sql.DB) error {
		return db.QueryRowContext(context.Background(), "SELECT current_setting('threads')").Scan(&threads)
	})
	require.NoError(t, err)
	require.Equal(t, "3", threads)
}

func TestOpenTenant_appliedMemoryLimitSetting(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	teLarge, err := openTenant(dir, testTenant+"-large", Config{DataDir: dir, MemoryLimit: "1024MB"})
	require.NoError(t, err)
	t.Cleanup(func() { closeTenantDB(teLarge) })
	teSmall, err := openTenant(dir, testTenant+"-small", Config{DataDir: dir, MemoryLimit: "128MB"})
	require.NoError(t, err)
	t.Cleanup(func() { closeTenantDB(teSmall) })

	var largeLimit, smallLimit string
	err = teLarge.db.QueryRowContext(context.Background(), "SELECT current_setting('memory_limit')").Scan(&largeLimit)
	require.NoError(t, err)
	err = teSmall.db.QueryRowContext(context.Background(), "SELECT current_setting('memory_limit')").Scan(&smallLimit)
	require.NoError(t, err)
	require.NotEmpty(t, largeLimit)
	require.NotEmpty(t, smallLimit)
	require.NotEqual(t, smallLimit, largeLimit, "memory_limit should reflect configured cap")
}

func TestOpenTenant_unsetMemoryLimitPreservesDefault(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	teUnset, err := openTenant(dir, testTenant+"-unset", Config{DataDir: dir})
	require.NoError(t, err)
	t.Cleanup(func() { closeTenantDB(teUnset) })
	teSet, err := openTenant(dir, testTenant+"-set", Config{DataDir: dir, MemoryLimit: "128MB"})
	require.NoError(t, err)
	t.Cleanup(func() { closeTenantDB(teSet) })

	var unsetLimit, setLimit string
	err = teUnset.db.QueryRowContext(context.Background(), "SELECT current_setting('memory_limit')").Scan(&unsetLimit)
	require.NoError(t, err)
	err = teSet.db.QueryRowContext(context.Background(), "SELECT current_setting('memory_limit')").Scan(&setLimit)
	require.NoError(t, err)
	require.NotEqual(t, setLimit, unsetLimit, "unset config should leave DuckDB default memory_limit")
}

func testNow(t *testing.T) func() time.Time {
	t.Helper()
	clk := testClock(t)
	return func() time.Time { return clk() }
}

func testClock(t *testing.T) func() time.Time {
	t.Helper()
	start := time.Unix(1700000000, 0).UTC()
	return func() time.Time { return start }
}
