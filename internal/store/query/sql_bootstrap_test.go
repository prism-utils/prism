package query

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	duckdb "github.com/marcboeker/go-duckdb/v2"
)

func TestBundledDuckDBVersionAtLeast12(t *testing.T) {
	t.Parallel()
	connector, err := duckdb.NewConnector(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() {
		_ = db.Close()
		_ = connector.Close()
	})
	var version string
	if err := db.QueryRowContext(context.Background(), "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("bundled DuckDB: %s", version)
	if !duckDBVersionAtLeast(version, 1, 2) {
		t.Fatalf("version=%q want DuckDB >= 1.2", version)
	}
}

func duckDBVersionAtLeast(version string, major, minor int) bool {
	var gotMajor, gotMinor int
	if _, err := fmt.Sscanf(version, "v%d.%d", &gotMajor, &gotMinor); err != nil {
		if _, err := fmt.Sscanf(version, "%d.%d", &gotMajor, &gotMinor); err != nil {
			return false
		}
	}
	if gotMajor > major {
		return true
	}
	if gotMajor == major && gotMinor >= minor {
		return true
	}
	return false
}

func TestApplySandboxBootstrap_setsAllowedDirectories(t *testing.T) {
	t.Parallel()
	tenantRoot := t.TempDir()
	absRoot, err := filepath.Abs(tenantRoot)
	if err != nil {
		t.Fatal(err)
	}
	connector, err := duckdb.NewConnector(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		_ = db.Close()
		_ = connector.Close()
	})

	if err := applySandboxBootstrap(context.Background(), conn, absRoot, sandboxLimits{}); err != nil {
		t.Fatal(err)
	}
	var dirs any
	if err := conn.QueryRowContext(context.Background(), "SELECT current_setting('allowed_directories')").Scan(&dirs); err != nil {
		t.Fatal(err)
	}
	dirText := fmt.Sprint(dirs)
	if !strings.Contains(dirText, absRoot) {
		t.Fatalf("allowed_directories=%q want %q", dirText, absRoot)
	}
}

func TestApplySandboxLoad_setsTempDirectoryUnderOSTempDir(t *testing.T) {
	t.Parallel()
	connector, err := duckdb.NewConnector(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		_ = db.Close()
		_ = connector.Close()
	})

	if err := applySandboxLoad(context.Background(), conn, sandboxLimits{}); err != nil {
		t.Fatal(err)
	}
	var got string
	if err := conn.QueryRowContext(context.Background(), "SELECT current_setting('temp_directory')").Scan(&got); err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(filepath.Clean(os.TempDir()), "duckdb-sql")
	if filepath.Clean(got) != want {
		t.Fatalf("temp_directory=%q want %q", got, want)
	}
	var order string
	if err := conn.QueryRowContext(context.Background(), "SELECT current_setting('preserve_insertion_order')").Scan(&order); err != nil {
		t.Fatal(err)
	}
	if !strings.EqualFold(order, "false") {
		t.Fatalf("preserve_insertion_order=%q want false", order)
	}
}

func TestApplySandboxLoad_promQLAllowsBoundedSpill(t *testing.T) {
	t.Parallel()
	connector, err := duckdb.NewConnector(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		_ = db.Close()
		_ = connector.Close()
	})

	if err := applySandboxLoad(context.Background(), conn, sandboxLimits{
		AllowTempSpill: true,
		MemoryLimit:    "64MB",
	}); err != nil {
		t.Fatal(err)
	}
	var size string
	if err := conn.QueryRowContext(context.Background(), "SELECT current_setting('max_temp_directory_size')").Scan(&size); err != nil {
		t.Fatal(err)
	}
	got := strings.TrimSpace(size)
	if strings.HasPrefix(got, "0") {
		t.Fatalf("max_temp_directory_size=%q; PromQL sandbox must allow spill", size)
	}
}

func TestLabelPairContainsDoesNotMatchSuffixKey(t *testing.T) {
	t.Parallel()
	connector, err := duckdb.NewConnector(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() {
		_ = db.Close()
		_ = connector.Close()
	})
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE t (labels VARCHAR)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO t VALUES ('pod_namespace="ns-a"'), ('namespace="ns-a"'), ('id="/",namespace="ns-a"')`); err != nil {
		t.Fatal(err)
	}
	var n int
	q := `SELECT count(*) FROM t WHERE contains(',' || COALESCE(labels, '') || ',', ',' || ? || ',')`
	if err := db.QueryRowContext(ctx, q, `namespace="ns-a"`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("contains matched %d rows, want 2 (not pod_namespace)", n)
	}
}

func TestApplySandboxLoad_keepsMaxTempDirectorySizeZero(t *testing.T) {
	t.Parallel()
	connector, err := duckdb.NewConnector(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		_ = db.Close()
		_ = connector.Close()
	})

	if err := applySandboxLoad(context.Background(), conn, sandboxLimits{}); err != nil {
		t.Fatal(err)
	}
	var size string
	if err := conn.QueryRowContext(context.Background(), "SELECT current_setting('max_temp_directory_size')").Scan(&size); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(strings.TrimSpace(size), "0") {
		t.Fatalf("max_temp_directory_size=%q want 0B", size)
	}
}

func TestApplySandboxBootstrap_appliesThreads(t *testing.T) {
	t.Parallel()
	tenantRoot := t.TempDir()
	connector, err := duckdb.NewConnector(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		_ = db.Close()
		_ = connector.Close()
	})

	const want = 2
	if err := applySandboxBootstrap(context.Background(), conn, tenantRoot, sandboxLimits{Threads: want}); err != nil {
		t.Fatal(err)
	}
	var threads string
	if err := conn.QueryRowContext(context.Background(), "SELECT current_setting('threads')").Scan(&threads); err != nil {
		t.Fatal(err)
	}
	if threads != "2" {
		t.Fatalf("threads=%q want 2", threads)
	}
}
