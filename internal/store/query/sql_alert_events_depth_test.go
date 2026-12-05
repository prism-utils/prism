package query

import (
	"fmt"
	"strings"
	"testing"
)

func TestAlertEventsViewSQLConstantDepthUnder1100Files(t *testing.T) {
	const n = 1100
	files := make([]string, n)
	for i := 0; i < n; i++ {
		files[i] = fmt.Sprintf("/data/live-demo/alerts/alert-events/%d-abcd.parquet", i+1)
	}
	sqlText := alertEventsViewBody(files)
	if got := strings.Count(strings.ToUpper(sqlText), "UNION ALL"); got >= 50 {
		t.Fatalf("UNION ALL count = %d (want < 50); sql must use list read_parquet, not per-file UNION", got)
	}
	if !strings.Contains(sqlText, "read_parquet([") {
		t.Fatalf("expected list read_parquet, got: %s", truncate(sqlText, 200))
	}
	if !strings.Contains(sqlText, "union_by_name=true") {
		t.Fatalf("expected union_by_name so schema drift does not 400, got: %s", truncate(sqlText, 200))
	}
	if !strings.Contains(sqlText, alertEventsSelectCols) {
		t.Fatalf("expected projected alert_events columns, got: %s", truncate(sqlText, 200))
	}
}

func TestAlertEventsViewSQLEmptyIsTypedStub(t *testing.T) {
	sqlText := alertEventsViewBody(nil)
	if sqlText != emptyAlertEventsViewSQL {
		t.Fatalf("empty body = %q, want typed stub", sqlText)
	}
}
