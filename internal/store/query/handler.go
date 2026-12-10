package query

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/prism-utils/prism/internal/store/engine"
	"github.com/prism-utils/prism/internal/store/httperr"
	storeingest "github.com/prism-utils/prism/internal/store/ingest"
	storetenant "github.com/prism-utils/prism/internal/store/tenant"
)

// Config holds query HTTP settings.
type Config struct {
	DataDir     string
	ColdDir     string
	RoutePrefix string
	ExposeSQL   bool
	HotOnly     bool
	HotWindow   time.Duration
	// RunJobs selects the live query handle on a writer. A replica must leave
	// this false so GET /query never opens engine.duckdb.
	RunJobs bool
}

// QueryRoutePattern returns the ServeMux pattern for the query GET route.
func QueryRoutePattern(prefix string) string {
	prefix = strings.TrimSuffix(prefix, "/")
	if prefix == "" {
		return "GET /{ns}/query"
	}
	return "GET " + prefix + "/{ns}/query"
}

// Handler serves GET query requests under the engine read lock.
func Handler(cfg *Config, eng *engine.Engine, logger *slog.Logger) http.Handler {
	b := &Builder{DataDir: cfg.DataDir, ColdDir: cfg.ColdDir, HotOnly: cfg.HotOnly, HotWindow: cfg.HotWindow}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ns := r.PathValue("ns")
		if !storeingest.ValidateTenant(ns) {
			http.Error(w, storetenant.UnknownTenantBody, http.StatusNotFound)
			return
		}

		startRaw := r.URL.Query().Get("start")
		endRaw := r.URL.Query().Get("end")
		if startRaw == "" || endRaw == "" {
			http.Error(w, "start and end required", http.StatusBadRequest)
			return
		}
		start, err := time.Parse(time.RFC3339, startRaw)
		if err != nil {
			http.Error(w, "invalid start", http.StatusBadRequest)
			return
		}
		end, err := time.Parse(time.RFC3339, endRaw)
		if err != nil {
			http.Error(w, "invalid end", http.StatusBadRequest)
			return
		}
		step := r.URL.Query().Get("step")

		if _, err := os.Stat(filepath.Join(cfg.DataDir, ns)); err != nil { //nolint:gosec // G703: ns validated by ValidateTenant before join
			if os.IsNotExist(err) {
				http.Error(w, "bad query", http.StatusBadRequest)
				return
			}
			logger.Error("query stat tenant root", "ns", ns, "err", err)
			http.Error(w, "query failed", http.StatusInternalServerError)
			return
		}

		var payload []byte
		ctx := r.Context()
		req := &Request{
			Tenant: ns,
			Start:  start.UTC(),
			End:    end.UTC(),
			Step:   step,
		}
		var runErr error
		if cfg.RunJobs {
			//nolint:contextcheck // query callback receives *sql.DB only; request ctx is captured above.
			runErr = eng.WithQuery(ns, func(db *sql.DB) error {
				sqlText, args, buildErr := b.BuildSQLWithDB(ctx, req, db)
				if buildErr != nil {
					return buildErr
				}
				rows, execErr := Execute(ctx, db, sqlText, args)
				if execErr != nil {
					return execErr
				}
				var encErr error
				payload, encErr = ToJSON(rows, cfg.ExposeSQL, sqlText)
				return encErr
			})
		} else {
			runErr = queryReplicaFileOnly(ctx, cfg, ns, req, &payload)
		}
		if runErr != nil {
			if httperr.IsCanceled(runErr) || httperr.IsCanceled(ctx.Err()) {
				httperr.Write(w)
				return
			}
			if isBadQueryErr(runErr) {
				http.Error(w, "bad query", http.StatusBadRequest)
				return
			}
			logger.Error("query failed", "ns", ns, "err", runErr)
			http.Error(w, "query failed", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(payload); err != nil {
			logger.Error("query write failed", "ns", ns, "err", err)
		}
	})
}

func queryReplicaFileOnly(ctx context.Context, cfg *Config, ns string, req *Request, payload *[]byte) error {
	tenantRoot := filepath.Join(cfg.DataDir, ns)
	conn, cleanup, err := prepareMetricsSandbox(ctx, tenantRoot, &metricsOpenOpts{
		HotOnly:   cfg.HotOnly,
		Start:     req.Start,
		End:       req.End,
		HotWindow: cfg.HotWindow,
		ColdDir:   cfg.ColdDir,
	}, sandboxLimits{ColdDir: cfg.ColdDir})
	if err != nil {
		return err
	}
	defer cleanup()
	sqlText := `SELECT * FROM metrics WHERE ts >= ? AND ts < ? ORDER BY ts`
	rows, err := Execute(ctx, conn, sqlText, []any{req.Start, req.End})
	if err != nil {
		return err
	}
	body, err := ToJSON(rows, cfg.ExposeSQL, sqlText)
	if err != nil {
		return err
	}
	*payload = body
	return nil
}

func isBadQueryErr(err error) bool {
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	var pathErr *os.PathError
	if errors.As(err, &pathErr) && os.IsNotExist(pathErr.Err) {
		return true
	}
	return strings.Contains(err.Error(), "tenant root")
}
