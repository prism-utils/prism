package query

import (
	"net/http"
	"path/filepath"

	"github.com/prometheus/prometheus/model/labels"

	storeingest "github.com/prism-utils/prism/internal/store/ingest"
	"github.com/prism-utils/prism/internal/store/metricsmeta"
	storetenant "github.com/prism-utils/prism/internal/store/tenant"
)

func matchersEqualityOnly(sets [][]*labels.Matcher) bool {
	for _, ms := range matcherSetsOrNil(sets) {
		for _, m := range ms {
			if m == nil || m.Type != labels.MatchEqual {
				return false
			}
		}
	}
	return true
}

func seriesOverlaps(rec metricsmeta.SeriesRecord, mint, maxt int64) bool {
	if rec.MinMs == 0 && rec.MaxMs == 0 {
		return true
	}
	return rec.MaxMs >= mint && rec.MinMs <= maxt
}

func (h *promQLHandler) loadMetricsLabelIndex(w http.ResponseWriter, r *http.Request) (metricsmeta.LabelIndex, bool, bool) {
	ns := r.PathValue("ns")
	if !storeingest.ValidateTenant(ns) {
		http.Error(w, storetenant.UnknownTenantBody, http.StatusNotFound)
		return metricsmeta.LabelIndex{}, false, true
	}
	if _, err := resolveSandboxTenantRoot(h.cfg.DataDir, filepath.Join(h.cfg.DataDir, ns)); err != nil {
		http.Error(w, storetenant.UnknownTenantBody, http.StatusNotFound)
		return metricsmeta.LabelIndex{}, false, true
	}
	idx, err := metricsmeta.EnsureLabelIndex(r.Context(), h.cfg.DataDir, h.cfg.ColdDir, ns)
	if err != nil {
		h.logger.Error("metrics label index", "ns", ns, "err", err)
		return metricsmeta.LabelIndex{}, false, false
	}
	idx, err = metricsmeta.OverlayHot(r.Context(), h.cfg.DataDir, ns, idx)
	if err != nil {
		h.logger.Error("metrics label index overlay", "ns", ns, "err", err)
		return metricsmeta.LabelIndex{}, false, false
	}
	return idx, true, false
}

func forEachIndexSeries(idx metricsmeta.LabelIndex, sets [][]*labels.Matcher, mint, maxt int64, fn func(labels.Labels) bool) bool {
	for _, ms := range matcherSetsOrNil(sets) {
		for _, rec := range idx.Series {
			if !seriesOverlaps(rec, mint, maxt) {
				continue
			}
			lbls, err := parseSeriesLabels(rec.Name, rec.Text)
			if err != nil {
				return false
			}
			if !matchesAll(lbls, ms) {
				continue
			}
			if !fn(lbls) {
				return true
			}
		}
	}
	return true
}

func indexLabelNames(idx metricsmeta.LabelIndex, sets [][]*labels.Matcher, mint, maxt int64, limit int) ([]string, bool) {
	seen := map[string]struct{}{}
	ok := forEachIndexSeries(idx, sets, mint, maxt, func(lbls labels.Labels) bool {
		lbls.Range(func(l labels.Label) { seen[l.Name] = struct{}{} })
		return limit <= 0 || len(seen) < limit
	})
	if !ok {
		return nil, false
	}
	return capSorted(seen, limit), true
}

func indexLabelValues(idx metricsmeta.LabelIndex, name string, sets [][]*labels.Matcher, mint, maxt int64, limit int) ([]string, bool) {
	seen := map[string]struct{}{}
	ok := forEachIndexSeries(idx, sets, mint, maxt, func(lbls labels.Labels) bool {
		lbls.Range(func(l labels.Label) {
			if l.Name == name {
				seen[l.Value] = struct{}{}
			}
		})
		return limit <= 0 || len(seen) < limit
	})
	if !ok {
		return nil, false
	}
	return capSorted(seen, limit), true
}

func indexSeries(idx metricsmeta.LabelIndex, sets [][]*labels.Matcher, mint, maxt int64, limit int) ([]map[string]string, bool) {
	seen := map[string]struct{}{}
	out := []map[string]string{}
	ok := forEachIndexSeries(idx, sets, mint, maxt, func(lbls labels.Labels) bool {
		key := lbls.String()
		if _, dup := seen[key]; dup {
			return true
		}
		seen[key] = struct{}{}
		out = append(out, lbls.Map())
		return limit <= 0 || len(out) < limit
	})
	if !ok {
		return nil, false
	}
	return out, true
}
