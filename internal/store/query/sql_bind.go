package query

import "strings"

// sandboxBind is the set of sandbox views a /sql request needs. all means the
// parse was unsure, so every view is bound (today's behavior).
type sandboxBind struct {
	metrics     bool
	logs        bool
	alertEvents bool
	mats        []string
	all         bool
}

func (b sandboxBind) bindMetrics() bool     { return b.all || b.metrics }
func (b sandboxBind) bindLogs() bool        { return b.all || b.logs }
func (b sandboxBind) bindAlertEvents() bool { return b.all || b.alertEvents }

func (b sandboxBind) bindMats(configured []string) []string {
	if b.all {
		return configured
	}
	if len(b.mats) == 0 {
		return nil
	}
	allow := map[string]struct{}{}
	for _, n := range configured {
		allow[n] = struct{}{}
	}
	out := make([]string, 0, len(b.mats))
	for _, n := range b.mats {
		if _, ok := allow[n]; ok {
			out = append(out, n)
		}
	}
	return out
}

// parseSandboxBind reports which sandbox relations userSQL names. ok is false
// when the parse is unsure; callers then bind every view.
func parseSandboxBind(userSQL string, matNames []string) (sandboxBind, bool) {
	_ = userSQL
	_ = matNames
	if strings.TrimSpace(userSQL) == "" {
		return sandboxBind{all: true}, false
	}
	// Stub: fail closed until the bind-used-views planner lands.
	return sandboxBind{all: true}, false
}
