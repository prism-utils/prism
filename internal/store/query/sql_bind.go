package query

import (
	"strings"
	"unicode"
)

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
	seen := map[string]struct{}{}
	for _, n := range b.mats {
		if _, ok := allow[n]; !ok {
			continue
		}
		if _, dup := seen[n]; dup {
			continue
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	return out
}

// parseSandboxBind reports which sandbox relations userSQL names. ok is false
// when the parse is unsure; callers then bind every view.
func parseSandboxBind(userSQL string, matNames []string) (sandboxBind, bool) {
	s := stripStringLiterals(stripSQLComments(strings.TrimSpace(userSQL)))
	s = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(s), ";"))
	if s == "" {
		return sandboxBind{all: true}, false
	}
	tokens := sqlBindTokens(s)
	if len(tokens) == 0 {
		return sandboxBind{all: true}, false
	}
	ctes := cteNames(tokens)
	matSet := make(map[string]struct{}, len(matNames))
	for _, n := range matNames {
		matSet[strings.ToLower(n)] = struct{}{}
	}

	var b sandboxBind
	found := false
	unsure := false
	for i := 0; i < len(tokens); i++ {
		if !isRelationKeyword(tokens[i]) {
			continue
		}
		i++
		for i < len(tokens) {
			if tokens[i] == "(" {
				i = skipTokenParens(tokens, i)
				i = skipSQLAlias(tokens, i)
				if i < len(tokens) && tokens[i] == "," {
					unsure = true
				}
				break
			}
			name := unquoteBindIdent(tokens[i])
			if name == "" || name == "," || name == ")" {
				unsure = true
				break
			}
			okName, known := classifyBindName(&b, matSet, ctes, name)
			if !okName {
				unsure = true
				break
			}
			if known {
				found = true
			}
			i++
			i = skipSQLAlias(tokens, i)
			if i < len(tokens) && tokens[i] == "," {
				i++
				continue
			}
			break
		}
		if unsure {
			break
		}
		i--
	}
	if unsure || !found {
		return sandboxBind{all: true}, false
	}
	return b, true
}

func classifyBindName(b *sandboxBind, matSet, ctes map[string]struct{}, name string) (ok, known bool) {
	lower := strings.ToLower(name)
	if _, skip := ctes[lower]; skip {
		return true, false
	}
	switch {
	case lower == sandboxMetricsView:
		b.metrics = true
		return true, true
	case lower == sandboxLogsView || lower == sandboxLogsRawView ||
		lower == sandboxLogsTemplateView || lower == sandboxLogsSummaryView:
		b.logs = true
		return true, true
	case lower == sandboxAlertEventsView:
		b.alertEvents = true
		return true, true
	case strings.HasPrefix(lower, "mat_"):
		matName := strings.TrimPrefix(lower, "mat_")
		if len(matSet) > 0 {
			if _, allow := matSet[matName]; !allow {
				return false, false
			}
		}
		b.mats = append(b.mats, matName)
		return true, true
	default:
		return false, false
	}
}

func skipSQLAlias(tokens []string, i int) int {
	if i >= len(tokens) {
		return i
	}
	if strings.EqualFold(tokens[i], "AS") {
		if i+1 < len(tokens) {
			return i + 2
		}
		return i + 1
	}
	switch strings.ToUpper(tokens[i]) {
	case "FROM", "JOIN", "WHERE", "GROUP", "ORDER", "LIMIT", "UNION",
		"HAVING", "ON", "USING", "LEFT", "RIGHT", "INNER", "CROSS", "FULL",
		"NATURAL", "WINDOW", "QUALIFY", "EXCEPT", "INTERSECT", ",", ")":
		return i
	}
	if tokens[i] == "(" {
		return i
	}
	return i + 1
}

func isRelationKeyword(tok string) bool {
	switch strings.ToUpper(tok) {
	case "FROM", "JOIN":
		return true
	default:
		return false
	}
}

func unquoteBindIdent(tok string) string {
	if len(tok) >= 2 {
		switch tok[0] {
		case '"', '`':
			if tok[len(tok)-1] == tok[0] {
				return tok[1 : len(tok)-1]
			}
		}
	}
	return tok
}

func cteNames(tokens []string) map[string]struct{} {
	out := map[string]struct{}{}
	if len(tokens) == 0 || !strings.EqualFold(tokens[0], "WITH") {
		return out
	}
	i := 1
	for i < len(tokens) {
		if strings.EqualFold(tokens[i], "SELECT") {
			break
		}
		name := unquoteBindIdent(tokens[i])
		if name == "" || name == "(" || name == ")" || name == "," {
			i++
			continue
		}
		if i+1 < len(tokens) && strings.EqualFold(tokens[i+1], "AS") {
			out[strings.ToLower(name)] = struct{}{}
			i += 2
			if i < len(tokens) && tokens[i] == "(" {
				i = skipTokenParens(tokens, i)
			}
			if i < len(tokens) && tokens[i] == "," {
				i++
			}
			continue
		}
		i++
	}
	return out
}

func skipTokenParens(tokens []string, i int) int {
	if i >= len(tokens) || tokens[i] != "(" {
		return i
	}
	depth := 0
	for i < len(tokens) {
		switch tokens[i] {
		case "(":
			depth++
		case ")":
			depth--
			i++
			if depth == 0 {
				return i
			}
			continue
		}
		i++
	}
	return i
}

func sqlBindTokens(s string) []string {
	var out []string
	i := 0
	for i < len(s) {
		r := rune(s[i])
		if unicode.IsSpace(r) {
			i++
			continue
		}
		if s[i] == '(' || s[i] == ')' || s[i] == ',' {
			out = append(out, s[i:i+1])
			i++
			continue
		}
		if s[i] == '"' || s[i] == '`' {
			j := skipSQLIdent(s, i)
			out = append(out, s[i:j])
			i = j
			continue
		}
		if isSQLIdentChar(s[i]) {
			j := i
			for j < len(s) && isSQLIdentChar(s[j]) {
				j++
			}
			out = append(out, s[i:j])
			i = j
			continue
		}
		i++
	}
	return out
}
