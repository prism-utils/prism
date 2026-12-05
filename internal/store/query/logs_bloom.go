package query

import (
	"encoding/json"
	"os"
	"strings"

	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/prism-utils/prism/internal/encoder/bloom"
	"github.com/prism-utils/prism/internal/store/segformat"
)

const bloomMessageParamsKey = "prism.bloom.v1.message.params"

func lineContainsNeedles(q *logQLQuery) []string {
	if q == nil {
		return nil
	}
	var out []string
	for _, f := range q.filters {
		if f.op == logQLEqual && f.value != "" {
			out = append(out, f.value)
		}
	}
	return out
}

func pruneLogsByBloom(files []logFileMeta, needles []string) []logFileMeta {
	if len(needles) == 0 || len(files) == 0 {
		return files
	}
	out := make([]logFileMeta, 0, len(files))
	for _, f := range files {
		if logFileMayContainAll(f.Path, needles) {
			out = append(out, f)
		}
	}
	return out
}

func logFileMayContainAll(path string, needles []string) bool {
	for _, needle := range needles {
		if !logFileMayContain(path, needle) {
			return false
		}
	}
	return true
}

func logFileMayContain(path, needle string) bool {
	if !segformat.IsParquet(path) {
		return true
	}
	kv, err := readParquetFooterKV(path)
	if err != nil || len(kv) == 0 {
		return true
	}
	rgs := bloomRowGroups(kv)
	if len(rgs) == 0 {
		return true
	}
	ngramN := bloomNgramN(kv[bloomMessageParamsKey])
	for _, rg := range rgs {
		if rowGroupMayContain(kv, rg, needle, ngramN) {
			return true
		}
	}
	return false
}

func bloomRowGroups(kv map[string]string) []int {
	seen := map[int]struct{}{}
	var rgs []int
	for k := range kv {
		rg, ok := bloomRowGroupIndex(k)
		if !ok {
			continue
		}
		if _, dup := seen[rg]; dup {
			continue
		}
		seen[rg] = struct{}{}
		rgs = append(rgs, rg)
	}
	return rgs
}

func bloomRowGroupIndex(key string) (int, bool) {
	const tokenPfx = "prism.bloom.v1.message.tokens.rg" //nolint:gosec // G101: parquet footer key prefix, not a credential.
	const ngramPfx = "prism.bloom.v1.message.ngram.rg"
	var rest string
	switch {
	case strings.HasPrefix(key, tokenPfx):
		rest = strings.TrimPrefix(key, tokenPfx)
	case strings.HasPrefix(key, ngramPfx):
		rest = strings.TrimPrefix(key, ngramPfx)
	default:
		return 0, false
	}
	n := 0
	if rest == "" {
		return 0, false
	}
	for i := 0; i < len(rest); i++ {
		if rest[i] < '0' || rest[i] > '9' {
			return 0, false
		}
		n = n*10 + int(rest[i]-'0')
	}
	return n, true
}

func bloomNgramN(paramsJSON string) int {
	if paramsJSON == "" {
		return 3
	}
	var p bloom.Params
	if err := json.Unmarshal([]byte(paramsJSON), &p); err != nil || p.NgramN < 2 {
		return 3
	}
	return p.NgramN
}

func rowGroupMayContain(kv map[string]string, rg int, needle string, ngramN int) bool {
	tokenKey := "prism.bloom.v1.message.tokens.rg" + itoa(rg)
	ngramKey := "prism.bloom.v1.message.ngram.rg" + itoa(rg)
	tokenBlob := kv[tokenKey]
	ngramBlob := kv[ngramKey]
	if tokenBlob == "" && ngramBlob == "" {
		return true
	}
	if tokenBlob != "" {
		filt, err := bloom.Unmarshal(tokenBlob)
		if err != nil {
			return true
		}
		for _, tok := range bloom.TokenizeWords(needle) {
			if !filt.Contains(tok) {
				return false
			}
		}
	}
	if ngramBlob != "" {
		filt, err := bloom.Unmarshal(ngramBlob)
		if err != nil {
			return true
		}
		grams := bloom.TokenizeTrigrams(needle, ngramN)
		if len(grams) == 0 {
			return true
		}
		for _, g := range grams {
			if !filt.Contains(g) {
				return false
			}
		}
	}
	return true
}

func readParquetFooterKV(path string) (map[string]string, error) {
	f, err := os.Open(path) //nolint:gosec // G304: path is a tenant-validated log segment.
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	rdr, err := file.NewParquetReader(f)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rdr.Close() }()
	meta := rdr.MetaData().KeyValueMetadata()
	if meta == nil {
		return map[string]string{}, nil
	}
	out := make(map[string]string, meta.Len())
	for _, k := range meta.Keys() {
		if v := meta.FindValue(k); v != nil {
			out[k] = *v
		}
	}
	return out, nil
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [16]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
