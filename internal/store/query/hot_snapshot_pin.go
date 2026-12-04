package query

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

const hotSnapshotPinPrefix = ".read-"

type pinIdent struct {
	dev, ino uint64
}

type sharedHotPin struct {
	path     string
	extraDir string
	err      error
	refs     int
	ready    chan struct{}
}

type hotPinCache struct {
	mu      sync.Mutex
	byIdent map[pinIdent]*sharedHotPin
	byPath  map[string]pinIdent
}

var globalHotPinCache = &hotPinCache{
	byIdent: map[pinIdent]*sharedHotPin{},
	byPath:  map[string]pinIdent{},
}

type hotPins struct {
	paths    []string
	extraDir string
}

func (p hotPins) cleanup() {
	shared := false
	for _, path := range p.paths {
		if globalHotPinCache.releasePath(path) {
			shared = true
			continue
		}
		removePin(path)
	}
	if p.extraDir != "" && !shared {
		_ = os.RemoveAll(p.extraDir) //nolint:gosec // G703: extraDir is a private MkdirTemp the sandbox created
	}
}

func pinHotSnapshotSources(sources []metricsSource) (hotPins, error) {
	out := hotPins{paths: make([]string, 0, 2)}
	for i := range sources {
		base := filepath.Base(sources[i].Path)
		if base != "current.parquet" && base != "current.duckdb" {
			continue
		}
		pin, err := pinHotSnapshotFile(sources[i].Path, &out.extraDir)
		if err != nil {
			out.cleanup()
			return hotPins{}, err
		}
		sources[i].Path = pin
		out.paths = append(out.paths, pin)
	}
	return out, nil
}

func snapshotIdent(path string) (pinIdent, error) {
	fi, err := os.Stat(path) //nolint:gosec // G703: path is a tenant-validated hot snapshot
	if err != nil {
		return pinIdent{}, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || st.Ino == 0 {
		return pinIdent{}, nil
	}
	return pinIdent{dev: uint64(st.Dev), ino: uint64(st.Ino)}, nil //nolint:unconvert // Stat_t width varies by GOARCH
}

func (c *hotPinCache) acquire(src string, extraDir *string) (string, error) {
	ident, err := snapshotIdent(src)
	if err != nil {
		return "", err
	}
	if ident.ino == 0 {
		return pinUniqueHotSnapshot(src, extraDir)
	}

	c.mu.Lock()
	if e, ok := c.byIdent[ident]; ok {
		e.refs++
		c.mu.Unlock()
		<-e.ready
		c.mu.Lock()
		path, pinErr, sharedExtra := e.path, e.err, e.extraDir
		c.mu.Unlock()
		if extraDir != nil && sharedExtra != "" && *extraDir == "" {
			*extraDir = sharedExtra
		}
		if pinErr != nil {
			c.releaseIdent(ident)
			return "", pinErr
		}
		live, liveErr := snapshotIdent(src)
		if liveErr != nil || live != ident {
			c.releaseIdent(ident)
			if liveErr != nil {
				return "", liveErr
			}
			return c.acquire(src, extraDir)
		}
		if _, statErr := os.Stat(path); statErr != nil { //nolint:gosec // G703: path is a pin this process created
			c.releaseIdent(ident)
			return c.acquire(src, extraDir)
		}
		return path, nil
	}
	e := &sharedHotPin{refs: 1, ready: make(chan struct{})}
	c.byIdent[ident] = e
	c.mu.Unlock()

	path, pinErr := pinUniqueHotSnapshot(src, extraDir)
	c.mu.Lock()
	e.path, e.err = path, pinErr
	if extraDir != nil {
		e.extraDir = *extraDir
	}
	if pinErr == nil {
		c.byPath[path] = ident
	} else {
		e.refs--
		if e.refs == 0 {
			delete(c.byIdent, ident)
		}
	}
	close(e.ready)
	c.mu.Unlock()
	if pinErr != nil {
		return "", pinErr
	}
	return path, nil
}

func (c *hotPinCache) releasePath(path string) bool {
	c.mu.Lock()
	ident, ok := c.byPath[path]
	c.mu.Unlock()
	if !ok {
		return false
	}
	c.releaseIdent(ident)
	return true
}

func (c *hotPinCache) releaseIdent(ident pinIdent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.byIdent[ident]
	if !ok {
		return
	}
	e.refs--
	if e.refs > 0 {
		return
	}
	delete(c.byIdent, ident)
	if e.path != "" {
		delete(c.byPath, e.path)
		removePin(e.path)
	}
	if e.extraDir != "" {
		_ = os.RemoveAll(e.extraDir) //nolint:gosec // G703: extraDir is a private MkdirTemp the pin cache created
	}
}

// pinHotSnapshotFile gives the sandbox a path that export rename cannot
// clobber. DuckDB binds parquet footers by path, so a replace mid-scan would
// otherwise mix footer offsets with a new, often empty, file. Concurrent
// sandboxes share one hardlink or one copy of the same inode; the last
// cleanup unlinks it. A replaced live snapshot is a new inode and gets its
// own pin.
func pinHotSnapshotFile(src string, extraDir *string) (string, error) {
	return globalHotPinCache.acquire(src, extraDir)
}

func pinUniqueHotSnapshot(src string, extraDir *string) (string, error) {
	pin, err := linkOrCopyPin(src, filepath.Dir(src))
	if err == nil {
		return pin, nil
	}
	if !isEXDEV(err) && !isNotWritable(err) {
		return "", fmt.Errorf("query: pin hot snapshot: %w", err)
	}
	if isEXDEV(err) {
		pin, copyErr := copyPinBeside(src, filepath.Dir(src))
		if copyErr == nil {
			return pin, nil
		}
		if !isNotWritable(copyErr) {
			return "", copyErr
		}
	}
	return copyPinToTemp(src, extraDir)
}

func linkOrCopyPin(src, dir string) (string, error) {
	ext := filepath.Ext(src)
	for range 8 {
		pin, err := uniquePinPath(dir, ext)
		if err != nil {
			return "", err
		}
		err = os.Link(src, pin)
		if err == nil {
			return pin, nil
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return "", err
	}
	return "", fmt.Errorf("query: pin hot snapshot: name collision")
}

func copyPinBeside(src, dir string) (string, error) {
	ext := filepath.Ext(src)
	for range 8 {
		pin, err := uniquePinPath(dir, ext)
		if err != nil {
			return "", err
		}
		err = copyHotSnapshotFile(src, pin)
		if err == nil {
			return pin, nil
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return "", err
	}
	return "", fmt.Errorf("query: pin hot snapshot: name collision")
}

func copyPinToTemp(src string, extraDir *string) (string, error) {
	if extraDir == nil {
		return "", fmt.Errorf("query: pin hot snapshot: missing temp dir")
	}
	if *extraDir == "" {
		d, err := os.MkdirTemp("", "prism-hotpin-")
		if err != nil {
			return "", fmt.Errorf("query: pin temp: %w", err)
		}
		*extraDir = d
	}
	pin, err := uniquePinPath(*extraDir, filepath.Ext(src))
	if err != nil {
		return "", err
	}
	if err := copyHotSnapshotFile(src, pin); err != nil {
		return "", err
	}
	return pin, nil
}

func uniquePinPath(dir, ext string) (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("query: pin id: %w", err)
	}
	return filepath.Join(dir, hotSnapshotPinPrefix+hex.EncodeToString(buf[:])+ext), nil
}

func isEXDEV(err error) bool {
	return errors.Is(err, syscall.EXDEV)
}

func isNotWritable(err error) bool {
	return errors.Is(err, syscall.EROFS) ||
		errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.EPERM) ||
		errors.Is(err, os.ErrPermission)
}

func copyHotSnapshotFile(src, dst string) error {
	in, err := os.Open(src) //nolint:gosec // G703: src is a tenant-validated hot snapshot path
	if err != nil {
		return fmt.Errorf("query: copy hot snapshot: %w", err)
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) //nolint:gosec // G703: dst is a unique pin path the sandbox created
	if err != nil {
		return fmt.Errorf("query: copy hot snapshot: %w", err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		removePin(dst)
		return fmt.Errorf("query: copy hot snapshot: %w", err)
	}
	if err := out.Close(); err != nil {
		removePin(dst)
		return fmt.Errorf("query: copy hot snapshot: %w", err)
	}
	return nil
}

func removePin(path string) {
	_ = os.Remove(path) //nolint:gosec // G703: path is a unique pin the sandbox created
}

func withPinnedCleanup(cleanup func(), pins hotPins) func() {
	return func() {
		pins.cleanup()
		cleanup()
	}
}
