// Copyright (c) 2012-2016 The Revel Framework Authors, All rights reserved.
// Revel Framework source code and usage is governed by a MIT style
// license that can be found in the LICENSE file.

package cache

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// File backed cache layout:
//
//	<Dir>/
//	  .filecache.lock            advisory lock serializing operations across processes
//	  .tmp-*                     interrupted atomic-write temp files (removed on open)
//	  <encoded-key>.cache        one checksummed, versioned record per key
//	  quarantine/                unreadable records moved here instead of being served
//	  .locks/                    reserved for future per-key locks (currently unused)
//
// Every record is written through a temp file in the same directory followed by
// an atomic rename, so a crash or power loss in the middle of a write can never
// replace the previous good record with a half-written file.
const (
	fileCacheFormatMagic   = "revel-file-cache"
	fileCacheVersion       = 2
	fileCacheLegacyVersion = 1

	fileCacheSuffix   = ".cache"
	fileLockFileName  = ".filecache.lock"
	quarantineDirName = "quarantine"
	tempFilePrefix    = ".tmp-"
)

// Default high-water marks used when a FileCache is created with the simple
// NewFileCache constructor. They are generous enough for the content-site
// detail workload (a few thousand article keys) while still bounding the
// directory. Configure explicit values with WithMaxEntries / WithMaxBytes.
const (
	defaultMaxEntries         = 100000
	defaultMaxBytes     int64 = 512 << 20 // 512 MiB
	defaultLowWatermark       = 0.8
)

// FileCacheConfig configures a file-backed Cache.
type FileCacheConfig struct {
	// Dir is the directory that holds one file per cache key. For a single
	// process it can be a local directory; for the two-machine deployment it
	// must be a shared mount (NFS/SMB/block volume) so both instances operate
	// on the same copy.
	Dir string

	// DefaultExpiration is used for Set calls with DefaultExpiryTime (0).
	// A zero value means entries without an explicit TTL never expire, the
	// same convention as the in-memory cache.
	DefaultExpiration time.Duration

	// MaxEntries is the high-water mark for the number of record files. Zero
	// disables count-based eviction.
	MaxEntries int

	// MaxBytes is the high-water mark for the total size of record files.
	// Zero disables size-based eviction.
	MaxBytes int64

	// LowWatermarkFraction is the fraction of the high water marks that the
	// reaper evicts down to (hysteresis). Values outside (0,1) default to 0.8.
	LowWatermarkFraction float64

	// QuarantineDir overrides the default <Dir>/quarantine directory.
	QuarantineDir string
}

// FileCacheOption mutates a FileCacheConfig.
type FileCacheOption func(*FileCacheConfig)

// WithMaxEntries sets the entry-count high water mark.
func WithMaxEntries(n int) FileCacheOption {
	return func(cfg *FileCacheConfig) { cfg.MaxEntries = n }
}

// WithMaxBytes sets the total-bytes high water mark.
func WithMaxBytes(n int64) FileCacheOption {
	return func(cfg *FileCacheConfig) { cfg.MaxBytes = n }
}

// WithLowWatermarkFraction sets the eviction target fraction of the high marks.
func WithLowWatermarkFraction(f float64) FileCacheOption {
	return func(cfg *FileCacheConfig) { cfg.LowWatermarkFraction = f }
}

// WithQuarantineDir overrides the quarantine directory.
func WithQuarantineDir(dir string) FileCacheOption {
	return func(cfg *FileCacheConfig) { cfg.QuarantineDir = dir }
}

// FileCache is a Cache implementation that persists every entry as an
// individual file. It is safe for concurrent use by goroutines in one process
// and by multiple processes (or two machines mounting the same directory):
// mutations are serialized with an advisory file lock and records are replaced
// atomically.
//
// On-disk records carry a format version and a checksum. Readers accept the
// current format as well as older layouts (including bare Serialize payloads
// and version-1 envelopes); missing optional fields are filled with defaults.
// Unreadable records are moved to the quarantine directory and reported as
// ErrCacheMiss so callers fall back to the source instead of failing the
// request.
type FileCache struct {
	cfg FileCacheConfig

	// index maps a key to the path of a record stored under a non-canonical
	// (usually legacy) file name, discovered by the initial scan.
	index   map[string]string
	indexMu sync.RWMutex
}

// Compile-time check that FileCache implements Cache.
var _ Cache = (*FileCache)(nil)

// fileCacheProcessLocks serializes operations of all FileCache instances in
// this process that share a directory. Cross-process serialization is done
// with flock on the lock file inside withLock.
var fileCacheProcessLocks sync.Map // absolute directory -> *sync.Mutex

// NewFileCache opens (and creates) a file-backed cache rooted at dir. The
// default TTL is used when Set receives DefaultExpiryTime. The simple
// constructor applies generous capacity water marks; use NewFileCacheWithOptions
// to tune them. It never returns an error: directory creation and disk I/O
// problems are surfaced by the Cache methods, mirroring NewInMemoryCache.
func NewFileCache(dir string, defaultExpiration time.Duration) *FileCache {
	cache, err := NewFileCacheWithConfig(FileCacheConfig{
		Dir:                  dir,
		DefaultExpiration:    defaultExpiration,
		MaxEntries:           defaultMaxEntries,
		MaxBytes:             defaultMaxBytes,
		LowWatermarkFraction: defaultLowWatermark,
	})
	if err != nil {
		// Keep a usable instance; withLock retries MkdirAll and reports the
		// failure from each operation.
		return &FileCache{
			cfg:   FileCacheConfig{Dir: dir, DefaultExpiration: defaultExpiration, LowWatermarkFraction: defaultLowWatermark},
			index: map[string]string{},
		}
	}
	return cache
}

// NewDiskCache is an alias for NewFileCache.
func NewDiskCache(dir string, defaultExpiration time.Duration) *FileCache {
	return NewFileCache(dir, defaultExpiration)
}

// DiskCache is an alias type for FileCache.
type DiskCache = FileCache

// NewFileCacheWithOptions creates a FileCache with functional options.
func NewFileCacheWithOptions(dir string, defaultExpiration time.Duration, opts ...FileCacheOption) (*FileCache, error) {
	cfg := FileCacheConfig{
		Dir:                  dir,
		DefaultExpiration:    defaultExpiration,
		LowWatermarkFraction: defaultLowWatermark,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewFileCacheWithConfig(cfg)
}

// NewFileCacheWithConfig creates a FileCache from an explicit config.
func NewFileCacheWithConfig(cfg FileCacheConfig) (*FileCache, error) {
	if strings.TrimSpace(cfg.Dir) == "" {
		return nil, errors.New("revel/cache: file cache directory is required")
	}
	abs, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return nil, err
	}
	cfg.Dir = abs
	if cfg.LowWatermarkFraction <= 0 || cfg.LowWatermarkFraction >= 1 {
		cfg.LowWatermarkFraction = defaultLowWatermark
	}
	if cfg.QuarantineDir == "" {
		cfg.QuarantineDir = filepath.Join(abs, quarantineDirName)
	}
	cache := &FileCache{cfg: cfg, index: map[string]string{}}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.QuarantineDir, 0o755); err != nil {
		return nil, err
	}
	// Recovery at open, serialized by the same advisory lock used by writes:
	// a live writer always holds the lock while its temp file exists, so any
	// temp file swept here was left by a killed/crashed process. Then build
	// the key index from legacy copies already in the directory.
	if err := cache.withLock(func() error {
		cache.removeStaleTempFiles()
		cache.scanIndex()
		return nil
	}); err != nil {
		return nil, err
	}
	return cache, nil
}

// Dir returns the cache root directory.
func (c *FileCache) Dir() string { return c.cfg.Dir }

// QuarantineDir returns the directory that receives unreadable records.
func (c *FileCache) QuarantineDir() string { return c.cfg.QuarantineDir }

// withLock serializes a cache operation across goroutines of this process and
// across processes (or machines sharing the directory) via an advisory flock.
func (c *FileCache) withLock(fn func() error) error {
	if err := os.MkdirAll(c.cfg.Dir, 0o755); err != nil {
		return err
	}
	procMu := fileCacheProcessMutex(c.cfg.Dir)
	procMu.Lock()
	defer procMu.Unlock()

	lockFile, err := os.OpenFile(filepath.Join(c.cfg.Dir, fileLockFileName), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lockFile.Close()
	if err := lockFileExclusive(lockFile); err != nil {
		return err
	}
	defer unlockFileExclusive(lockFile)
	return fn()
}

func fileCacheProcessMutex(dir string) *sync.Mutex {
	actual, _ := fileCacheProcessLocks.LoadOrStore(dir, &sync.Mutex{})
	return actual.(*sync.Mutex)
}

// encodeCacheKey maps an arbitrary cache key to a file name stem that is safe
// on every filesystem and never escapes the cache directory. Short keys made
// of a conservative alphabet keep their readable form; anything longer or
// containing special characters is addressed by a SHA-256 digest.
func encodeCacheKey(key string) string {
	if len(key) <= 128 && cacheKeyIsSafe(key) {
		return key
	}
	sum := sha256.Sum256([]byte(key))
	return "h-" + hex.EncodeToString(sum[:])
}

func cacheKeyIsSafe(key string) bool {
	if key == "" || key == "." || key == ".." {
		return false
	}
	for _, r := range key {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case strings.ContainsRune("._:-", r):
		default:
			return false
		}
	}
	return true
}

func (c *FileCache) keyPath(key string) string {
	return filepath.Join(c.cfg.Dir, encodeCacheKey(key)+fileCacheSuffix)
}

// resolvePath returns the file that currently backs key, preferring the
// canonical name once a new-format write exists and otherwise the legacy path
// discovered by the scan.
func (c *FileCache) resolvePath(key string) string {
	canonical := c.keyPath(key)
	c.indexMu.RLock()
	legacy, indexed := c.index[key]
	c.indexMu.RUnlock()
	if indexed && legacy != canonical {
		if _, err := os.Stat(canonical); err == nil {
			return canonical
		}
		return legacy
	}
	return canonical
}

func (c *FileCache) rememberPath(key, path string) {
	c.indexMu.Lock()
	c.index[key] = path
	c.indexMu.Unlock()
}

func (c *FileCache) forgetKey(key string) {
	c.indexMu.Lock()
	delete(c.index, key)
	c.indexMu.Unlock()
}

// fileRecord is the versioned on-disk envelope. Data carries the bytes
// produced by Serialize, base64 encoded so the file stays JSON-safe.
type fileRecord struct {
	Version   int    `json:"version"`
	Format    string `json:"format,omitempty"`
	Key       string `json:"key"`
	CreatedAt int64  `json:"created_at"` // unix nanoseconds
	UpdatedAt int64  `json:"updated_at"` // unix nanoseconds
	ExpiresAt int64  `json:"expires_at"` // unix nanoseconds; -1 never; 0 unset (legacy, default applies)
	Data      string `json:"data"`       // base64(Serialize(value))
	Checksum  string `json:"checksum"`   // sha256 of the decoded Data bytes
}

const parseStatusOK = 0
const parseStatusRaw = 1
const parseStatusCorrupt = 2

// readRecordFile loads and classifies a record file.
func readRecordFile(path string) (rec *fileRecord, payload []byte, status int, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, parseStatusCorrupt, err
	}
	if rec, payload, ok := decodeCurrentEnvelope(data, filepath.Base(path)); ok {
		return rec, payload, parseStatusOK, nil
	}
	if rec, payload, ok := decodeLegacyEnvelope(data, filepath.Base(path)); ok {
		return rec, payload, parseStatusOK, nil
	}
	// Not an envelope: treat the whole file as a bare Serialize payload from
	// an older writer. Type-aware validation happens in Get/Increment; the
	// cleanup sweep uses plausibleSerializedBytes to spot true garbage.
	return nil, data, parseStatusRaw, nil
}

func decodeCurrentEnvelope(data []byte, baseName string) (*fileRecord, []byte, bool) {
	var rec fileRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, nil, false
	}
	if rec.Version != fileCacheVersion || rec.Data == "" {
		return nil, nil, false
	}
	payload, err := base64.StdEncoding.DecodeString(rec.Data)
	if err != nil {
		return nil, nil, false
	}
	if rec.Checksum != "" {
		sum := sha256.Sum256(payload)
		if rec.Checksum != hex.EncodeToString(sum[:]) {
			return nil, nil, false
		}
	}
	if rec.Key == "" {
		rec.Key = keyFromFileName(baseName)
	}
	return &rec, payload, true
}

// legacyEnvelope covers the variety of version-1-ish JSON wrappers the older
// local copy could have used. Every field is optional so an old file missing
// metadata still decodes and gets defaults applied later.
type legacyEnvelope struct {
	Version   int             `json:"version"`
	V         int             `json:"v"`
	Key       string          `json:"key"`
	K         string          `json:"k"`
	Expire    *int64          `json:"expire"`
	ExpiresAt *int64          `json:"expires_at"`
	Expiry    *int64          `json:"expiry"`
	TTL       *int64          `json:"ttl"`
	ExpiresIn *int64          `json:"expires_in"`
	CreatedAt *int64          `json:"created_at"`
	UpdatedAt *int64          `json:"updated_at"`
	Created   *int64          `json:"created"`
	Updated   *int64          `json:"updated"`
	Checksum  string          `json:"checksum"`
	Data      json.RawMessage `json:"data"`
	Value     json.RawMessage `json:"value"`
	Payload   json.RawMessage `json:"payload"`
	Content   json.RawMessage `json:"content"`
}

func decodeLegacyEnvelope(data []byte, baseName string) (*fileRecord, []byte, bool) {
	var legacy legacyEnvelope
	if err := json.Unmarshal(data, &legacy); err != nil {
		return nil, nil, false
	}
	rawValue := firstRawJSON(legacy.Data, legacy.Value, legacy.Payload, legacy.Content)
	if len(rawValue) == 0 {
		return nil, nil, false
	}
	payload, ok := decodeLegacyValue(rawValue)
	if !ok {
		return nil, nil, false
	}
	if legacy.Checksum != "" {
		sum := sha256.Sum256(payload)
		if legacy.Checksum != hex.EncodeToString(sum[:]) {
			return nil, nil, false
		}
	}
	rec := &fileRecord{
		Version:   fileCacheLegacyVersion,
		Key:       firstNonEmpty(legacy.Key, legacy.K, keyFromFileName(baseName)),
		CreatedAt: firstInt64Value(legacy.CreatedAt, legacy.Created),
		UpdatedAt: firstInt64Value(legacy.UpdatedAt, legacy.Updated),
		ExpiresAt: legacyExpiryNanos(legacy),
		Data:      base64.StdEncoding.EncodeToString(payload),
		Checksum:  legacy.Checksum,
	}
	return rec, payload, true
}

func firstRawJSON(values ...json.RawMessage) json.RawMessage {
	for _, v := range values {
		if len(bytes.TrimSpace(v)) > 0 && string(bytes.TrimSpace(v)) != "null" {
			return v
		}
	}
	return nil
}

// decodeLegacyValue turns a legacy JSON value field into the serialized bytes
// used by the Cache package. Strings are treated as base64 of serialized
// bytes when they decode, otherwise as literal bytes; JSON numbers become
// their ASCII representation (matching Serialize for integers/uints).
func decodeLegacyValue(raw json.RawMessage) ([]byte, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, false
	}
	switch trimmed[0] {
	case '"':
		var text string
		if err := json.Unmarshal(trimmed, &text); err != nil {
			return nil, false
		}
		if decoded, err := base64.StdEncoding.DecodeString(text); err == nil {
			return decoded, true
		}
		if decoded, err := base64.RawStdEncoding.DecodeString(text); err == nil {
			return decoded, true
		}
		if decoded, err := base64.URLEncoding.DecodeString(text); err == nil {
			return decoded, true
		}
		return []byte(text), true
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return append([]byte(nil), trimmed...), true
	default:
		return nil, false
	}
}

func legacyExpiryNanos(legacy legacyEnvelope) int64 {
	if legacy.ExpiresAt != nil {
		return normalizeTimestampNanos(*legacy.ExpiresAt)
	}
	if legacy.Expiry != nil {
		return normalizeTimestampNanos(*legacy.Expiry)
	}
	if legacy.Expire != nil {
		return normalizeTimestampNanos(*legacy.Expire)
	}
	if legacy.TTL != nil {
		return durationFieldToNanos(*legacy.TTL)
	}
	if legacy.ExpiresIn != nil {
		return durationFieldToNanos(*legacy.ExpiresIn)
	}
	return 0 // unset: caller applies the configured default TTL
}

// normalizeTimestampNanos accepts unix seconds or nanoseconds.
func normalizeTimestampNanos(value int64) int64 {
	if value <= 0 {
		return -1
	}
	if value < 1_000_000_000_000 { // before year 2001 in nanos => seconds
		return value * int64(time.Second)
	}
	return value
}

// durationFieldToNanos accepts TTL values in seconds, or nanoseconds for large
// values.
func durationFieldToNanos(value int64) int64 {
	if value <= 0 {
		return -1
	}
	if value > 100_000_000_000 {
		return value
	}
	return value * int64(time.Second)
}

func firstInt64Value(values ...*int64) int64 {
	for _, v := range values {
		if v != nil {
			return *v
		}
	}
	return 0
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// keyFromFileName recovers a key from a legacy file name by stripping known
// record/serialization extensions and the hash prefix.
func keyFromFileName(baseName string) string {
	name := baseName
	for _, ext := range []string{fileCacheSuffix, ".dat", ".bin", ".json", ".gob", ".txt", ".old"} {
		if strings.HasSuffix(name, ext) {
			name = strings.TrimSuffix(name, ext)
			break
		}
	}
	return name
}

// plausibleSerializedBytes reports whether bare bytes could be output of
// Serialize: an ASCII integer, or a structurally valid gob stream. Used by the
// cleanup sweep and CAS operations to tell legacy raw copies apart from
// torn/garbage files when no target type is known.
func plausibleSerializedBytes(data []byte) bool {
	if len(bytes.TrimSpace(data)) == 0 {
		return false
	}
	if _, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64); err == nil {
		return true
	}
	if _, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64); err == nil {
		return true
	}
	var decoded interface{}
	err := gob.NewDecoder(bytes.NewReader(data)).Decode(&decoded)
	if err == nil {
		return true
	}
	// A Serialize gob stream encodes a concrete top-level value; decoding it
	// into interface{} reports a concrete/interface mismatch after the stream
	// itself was parsed successfully. Garbage bytes fail earlier with a
	// framing/read error.
	if strings.Contains(err.Error(), "can only be decoded from remote interface type") {
		return true
	}
	return false
}

// resolveTTL maps the Cache API expiry argument to an effective TTL.
func resolveTTL(defaultTTL, expires time.Duration) time.Duration {
	switch {
	case expires == DefaultExpiryTime:
		return defaultTTL // zero default => never expire, like go-cache
	case expires < 0:
		return -1
	default:
		return expires
	}
}

func expiryToNanos(ttl time.Duration, now time.Time) int64 {
	if ttl < 0 || ttl == 0 {
		return -1
	}
	return now.Add(ttl).UnixNano()
}

func recordIsExpired(rec *fileRecord, now time.Time) bool {
	return rec != nil && rec.ExpiresAt > 0 && rec.ExpiresAt <= now.UnixNano()
}

// buildRecord creates a fresh current-format envelope for payload.
func (c *FileCache) buildRecord(key string, payload []byte, expires time.Duration, now time.Time) *fileRecord {
	ttl := resolveTTL(c.cfg.DefaultExpiration, expires)
	sum := sha256.Sum256(payload)
	return &fileRecord{
		Version:   fileCacheVersion,
		Format:    fileCacheFormatMagic,
		Key:       key,
		CreatedAt: now.UnixNano(),
		UpdatedAt: now.UnixNano(),
		ExpiresAt: expiryToNanos(ttl, now),
		Data:      base64.StdEncoding.EncodeToString(payload),
		Checksum:  hex.EncodeToString(sum[:]),
	}
}

// buildCounterRecord preserves the previous record's expiry when a counter is
// updated, matching memcached/go-cache increment semantics (the TTL is not
// reset). A legacy predecessor is normalized with the configured default TTL.
func (c *FileCache) buildCounterRecord(key string, payload []byte, prev *fileRecord, now time.Time) *fileRecord {
	rec := c.buildRecord(key, payload, DefaultExpiryTime, now)
	if prev != nil {
		if prev.CreatedAt > 0 {
			rec.CreatedAt = prev.CreatedAt
		}
		switch {
		case prev.ExpiresAt == -1:
			rec.ExpiresAt = -1
		case prev.ExpiresAt > 0:
			rec.ExpiresAt = prev.ExpiresAt
		case prev.ExpiresAt == 0:
			if c.cfg.DefaultExpiration > 0 {
				rec.ExpiresAt = now.Add(c.cfg.DefaultExpiration).UnixNano()
			} else {
				rec.ExpiresAt = -1
			}
		}
	}
	return rec
}

// writeRecordAtomic persists rec to path via temp file + fsync + rename. The
// rename is atomic on the same filesystem; the directory fsync makes the
// rename durable where the platform supports it.
func writeRecordAtomic(path string, rec *fileRecord) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, tempFilePrefix+"*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanupTemp := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0o644); err != nil {
		cleanupTemp()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanupTemp()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanupTemp()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if directory, err := os.Open(dir); err == nil {
		_ = directory.Sync()
		_ = directory.Close()
	}
	return nil
}

// quarantine moves an unreadable record into the quarantine directory with a
// unique name so repeated incidents never overwrite earlier evidence.
func (c *FileCache) quarantine(path, reason string) {
	if path == "" {
		return
	}
	if _, err := os.Stat(path); err != nil {
		return
	}
	if err := os.MkdirAll(c.cfg.QuarantineDir, 0o755); err != nil {
		cacheLog.Error("file cache: cannot create quarantine directory", "dir", c.cfg.QuarantineDir, "error", err)
		return
	}
	dest := filepath.Join(c.cfg.QuarantineDir, uniqueQuarantineName(filepath.Base(path)))
	if err := os.Rename(path, dest); err != nil {
		// Cross-device or exotic filesystem fallback: copy then remove.
		if copyErr := copyFileContents(path, dest); copyErr != nil {
			cacheLog.Error("file cache: failed to quarantine corrupt record", "path", path, "error", err)
			return
		}
		_ = os.Remove(path)
	}
	cacheLog.Warn("file cache: quarantined unreadable record", "path", path, "quarantine", dest, "reason", reason)
}

func uniqueQuarantineName(base string) string {
	sanitized := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, base)
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return fmt.Sprintf("%s.%d.bad", sanitized, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s.%d-%s.bad", sanitized, time.Now().UnixNano(), hex.EncodeToString(suffix[:]))
}

func copyFileContents(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// removeStaleTempFiles deletes interrupted write temp files left by a killed
// process or power loss. Such files are never referenced by a record.
func (c *FileCache) removeStaleTempFiles() {
	entries, err := os.ReadDir(c.cfg.Dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if strings.HasPrefix(entry.Name(), tempFilePrefix) {
			_ = os.Remove(filepath.Join(c.cfg.Dir, entry.Name()))
		}
	}
}

// scanIndex builds the key -> path index from recognizable records in the
// root directory. It never quarantines or deletes anything.
func (c *FileCache) scanIndex() {
	entries, err := os.ReadDir(c.cfg.Dir)
	if err != nil {
		return
	}
	index := map[string]string{}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name == fileLockFileName || strings.HasPrefix(name, tempFilePrefix) {
			continue
		}
		path := filepath.Join(c.cfg.Dir, name)
		rec, _, status, err := readRecordFile(path)
		if err != nil {
			continue
		}
		switch status {
		case parseStatusOK:
			if rec.Key == "" {
				continue
			}
			if existing, exists := index[rec.Key]; !exists || recordNewer(rec, existing) {
				index[rec.Key] = path
			}
		case parseStatusRaw:
			key := keyFromFileName(name)
			if key != "" {
				if _, exists := index[key]; !exists {
					index[key] = path
				}
			}
		}
	}
	c.indexMu.Lock()
	c.index = index
	c.indexMu.Unlock()
}

func recordNewer(rec *fileRecord, existingPath string) bool {
	if info, err := os.Stat(existingPath); err == nil {
		if rec.UpdatedAt > 0 {
			return rec.UpdatedAt > info.ModTime().UnixNano()
		}
	}
	return true
}

// Rescan rebuilds the key index after external files have been added.
func (c *FileCache) Rescan() { c.scanIndex() }

// Keys returns the keys known to this cache (including legacy copies).
func (c *FileCache) Keys() []string {
	c.indexMu.RLock()
	defer c.indexMu.RUnlock()
	keys := make([]string, 0, len(c.index))
	for key := range c.index {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// Migrate rewrites every recognized legacy/non-canonical record into the
// current versioned format at its canonical path. It returns the number of
// migrated records. It is safe to call repeatedly.
func (c *FileCache) Migrate() (int, error) {
	migrated := 0
	err := c.withLock(func() error {
		c.scanIndex()
		c.indexMu.RLock()
		snapshot := make(map[string]string, len(c.index))
		for key, path := range c.index {
			snapshot[key] = path
		}
		c.indexMu.RUnlock()
		now := time.Now()
		for key, oldPath := range snapshot {
			canonical := c.keyPath(key)
			rec, payload, status, readErr := readRecordFile(oldPath)
			if readErr != nil || status == parseStatusCorrupt {
				continue
			}
			var expires time.Duration
			if rec != nil && rec.ExpiresAt > 0 {
				expires = time.Duration(rec.ExpiresAt - now.UnixNano())
				if expires < 0 {
					expires = 0
				}
			} else if rec != nil && rec.ExpiresAt == -1 {
				expires = ForEverNeverExpiry
			}
			newRec := c.buildRecord(key, payload, expires, now)
			if rec != nil && rec.CreatedAt > 0 {
				newRec.CreatedAt = rec.CreatedAt
			}
			if err := writeRecordAtomic(canonical, newRec); err != nil {
				return err
			}
			if oldPath != canonical {
				_ = os.Remove(oldPath)
			}
			c.rememberPath(key, canonical)
			migrated++
		}
		return nil
	})
	return migrated, err
}

// Get implements Getter.
func (c *FileCache) Get(key string, ptrValue interface{}) error {
	if ptrValue == nil {
		return ErrInvalidValue
	}
	return c.withLock(func() error {
		path := c.resolvePath(key)
		rec, payload, status, err := readRecordFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				return ErrCacheMiss
			}
			return err
		}
		now := time.Now()
		if status == parseStatusCorrupt {
			c.quarantine(path, "record is truncated or fails validation")
			c.forgetKey(key)
			return ErrCacheMiss
		}
		if rec != nil && recordIsExpired(rec, now) {
			_ = os.Remove(path)
			c.forgetKey(key)
			return ErrCacheMiss
		}
		if status == parseStatusRaw {
			// A bare legacy Serialize payload: decode directly. If it cannot
			// be decoded at all the file is effectively corrupt.
			if decodeErr := Deserialize(payload, ptrValue); decodeErr != nil {
				c.quarantine(path, "legacy payload cannot be decoded: "+decodeErr.Error())
				c.forgetKey(key)
				return ErrCacheMiss
			}
			return nil
		}
		if decodeErr := Deserialize(payload, ptrValue); decodeErr != nil {
			cacheLog.Error("file cache: decode failed", "key", key, "error", decodeErr)
			return decodeErr
		}
		return nil
	})
}

// GetMulti returns the cache itself as a Getter; each Get reads the current
// record from disk.
func (c *FileCache) GetMulti(keys ...string) (Getter, error) {
	return c, nil
}

// Set stores key/value as a durable record.
func (c *FileCache) Set(key string, value interface{}, expires time.Duration) error {
	payload, err := Serialize(value)
	if err != nil {
		return err
	}
	return c.withLock(func() error {
		now := time.Now()
		rec := c.buildRecord(key, payload, expires, now)
		path := c.keyPath(key)
		c.indexMu.RLock()
		oldPath := c.index[key]
		c.indexMu.RUnlock()
		if err := writeRecordAtomic(path, rec); err != nil {
			return err
		}
		if oldPath != "" && oldPath != path {
			_ = os.Remove(oldPath)
		}
		c.rememberPath(key, path)
		return nil
	})
}

// Delete removes the key.
func (c *FileCache) Delete(key string) error {
	return c.withLock(func() error {
		path := c.resolvePath(key)
		rec, _, status, err := readRecordFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				c.forgetKey(key)
				return ErrCacheMiss
			}
			return err
		}
		if status == parseStatusCorrupt {
			c.quarantine(path, "corrupt record on delete")
			c.forgetKey(key)
			return ErrCacheMiss
		}
		if rec != nil && recordIsExpired(rec, time.Now()) {
			_ = os.Remove(path)
			c.forgetKey(key)
			return ErrCacheMiss
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		c.forgetKey(key)
		return nil
	})
}

// Add stores the value only when no live record exists for key.
func (c *FileCache) Add(key string, value interface{}, expires time.Duration) error {
	payload, err := Serialize(value)
	if err != nil {
		return err
	}
	return c.withLock(func() error {
		path := c.resolvePath(key)
		rec, existingPayload, status, readErr := readRecordFile(path)
		if readErr != nil && !os.IsNotExist(readErr) {
			return readErr
		}
		if readErr == nil {
			switch status {
			case parseStatusOK:
				if rec == nil || !recordIsExpired(rec, time.Now()) {
					return ErrNotStored
				}
				// Expired record: logically absent, fall through and overwrite.
				_ = os.Remove(path)
			case parseStatusRaw:
				if plausibleSerializedBytes(existingPayload) {
					// A recognizable bare legacy copy counts as an existing key.
					return ErrNotStored
				}
				// Unreadable garbage: isolate it and treat the key as absent.
				c.quarantine(path, "corrupt record on add")
				c.forgetKey(key)
			}
		}
		return c.storeLocked(key, payload, expires)
	})
}

// Replace stores the value only when a live record already exists for key.
func (c *FileCache) Replace(key string, value interface{}, expires time.Duration) error {
	payload, err := Serialize(value)
	if err != nil {
		return err
	}
	return c.withLock(func() error {
		path := c.resolvePath(key)
		rec, _, status, readErr := readRecordFile(path)
		if readErr != nil {
			if os.IsNotExist(readErr) {
				return ErrNotStored
			}
			return readErr
		}
		if status == parseStatusCorrupt {
			c.quarantine(path, "corrupt record on replace")
			return ErrNotStored
		}
		if rec != nil && recordIsExpired(rec, time.Now()) {
			return ErrNotStored
		}
		if status == parseStatusRaw || rec != nil {
			return c.storeLocked(key, payload, expires)
		}
		return ErrNotStored
	})
}

// storeLocked writes a fresh record; the caller must hold withLock.
func (c *FileCache) storeLocked(key string, payload []byte, expires time.Duration) error {
	rec := c.buildRecord(key, payload, expires, time.Now())
	path := c.keyPath(key)
	c.indexMu.RLock()
	oldPath := c.index[key]
	c.indexMu.RUnlock()
	if err := writeRecordAtomic(path, rec); err != nil {
		return err
	}
	if oldPath != "" && oldPath != path {
		_ = os.Remove(oldPath)
	}
	c.rememberPath(key, path)
	return nil
}

// Increment adds n to the uint64 counter at key with natural uint64 wrap.
func (c *FileCache) Increment(key string, n uint64) (uint64, error) {
	var newValue uint64
	err := c.withLock(func() error {
		path := c.resolvePath(key)
		rec, payload, status, readErr := readRecordFile(path)
		if readErr != nil {
			if os.IsNotExist(readErr) {
				return ErrCacheMiss
			}
			return readErr
		}
		if status == parseStatusRaw && !plausibleSerializedBytes(payload) {
			c.quarantine(path, "corrupt counter record")
			c.forgetKey(key)
			return ErrCacheMiss
		}
		if rec != nil && recordIsExpired(rec, time.Now()) {
			_ = os.Remove(path)
			c.forgetKey(key)
			return ErrCacheMiss
		}
		oldValue, err := counterFromPayload(payload)
		if err != nil {
			return err
		}
		newValue = oldValue + n // uint64 wrap-around is intentional
		if err := c.writeCounterLocked(key, path, rec, newValue); err != nil {
			return err
		}
		return nil
	})
	return newValue, err
}

// Decrement subtracts n from the uint64 counter at key, capped at zero.
func (c *FileCache) Decrement(key string, n uint64) (uint64, error) {
	var newValue uint64
	err := c.withLock(func() error {
		path := c.resolvePath(key)
		rec, payload, status, readErr := readRecordFile(path)
		if readErr != nil {
			if os.IsNotExist(readErr) {
				return ErrCacheMiss
			}
			return readErr
		}
		if status == parseStatusRaw && !plausibleSerializedBytes(payload) {
			c.quarantine(path, "corrupt counter record")
			c.forgetKey(key)
			return ErrCacheMiss
		}
		if rec != nil && recordIsExpired(rec, time.Now()) {
			_ = os.Remove(path)
			c.forgetKey(key)
			return ErrCacheMiss
		}
		oldValue, err := counterFromPayload(payload)
		if err != nil {
			return err
		}
		if n > oldValue {
			n = oldValue // cap at zero, no error
		}
		newValue = oldValue - n
		if err := c.writeCounterLocked(key, path, rec, newValue); err != nil {
			return err
		}
		return nil
	})
	return newValue, err
}

func (c *FileCache) writeCounterLocked(key, oldPath string, prev *fileRecord, value uint64) error {
	payload, err := Serialize(value)
	if err != nil {
		return err
	}
	rec := c.buildCounterRecord(key, payload, prev, time.Now())
	path := c.keyPath(key)
	if err := writeRecordAtomic(path, rec); err != nil {
		return err
	}
	if oldPath != "" && oldPath != path {
		_ = os.Remove(oldPath)
	}
	c.rememberPath(key, path)
	return nil
}

// counterFromPayload reads a counter value from serialized bytes. The cache
// stores numeric values as ASCII (see Serialize), so the fast path is a
// decimal parse; gob-encoded numerics are accepted as a fallback.
func counterFromPayload(payload []byte) (uint64, error) {
	text := strings.TrimSpace(string(payload))
	if value, err := strconv.ParseUint(text, 10, 64); err == nil {
		return value, nil
	}
	if value, err := strconv.ParseInt(text, 10, 64); err == nil {
		return uint64(value), nil
	}
	var asUint uint64
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&asUint); err == nil {
		return asUint, nil
	}
	var asInt int64
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&asInt); err == nil {
		return uint64(asInt), nil
	}
	return 0, ErrInvalidValue
}

// Flush removes every record file. The lock file, lock directory and
// quarantine directory are preserved.
func (c *FileCache) Flush() error {
	return c.withLock(func() error {
		entries, err := os.ReadDir(c.cfg.Dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if entry.IsDir() || entry.Name() == fileLockFileName {
				continue
			}
			if err := os.Remove(filepath.Join(c.cfg.Dir, entry.Name())); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
		c.indexMu.Lock()
		c.index = map[string]string{}
		c.indexMu.Unlock()
		return nil
	})
}

// CleanupReport describes a Cleanup sweep.
type CleanupReport struct {
	RemovedTemp     int
	RemovedExpired  int
	Quarantined     int
	Evicted         int
	RemainingActive int
}

// Cleanup reclaims interrupted temp files, quarantines unreadable records,
// deletes expired entries and enforces the high/low water marks. When the
// directory is above a high water mark, the oldest active records are evicted
// oldest-first, except the single oldest active copy which is always retained
// as the long-lived anchor.
func (c *FileCache) Cleanup() error {
	_, err := c.cleanup()
	return err
}

func (c *FileCache) cleanup() (CleanupReport, error) {
	report := CleanupReport{}
	err := c.withLock(func() error {
		entries, err := os.ReadDir(c.cfg.Dir)
		if err != nil {
			return err
		}
		type recordEntry struct {
			path    string
			key     string
			rec     *fileRecord
			modTime time.Time
			size    int64
		}
		var active []*recordEntry
		now := time.Now()
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			path := filepath.Join(c.cfg.Dir, name)
			if name == fileLockFileName {
				continue
			}
			if strings.HasPrefix(name, tempFilePrefix) {
				if err := os.Remove(path); err == nil {
					report.RemovedTemp++
				}
				continue
			}
			info, infoErr := entry.Info()
			var modTime time.Time
			var size int64
			if infoErr == nil {
				modTime = info.ModTime()
				size = info.Size()
			}
			rec, payload, status, readErr := readRecordFile(path)
			if readErr != nil {
				if os.IsNotExist(readErr) {
					continue
				}
				c.quarantine(path, "unreadable during cleanup: "+readErr.Error())
				report.Quarantined++
				continue
			}
			if status == parseStatusRaw && !plausibleSerializedBytes(payload) {
				c.quarantine(path, "corrupt record during cleanup")
				report.Quarantined++
				continue
			}
			key := ""
			if rec != nil {
				key = rec.Key
			}
			if key == "" {
				key = keyFromFileName(name)
			}
			if rec != nil && recordIsExpired(rec, now) {
				if err := os.Remove(path); err == nil {
					report.RemovedExpired++
					c.forgetKey(key)
				}
				continue
			}
			active = append(active, &recordEntry{path: path, key: key, rec: rec, modTime: modTime, size: size})
		}

		report.RemainingActive = len(active)
		if c.cfg.MaxEntries > 0 || c.cfg.MaxBytes > 0 {
			sort.SliceStable(active, func(i, j int) bool {
				if !active[i].modTime.Equal(active[j].modTime) {
					return active[i].modTime.Before(active[j].modTime)
				}
				if active[i].rec != nil && active[j].rec != nil && active[i].rec.UpdatedAt != active[j].rec.UpdatedAt {
					return active[i].rec.UpdatedAt < active[j].rec.UpdatedAt
				}
				return active[i].path < active[j].path
			})
			count := len(active)
			var totalBytes int64
			for _, e := range active {
				totalBytes += e.size
			}
			overHigh := (c.cfg.MaxEntries > 0 && count > c.cfg.MaxEntries) ||
				(c.cfg.MaxBytes > 0 && totalBytes > c.cfg.MaxBytes)
			if overHigh {
				lowCount := 0
				if c.cfg.MaxEntries > 0 {
					lowCount = int(float64(c.cfg.MaxEntries) * c.cfg.LowWatermarkFraction)
					if lowCount < 1 {
						lowCount = 1
					}
				}
				var lowBytes int64
				if c.cfg.MaxBytes > 0 {
					lowBytes = int64(float64(c.cfg.MaxBytes) * c.cfg.LowWatermarkFraction)
					if lowBytes < 1 {
						lowBytes = 1
					}
				}
				for i, e := range active {
					// The oldest active copy is the retained anchor and is never
					// evicted by the watermark sweep.
					if i == 0 {
						continue
					}
					countOK := c.cfg.MaxEntries == 0 || count <= lowCount
					bytesOK := c.cfg.MaxBytes == 0 || totalBytes <= lowBytes
					if countOK && bytesOK {
						break
					}
					if err := os.Remove(e.path); err == nil {
						report.Evicted++
						count--
						totalBytes -= e.size
						report.RemainingActive--
						c.forgetKey(e.key)
					}
				}
			}
		}
		c.scanIndex()
		return nil
	})
	return report, err
}

// StartJanitor runs Cleanup on the given interval until the returned stop
// function is called. A zero or negative interval disables the janitor.
func (c *FileCache) StartJanitor(interval time.Duration) (stop func()) {
	if interval <= 0 {
		return func() {}
	}
	done := make(chan struct{})
	var once sync.Once
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := c.Cleanup(); err != nil {
					cacheLog.Error("file cache janitor cleanup failed", "dir", c.cfg.Dir, "error", err)
				}
			case <-done:
				return
			}
		}
	}()
	return func() { once.Do(func() { close(done) }) }
}
