// Copyright (c) 2012-2016 The Revel Framework Authors, All rights reserved.
// Revel Framework source code and usage is governed by a MIT style
// license that can be found in the LICENSE file.

package cache

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// taskFCConformanceFactory adapts the FileCache to the repository's generic
// Cache conformance suite (cache_test.go). Each case gets a fresh temp dir,
// mirroring newInMemoryCache.
func taskFCConformanceFactory(t *testing.T, defaultExpiration time.Duration) Cache {
	t.Helper()
	return NewFileCache(t.TempDir(), defaultExpiration)
}

func TestTaskFileCache_ConformanceTypicalGetSet(t *testing.T) {
	typicalGetSet(t, taskFCConformanceFactory)
}

func TestTaskFileCache_ConformanceIncrDecr(t *testing.T) {
	incrDecr(t, taskFCConformanceFactory)
}

func TestTaskFileCache_ConformanceExpiration(t *testing.T) {
	expiration(t, taskFCConformanceFactory)
}

func TestTaskFileCache_ConformanceEmptyCache(t *testing.T) {
	emptyCache(t, taskFCConformanceFactory)
}

func TestTaskFileCache_ConformanceReplace(t *testing.T) {
	testReplace(t, taskFCConformanceFactory)
}

func TestTaskFileCache_ConformanceAdd(t *testing.T) {
	testAdd(t, taskFCConformanceFactory)
}

func TestTaskFileCache_ConformanceGetMulti(t *testing.T) {
	testGetMulti(t, taskFCConformanceFactory)
}

type taskFCArticle struct {
	ID    int
	Title string
	Body  string
}

func taskFCMustSet(t *testing.T, c Cache, key string, value interface{}, expires time.Duration) {
	t.Helper()
	if err := c.Set(key, value, expires); err != nil {
		t.Fatalf("Set(%q) unexpected error: %v", key, err)
	}
}

func taskFCMustGetString(t *testing.T, c Cache, key string) string {
	t.Helper()
	var got string
	if err := c.Get(key, &got); err != nil {
		t.Fatalf("Get(%q) unexpected error: %v", key, err)
	}
	return got
}

// TestTaskFileCache_PersistsAcrossRestart proves the prewarmed keys survive a
// process restart: a brand new FileCache on the same directory reads all 200
// article copies back.
func TestTaskFileCache_PersistsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	first := NewFileCache(dir, time.Hour)

	const articleCount = 200
	for i := 0; i < articleCount; i++ {
		key := fmt.Sprintf("article:detail:%d", i)
		value := taskFCArticle{ID: i, Title: fmt.Sprintf("文章 %d", i), Body: strings.Repeat("正文内容", 8)}
		taskFCMustSet(t, first, key, value, time.Hour)
	}
	taskFCMustSet(t, first, "warm:flag", "prewarmed-ready", ForEverNeverExpiry)

	// Simulate the release restart: the old process is gone, a new instance
	// opens the same copy directory.
	restarted := NewFileCache(dir, time.Hour)
	for i := 0; i < articleCount; i++ {
		key := fmt.Sprintf("article:detail:%d", i)
		var got taskFCArticle
		if err := restarted.Get(key, &got); err != nil {
			t.Fatalf("after restart Get(%s): %v", key, err)
		}
		want := taskFCArticle{ID: i, Title: fmt.Sprintf("文章 %d", i), Body: strings.Repeat("正文内容", 8)}
		if got != want {
			t.Fatalf("after restart %s mismatch: got %+v want %+v", key, got, want)
		}
	}
	if got := taskFCMustGetString(t, restarted, "warm:flag"); got != "prewarmed-ready" {
		t.Fatalf("warm flag mismatch: %q", got)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	recordFiles := 0
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), fileCacheSuffix) {
			recordFiles++
		}
	}
	if recordFiles != articleCount+1 {
		t.Fatalf("expected %d record files on disk, got %d", articleCount+1, recordFiles)
	}
}

// TestTaskFileCache_TwoInstancesSeeSameCopy verifies two cache instances backed
// by one directory share writes and counters instead of keeping separate copies.
func TestTaskFileCache_TwoInstancesSeeSameCopy(t *testing.T) {
	dir := t.TempDir()
	first := NewFileCache(dir, time.Hour)
	second := NewFileCache(dir, time.Hour)

	taskFCMustSet(t, first, "shared:article:1", "同一份文章内容", time.Hour)
	if got := taskFCMustGetString(t, second, "shared:article:1"); got != "同一份文章内容" {
		t.Fatalf("second instance did not see shared copy: %q", got)
	}

	taskFCMustSet(t, first, "hit:count", uint64(0), ForEverNeverExpiry)
	if value, err := first.Increment("hit:count", 10); err != nil || value != 10 {
		t.Fatalf("first increment: value=%d err=%v", value, err)
	}
	if value, err := second.Increment("hit:count", 5); err != nil || value != 15 {
		t.Fatalf("second increment: value=%d err=%v (want 15)", value, err)
	}
	var count uint64
	if err := first.Get("hit:count", &count); err != nil || count != 15 {
		t.Fatalf("first view count=%d err=%v (want 15)", count, err)
	}
	third := NewFileCache(dir, time.Hour)
	if err := third.Get("hit:count", &count); err != nil || count != 15 {
		t.Fatalf("fresh instance count=%d err=%v (want 15)", count, err)
	}

	// Exactly one physical file backs the shared counter (no per-machine copy).
	if _, err := os.Stat(filepath.Join(dir, "hit:count"+fileCacheSuffix)); err != nil {
		t.Fatalf("expected single canonical counter file: %v", err)
	}
}

// TestTaskFileCache_ConcurrentCountersNoLostUpdate exercises many goroutines
// against one and two instances on the same directory; the RMW lock must make
// the final counter exact.
func TestTaskFileCache_ConcurrentCountersNoLostUpdate(t *testing.T) {
	dir := t.TempDir()
	cache := NewFileCache(dir, time.Hour)

	const goroutines = 16
	const incrementsPerGoroutine = 200
	taskFCMustSet(t, cache, "race-counter", uint64(0), ForEverNeverExpiry)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < incrementsPerGoroutine; i++ {
				if _, err := cache.Increment("race-counter", 1); err != nil {
					t.Errorf("concurrent increment failed: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	var got uint64
	if err := cache.Get("race-counter", &got); err != nil {
		t.Fatal(err)
	}
	if want := uint64(goroutines * incrementsPerGoroutine); got != want {
		t.Fatalf("lost updates: want %d got %d", want, got)
	}

	// Mixed increment/decrement across two instances. The starting value is far
	// above the total decrement volume so the zero cap never changes the math.
	other := NewFileCache(dir, time.Hour)
	const mixedGoroutines = 8
	taskFCMustSet(t, cache, "mixed-counter", uint64(10000), ForEverNeverExpiry)
	var mixedWG sync.WaitGroup
	for g := 0; g < mixedGoroutines; g++ {
		mixedWG.Add(1)
		inst := cache
		if g%2 == 1 {
			inst = other
		}
		go func(inst *FileCache) {
			defer mixedWG.Done()
			for i := 0; i < 50; i++ {
				if _, err := inst.Increment("mixed-counter", 7); err != nil {
					t.Errorf("mixed increment: %v", err)
					return
				}
				if _, err := inst.Decrement("mixed-counter", 3); err != nil {
					t.Errorf("mixed decrement: %v", err)
					return
				}
			}
		}(inst)
	}
	mixedWG.Wait()
	if err := other.Get("mixed-counter", &got); err != nil {
		t.Fatal(err)
	}
	if want := uint64(10000 + mixedGoroutines*50*(7-3)); got != want {
		t.Fatalf("mixed counter: want %d got %d", want, got)
	}
}

// TestTaskFileCacheCounterWorkerChild is the re-exec entry point for the
// cross-process counter test; it skips unless invoked with the child env.
func TestTaskFileCacheCounterWorkerChild(t *testing.T) {
	if os.Getenv("TASKFC_COUNTER_CHILD") != "1" {
		t.Skip("subprocess worker only")
	}
	dir := os.Getenv("TASKFC_COUNTER_DIR")
	cache := NewFileCache(dir, time.Hour)
	for i := 0; i < 50; i++ {
		if _, err := cache.Increment("proc-counter", 1); err != nil {
			t.Fatalf("child increment %d: %v", i, err)
		}
	}
}

// TestTaskFileCache_CounterAcrossProcesses spawns several independent test
// processes hammering the same counter directory, proving flock-based
// cross-process RMW (the two-machine/shared-disk scenario).
func TestTaskFileCache_CounterAcrossProcesses(t *testing.T) {
	if testing.Short() {
		t.Skip("subprocess test skipped in -short mode")
	}
	dir := t.TempDir()
	parent := NewFileCache(dir, time.Hour)
	taskFCMustSet(t, parent, "proc-counter", uint64(0), ForEverNeverExpiry)

	const processes = 4
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failures []string
	for p := 0; p < processes; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cmd := exec.Command(os.Args[0], "-test.run=^TestTaskFileCacheCounterWorkerChild$", "-test.count=1")
			cmd.Env = append(os.Environ(),
				"TASKFC_COUNTER_CHILD=1",
				"TASKFC_COUNTER_DIR="+dir,
			)
			var output bytes.Buffer
			cmd.Stdout = &output
			cmd.Stderr = &output
			if err := cmd.Run(); err != nil {
				mu.Lock()
				failures = append(failures, fmt.Sprintf("child: %v\n%s", err, output.String()))
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(failures) > 0 {
		t.Fatalf("counter subprocess failures:\n%s", strings.Join(failures, "\n"))
	}

	verifier := NewFileCache(dir, time.Hour)
	var got uint64
	if err := verifier.Get("proc-counter", &got); err != nil {
		t.Fatal(err)
	}
	if want := uint64(processes * 50); got != want {
		t.Fatalf("cross-process counter: want %d got %d", want, got)
	}
}

// TestTaskFileCacheCrashWriterChild is the re-exec entry point that writes a
// key in a tight loop until the parent kills the process.
func TestTaskFileCacheCrashWriterChild(t *testing.T) {
	if os.Getenv("TASKFC_CRASH_CHILD") != "1" {
		t.Skip("crash writer only")
	}
	dir := os.Getenv("TASKFC_CRASH_DIR")
	cache := NewFileCache(dir, time.Hour)
	for i := 0; ; i++ {
		_ = cache.Set("crash-key", fmt.Sprintf("crash-value-%06d", i), time.Hour)
	}
}

// TestTaskFileCache_CrashDuringWriteKeepsLastGood simulates power loss / kill
// mid-write: the previous good record must remain readable and no corrupt
// active record may be left behind.
func TestTaskFileCache_CrashDuringWriteKeepsLastGood(t *testing.T) {
	if testing.Short() {
		t.Skip("crash test skipped in -short mode")
	}
	dir := t.TempDir()
	baseline := NewFileCache(dir, time.Hour)
	taskFCMustSet(t, baseline, "crash-key", "stable-good-value", time.Hour)

	for round := 0; round < 3; round++ {
		cmd := exec.Command(os.Args[0], "-test.run=^TestTaskFileCacheCrashWriterChild$", "-test.count=1")
		cmd.Env = append(os.Environ(),
			"TASKFC_CRASH_CHILD=1",
			"TASKFC_CRASH_DIR="+dir,
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("round %d: start writer: %v", round, err)
		}
		time.Sleep(300 * time.Millisecond)
		if err := cmd.Process.Kill(); err != nil {
			t.Logf("round %d: kill: %v", round, err)
		}
		_ = cmd.Wait()

		// A fresh process opens the directory the next day.
		recovered := NewFileCache(dir, time.Hour)
		got := taskFCMustGetString(t, recovered, "crash-key")
		if got != "stable-good-value" && !strings.HasPrefix(got, "crash-value-") {
			t.Fatalf("round %d: last good value destroyed, got %q", round, got)
		}
		report, err := recovered.cleanup()
		if err != nil {
			t.Fatalf("round %d cleanup: %v", round, err)
		}
		if report.Quarantined != 0 {
			t.Fatalf("round %d: atomic writes left %d corrupt record(s)", round, report.Quarantined)
		}
	}
}

func taskFCWriteJSONFile(t *testing.T, path string, value interface{}) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func taskFCSha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// TestTaskFileCache_LegacyFormatsRecognizedWithDefaults verifies old on-disk
// layouts are still readable after the version upgrade and missing metadata
// is filled with defaults; Migrate rewrites them to the current format.
func TestTaskFileCache_LegacyFormatsRecognizedWithDefaults(t *testing.T) {
	dir := t.TempDir()

	// Old layout A: a bare Serialize payload under a legacy file name.
	rawPayload, err := Serialize("老文章正文")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "article-old-100.dat"), rawPayload, 0o644); err != nil {
		t.Fatal(err)
	}

	// Old layout B: version-1 JSON envelope embedding base64 serialized bytes,
	// with no timestamps, expiry or checksum (missing fields -> defaults).
	mapPayload, err := Serialize(map[string]string{"title": "旧版文章"})
	if err != nil {
		t.Fatal(err)
	}
	taskFCWriteJSONFile(t, filepath.Join(dir, "legacy-v1.json"), map[string]interface{}{
		"version": 1,
		"key":     "legacy-json",
		"data":    base64.StdEncoding.EncodeToString(mapPayload),
	})

	// Old layout C: version-1 envelope with expiry seconds and a checksum,
	// carrying a numeric counter as ASCII serialized bytes.
	counterPayload := []byte("42")
	taskFCWriteJSONFile(t, filepath.Join(dir, "legacy-counter.json"), map[string]interface{}{
		"version":  1,
		"key":      "legacy-counter",
		"value":    base64.StdEncoding.EncodeToString(counterPayload),
		"expire":   time.Now().Add(time.Hour).Unix(),
		"checksum": taskFCSha256Hex(counterPayload),
	})

	cache := NewFileCache(dir, time.Hour)

	var rawArticle string
	if err := cache.Get("article-old-100", &rawArticle); err != nil {
		t.Fatalf("bare legacy payload not recognized: %v", err)
	}
	if rawArticle != "老文章正文" {
		t.Fatalf("bare legacy value mismatch: %q", rawArticle)
	}

	var legacyMap map[string]string
	if err := cache.Get("legacy-json", &legacyMap); err != nil {
		t.Fatalf("legacy v1 envelope not recognized: %v", err)
	}
	if legacyMap["title"] != "旧版文章" {
		t.Fatalf("legacy map mismatch: %+v", legacyMap)
	}

	var legacyCounter int
	if err := cache.Get("legacy-counter", &legacyCounter); err != nil {
		t.Fatalf("legacy counter not recognized: %v", err)
	}
	if legacyCounter != 42 {
		t.Fatalf("legacy counter want 42 got %d", legacyCounter)
	}

	// Counter RMW on a legacy numeric record works and upgrades it in place.
	if value, err := cache.Increment("legacy-counter", 8); err != nil || value != 50 {
		t.Fatalf("increment legacy counter: value=%d err=%v", value, err)
	}
	var upgradedCounter int
	if err := cache.Get("legacy-counter", &upgradedCounter); err != nil || upgradedCounter != 50 {
		t.Fatalf("upgraded counter read: %d err=%v", upgradedCounter, err)
	}

	// Missing expiry defaults to the cache default TTL through the same
	// resolution used by Set.
	if got := resolveTTL(cache.cfg.DefaultExpiration, DefaultExpiryTime); got != time.Hour {
		t.Fatalf("default TTL resolution: %v", got)
	}

	migrated, err := cache.Migrate()
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if migrated < 3 {
		t.Fatalf("expected at least 3 migrated records, got %d", migrated)
	}
	for _, key := range []string{"article-old-100", "legacy-json", "legacy-counter"} {
		data, readErr := os.ReadFile(cache.keyPath(key))
		if readErr != nil {
			t.Fatalf("canonical migrated file for %s: %v", key, readErr)
		}
		var rec fileRecord
		if err := json.Unmarshal(data, &rec); err != nil {
			t.Fatalf("migrated %s not JSON envelope: %v", key, err)
		}
		if rec.Version != fileCacheVersion {
			t.Fatalf("%s version = %d, want %d", key, rec.Version, fileCacheVersion)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "legacy-v1.json")); !os.IsNotExist(err) {
		t.Fatal("legacy envelope file should be replaced by canonical record after Migrate")
	}
	if got := taskFCMustGetString(t, cache, "article-old-100"); got != "老文章正文" {
		t.Fatalf("value lost after migrate: %q", got)
	}
}

// TestTaskFileCache_CorruptRecordsQuarantined ensures torn/garbage files yield
// ErrCacheMiss (so the detail API falls back to the source instead of 500) and
// are moved into the quarantine directory.
func TestTaskFileCache_CorruptRecordsQuarantined(t *testing.T) {
	dir := t.TempDir()
	cache := NewFileCache(dir, time.Hour)
	taskFCMustSet(t, cache, "good", "still-served", time.Hour)

	tornPath := filepath.Join(dir, "broken-torn"+fileCacheSuffix)
	if err := os.WriteFile(tornPath, []byte(`{"version":2,"key":"broken-torn","data":"abc`), 0o644); err != nil {
		t.Fatal(err)
	}
	garbagePath := filepath.Join(dir, "broken-garbage"+fileCacheSuffix)
	if err := os.WriteFile(garbagePath, []byte("not a cache record\x00\x01\x02!!"), 0o644); err != nil {
		t.Fatal(err)
	}
	legacyBroken := filepath.Join(dir, "old-broken.dat")
	if err := os.WriteFile(legacyBroken, []byte("not json, not a gob stream, just garbage"), 0o644); err != nil {
		t.Fatal(err)
	}

	var value string
	if err := cache.Get("broken-torn", &value); err != ErrCacheMiss {
		t.Fatalf("torn record: want ErrCacheMiss, got %v", err)
	}
	if err := cache.Get("broken-garbage", &value); err != ErrCacheMiss {
		t.Fatalf("garbage record: want ErrCacheMiss, got %v", err)
	}

	// Cleanup sweeps legacy-named corrupt files into quarantine as well.
	if err := cache.Cleanup(); err != nil {
		t.Fatal(err)
	}

	quarantineEntries, err := os.ReadDir(cache.QuarantineDir())
	if err != nil {
		t.Fatal(err)
	}
	if len(quarantineEntries) != 3 {
		names := make([]string, 0, len(quarantineEntries))
		for _, entry := range quarantineEntries {
			names = append(names, entry.Name())
		}
		t.Fatalf("expected 3 quarantined files, got %d: %v", len(quarantineEntries), names)
	}
	for _, wantBase := range []string{"broken-torn", "broken-garbage", "old-broken"} {
		found := false
		for _, entry := range quarantineEntries {
			if strings.Contains(entry.Name(), wantBase) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("quarantine missing file derived from %s", wantBase)
		}
	}
	for _, active := range []string{tornPath, garbagePath, legacyBroken} {
		if _, err := os.Stat(active); !os.IsNotExist(err) {
			t.Fatalf("corrupt file %s should have been moved out of the active directory", active)
		}
	}
	// Good entries are untouched and repeated misses stay cheap.
	if got := taskFCMustGetString(t, cache, "good"); got != "still-served" {
		t.Fatalf("good record affected by quarantine: %q", got)
	}
	if err := cache.Get("broken-torn", &value); err != ErrCacheMiss {
		t.Fatalf("second read of quarantined key: want ErrCacheMiss, got %v", err)
	}
}

// TestTaskFileCache_WatermarkCleanupKeepsOldestActive encodes the retention
// rule: below the high water mark nothing active is dropped; above it the
// oldest excess entries are evicted, but the oldest active copy is retained.
func TestTaskFileCache_WatermarkCleanupKeepsOldestActive(t *testing.T) {
	dir := t.TempDir()
	cache, err := NewFileCacheWithOptions(dir, time.Hour,
		WithMaxEntries(5),
		WithLowWatermarkFraction(0.8),
	)
	if err != nil {
		t.Fatal(err)
	}

	keys := []string{"k0-oldest", "k1", "k2", "k3", "k4", "k5-newest"}
	for i, key := range keys {
		taskFCMustSet(t, cache, key, fmt.Sprintf("value-%d", i), ForEverNeverExpiry)
		age := time.Duration(6-i) * time.Hour // k0 is oldest, k5 newest
		oldModTime := time.Now().Add(-age)
		if err := os.Chtimes(cache.keyPath(key), oldModTime, oldModTime); err != nil {
			t.Fatal(err)
		}
	}
	taskFCMustSet(t, cache, "expired-a", "x", time.Millisecond)
	taskFCMustSet(t, cache, "expired-b", "y", time.Millisecond)
	time.Sleep(20 * time.Millisecond)

	report, err := cache.cleanup()
	if err != nil {
		t.Fatal(err)
	}
	if report.RemovedExpired != 2 {
		t.Fatalf("RemovedExpired = %d, want 2 (report=%+v)", report.RemovedExpired, report)
	}
	if report.Evicted != 2 {
		t.Fatalf("Evicted = %d, want 2 (report=%+v)", report.Evicted, report)
	}

	if got := taskFCMustGetString(t, cache, "k0-oldest"); got != "value-0" {
		t.Fatalf("oldest active copy must be retained, got %q", got)
	}
	for _, gone := range []string{"k1", "k2"} {
		var value string
		if err := cache.Get(gone, &value); err != ErrCacheMiss {
			t.Fatalf("%s should be evicted past the low water mark, got %v", gone, err)
		}
	}
	for _, kept := range []string{"k3", "k4", "k5-newest"} {
		if got := taskFCMustGetString(t, cache, kept); !strings.HasPrefix(got, "value-") {
			t.Fatalf("%s should survive watermark cleanup, got %q", kept, got)
		}
	}

	second, err := cache.cleanup()
	if err != nil {
		t.Fatal(err)
	}
	if second.Evicted != 0 || second.RemovedExpired != 0 {
		t.Fatalf("second sweep should be a no-op: %+v", second)
	}
	if got := taskFCMustGetString(t, cache, "k0-oldest"); got != "value-0" {
		t.Fatalf("oldest active lost on second sweep: %q", got)
	}
}

// TestTaskFileCache_WatermarkBytesEviction checks the size-based water mark
// and the same oldest-active protection.
func TestTaskFileCache_WatermarkBytesEviction(t *testing.T) {
	dir := t.TempDir()
	cache, err := NewFileCacheWithOptions(dir, time.Hour,
		WithMaxBytes(400),
		WithLowWatermarkFraction(0.5),
	)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		key := fmt.Sprintf("b%d", i)
		taskFCMustSet(t, cache, key, strings.Repeat("x", 80), ForEverNeverExpiry)
		oldModTime := time.Now().Add(-time.Duration(3-i) * time.Hour)
		if err := os.Chtimes(cache.keyPath(key), oldModTime, oldModTime); err != nil {
			t.Fatal(err)
		}
	}
	report, err := cache.cleanup()
	if err != nil {
		t.Fatal(err)
	}
	if report.Evicted == 0 {
		t.Fatalf("expected size watermark eviction, report=%+v", report)
	}
	if got := taskFCMustGetString(t, cache, "b0"); !strings.HasPrefix(got, "xxx") {
		t.Fatalf("oldest active b0 must survive size eviction: %q", got)
	}
}

// TestTaskFileCache_FlushClearsRecordsButKeepsLayout verifies Flush removes
// entries while preserving the lock and quarantine directories.
func TestTaskFileCache_FlushClearsRecordsButKeepsLayout(t *testing.T) {
	dir := t.TempDir()
	cache := NewFileCache(dir, time.Hour)
	taskFCMustSet(t, cache, "a", "1", time.Hour)
	taskFCMustSet(t, cache, "b", 2, time.Hour)
	if err := os.MkdirAll(cache.QuarantineDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cache.QuarantineDir(), "evidence.bad"), []byte("bad"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := cache.Flush(); err != nil {
		t.Fatal(err)
	}
	var value string
	if err := cache.Get("a", &value); err != ErrCacheMiss {
		t.Fatalf("after Flush Get(a): want ErrCacheMiss got %v", err)
	}
	if _, err := os.Stat(filepath.Join(cache.QuarantineDir(), "evidence.bad")); err != nil {
		t.Fatalf("quarantine evidence must survive Flush: %v", err)
	}

	taskFCMustSet(t, cache, "c", "after-flush", time.Hour)
	if got := taskFCMustGetString(t, cache, "c"); got != "after-flush" {
		t.Fatalf("cache not usable after Flush: %q", got)
	}
}

// TestTaskFileCache_UnsafeKeysAreEncoded verifies arbitrary keys (slashes,
// spaces, unicode, over-length, traversal-looking) round-trip and never name
// files outside the cache directory.
func TestTaskFileCache_UnsafeKeysAreEncoded(t *testing.T) {
	dir := t.TempDir()
	cache := NewFileCache(dir, time.Hour)
	keys := []string{
		"../escape",
		"a/b/c",
		"文章/详情/1",
		"key with spaces",
		strings.Repeat("k", 300),
		"traversal..segment",
	}
	for _, key := range keys {
		want := "value-for:" + key
		taskFCMustSet(t, cache, key, want, time.Hour)
		if got := taskFCMustGetString(t, cache, key); got != want {
			t.Fatalf("round-trip for %q: got %q want %q", key, got, want)
		}
		name := filepath.Base(cache.keyPath(key))
		if strings.ContainsAny(name, `/\`) || name == ".." || name == "." {
			t.Fatalf("unsafe file name generated for key %q: %q", key, name)
		}
		if !strings.HasPrefix(filepath.Clean(cache.keyPath(key)), filepath.Clean(dir)+string(os.PathSeparator)) {
			t.Fatalf("key path escapes cache dir for %q", key)
		}
	}
}

// TestTaskFileCache_ConcurrentSetGetStress runs mixed readers/writers and then
// validates every record file on disk is well-formed.
func TestTaskFileCache_ConcurrentSetGetStress(t *testing.T) {
	dir := t.TempDir()
	cache := NewFileCache(dir, time.Hour)

	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				key := fmt.Sprintf("stress-%d", (g+i)%20)
				if err := cache.Set(key, fmt.Sprintf("v-%d-%d", g, i), time.Hour); err != nil {
					t.Errorf("stress Set: %v", err)
					return
				}
				var got string
				_ = cache.Get(key, &got)
			}
		}(g)
	}
	wg.Wait()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() || entry.Name() == fileLockFileName || strings.HasPrefix(entry.Name(), tempFilePrefix) {
			continue
		}
		_, _, status, readErr := readRecordFile(filepath.Join(dir, entry.Name()))
		if readErr != nil {
			t.Fatalf("reading %s: %v", entry.Name(), readErr)
		}
		if status != parseStatusOK {
			t.Fatalf("expected well-formed envelope after stress, %s status=%d", entry.Name(), status)
		}
	}
}

// TestTaskFileCache_ConfigValidation checks constructor error handling.
func TestTaskFileCache_ConfigValidation(t *testing.T) {
	if _, err := NewFileCacheWithConfig(FileCacheConfig{}); err == nil {
		t.Fatal("empty dir should be rejected")
	}
	cache := NewFileCache(t.TempDir(), time.Hour)
	taskFCMustSet(t, cache, "ok", "fine", time.Hour)
	if got := taskFCMustGetString(t, cache, "ok"); got != "fine" {
		t.Fatalf("sanity round-trip failed: %q", got)
	}
}
