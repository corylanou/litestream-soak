package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestVFSMutatorSparseDenseAndShrinkVacuum(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.db")

	if err := ensureCacheProbe(ctx, path); err != nil {
		t.Fatal(err)
	}
	if err := ensureVFSMutatorTables(ctx, path); err != nil {
		t.Fatal(err)
	}

	readSeqMax := func() int64 {
		t.Helper()
		db, err := openVFSMutatorDB(path, "ro")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		var maxSeq int64
		if err := db.QueryRowContext(ctx, "SELECT max(seq) FROM "+vfsSeqTable).Scan(&maxSeq); err != nil {
			t.Fatal(err)
		}
		return maxSeq
	}
	readPageCount := func() int64 {
		t.Helper()
		db, err := openVFSMutatorDB(path, "ro")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		var pages int64
		if err := db.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pages); err != nil {
			t.Fatal(err)
		}
		return pages
	}

	seq0 := readSeqMax()
	if err := vfsSparseWrite(ctx, path, 1); err != nil {
		t.Fatalf("vfsSparseWrite: %v", err)
	}
	seq1 := readSeqMax()
	if seq1 <= seq0 {
		t.Fatalf("sparse write did not advance seq: %d -> %d", seq0, seq1)
	}

	if err := vfsDenseBurstWrite(ctx, path, 3); err != nil {
		t.Fatalf("vfsDenseBurstWrite: %v", err)
	}
	seq2 := readSeqMax()
	if seq2 <= seq1 {
		t.Fatalf("dense burst did not advance seq: %d -> %d", seq1, seq2)
	}

	if err := vfsShrinkGrow(ctx, path, 6); err != nil {
		t.Fatalf("vfsShrinkGrow: %v", err)
	}
	grownPages := readPageCount()
	if err := vfsShrinkVacuum(ctx, path); err != nil {
		t.Fatalf("vfsShrinkVacuum: %v", err)
	}
	shrunkPages := readPageCount()
	if shrunkPages >= grownPages {
		t.Fatalf("VACUUM did not shrink database: grown=%d shrunk=%d", grownPages, shrunkPages)
	}

	queries, err := primaryVFSReadQueries(ctx, path)
	if err != nil {
		t.Fatalf("primaryVFSReadQueries: %v", err)
	}
	byName := make(map[string]string, len(queries))
	for _, q := range queries {
		byName[q.name] = q.primary
	}
	if byName["integrity_check"] != "ok" {
		t.Fatalf("integrity_check = %q, want ok", byName["integrity_check"])
	}
	if byName["page_count"] != strconv.FormatInt(shrunkPages, 10) {
		t.Fatalf("page_count = %q, want %d", byName["page_count"], shrunkPages)
	}
	if byName[vfsSeqTable+" aggregate"] == "" {
		t.Fatalf("missing %s aggregate query in %+v", vfsSeqTable, byName)
	}
}

func TestS3FaultProxyLTXGetStats(t *testing.T) {
	p := newS3FaultProxy(s3FaultProxyConfig{Mode: s3FaultProxyModeObserve})

	wholeReq := httptest.NewRequest(http.MethodGet, "/bucket/soak/0000/0000000000000001-0000000000000001.ltx", nil)
	rangedReq1 := httptest.NewRequest(http.MethodGet, "/bucket/soak/0000/0000000000000002-0000000000000002.ltx", nil)
	rangedReq1.Header.Set("Range", "bytes=0-4095")
	rangedReq2 := httptest.NewRequest(http.MethodGet, "/bucket/soak/0000/0000000000000002-0000000000000002.ltx", nil)
	rangedReq2.Header.Set("Range", "bytes=4096-8191")
	listReq := httptest.NewRequest(http.MethodGet, "/bucket?list-type=2", nil)

	p.recordLTXGet(wholeReq, 65536, http.StatusOK)
	p.recordLTXGet(rangedReq1, 4096, http.StatusPartialContent)
	p.recordLTXGet(rangedReq2, 4096, http.StatusPartialContent)
	p.recordLTXGet(listReq, 1024, http.StatusOK)

	stats := p.LTXGetStats()
	if stats.TotalGETs != 3 || stats.WholeFileGETs != 1 || stats.RangedGETs != 2 {
		t.Fatalf("stats = %+v, want total=3 whole=1 ranged=2", stats)
	}
	if stats.DistinctLTXFiles != 2 || stats.MaxGETsPerLTX != 2 || stats.BytesReceived != 65536+8192 {
		t.Fatalf("stats = %+v, want distinct=2 max=2 bytes=73728", stats)
	}
	if got := stats.AvgGETsPerLTX(); got != 1.5 {
		t.Fatalf("AvgGETsPerLTX = %v, want 1.5", got)
	}
}

type fakeSizedVFSReader struct {
	*fakeVFSReader
	fileSize int64
}

func (f *fakeSizedVFSReader) hydratedFileSize() (int64, error) { return f.fileSize, nil }

func TestVFSReadCheckDetectsFileSizeMismatchAndSeqRegression(t *testing.T) {
	ctx := context.Background()

	t.Run("hydrated file size mismatch fails", func(t *testing.T) {
		base := &fakeVFSReader{
			probes: []string{"2048|1|1|2048"},
			txids:  []uint64{10},
			rows: map[string][]string{
				"PRAGMA integrity_check": {"ok"},
				"PRAGMA page_count":      {"100"},
				"PRAGMA page_size":       {"4096"},
			},
		}
		reader := &fakeSizedVFSReader{fakeVFSReader: base, fileSize: 120 * 4096}
		check := newVFSReaderCheck(Config{DBPath: t.TempDir() + "/test.db"})
		check.start = func(context.Context, string) (vfsReader, error) { return reader, nil }
		check.logSettle = time.Millisecond
		check.primaryQueries = func(context.Context) ([]vfsReadQuery, error) {
			return []vfsReadQuery{
				{name: "integrity_check", statement: "PRAGMA integrity_check", primary: "ok"},
				{name: "page_count", statement: "PRAGMA page_count", primary: "100"},
				{name: "page_size", statement: "PRAGMA page_size", primary: "4096"},
			}, nil
		}
		res := check.ReadCheck(ctx, 10)
		if res.Status != "failed" || !strings.Contains(res.ErrorMessage, "hydrated file size mismatch") {
			t.Fatalf("result = %+v, want failed with hydrated file size mismatch", res)
		}
	})

	t.Run("monotonic sequence regression fails", func(t *testing.T) {
		reader := &fakeVFSReader{
			txids: []uint64{10, 11},
			rows: map[string][]string{
				vfsSeqQuery: {"512|1|100|51200"},
			},
		}
		check := newVFSReaderCheck(Config{DBPath: t.TempDir() + "/test.db"})
		check.start = func(context.Context, string) (vfsReader, error) { return reader, nil }
		check.logSettle = time.Millisecond
		check.primaryQueries = func(context.Context) ([]vfsReadQuery, error) {
			return []vfsReadQuery{
				{name: vfsSeqTable + " aggregate", statement: vfsSeqQuery, primary: "512|1|100|51200"},
			}, nil
		}
		if res := check.ReadCheck(ctx, 10); res.Status != "passed" {
			t.Fatalf("first read = %+v, want passed", res)
		}
		// Simulate regression to max(seq)=90.
		reader.rows[vfsSeqQuery] = []string{"512|1|90|46000"}
		check.primaryQueries = func(context.Context) ([]vfsReadQuery, error) {
			return []vfsReadQuery{
				{name: vfsSeqTable + " aggregate", statement: vfsSeqQuery, primary: "512|1|90|46000"},
			}, nil
		}
		res := check.ReadCheck(ctx, 11)
		if res.Status != "failed" || !strings.Contains(res.ErrorMessage, "monotonic sequence regression") {
			t.Fatalf("second read = %+v, want failed with monotonic sequence regression", res)
		}
	})
}

func TestLatencyQuantilesMS(t *testing.T) {
	samples := []time.Duration{
		10 * time.Millisecond,
		20 * time.Millisecond,
		30 * time.Millisecond,
		40 * time.Millisecond,
		100 * time.Millisecond,
	}
	p50, p95, p99 := latencyQuantilesMS(samples)
	if p50 != 30 || p95 != 100 || p99 != 100 {
		t.Fatalf("quantiles = %.1f/%.1f/%.1f, want 30/100/100", p50, p95, p99)
	}
}

func TestVFSSessionWithObserveProxyDoesNotDeadlock(t *testing.T) {
	check := newVFSReaderCheck(Config{DBPath: t.TempDir() + "/test.db"})
	proxy := newS3FaultProxy(s3FaultProxyConfig{Mode: s3FaultProxyModeObserve})
	check.observeProxy.Store(proxy)
	check.start = func(ctx context.Context, name string) (vfsReader, error) {
		_ = check.observeProxyEndpoint()
		return &fakeVFSReader{}, nil
	}
	done := make(chan error, 1)
	go func() {
		_, err := check.session(context.Background(), vfsReadSession)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("session() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("session() deadlocked calling observeProxyEndpoint() while holding c.mu")
	}
}

func TestVFSReaderPragmasIncludeBusyTimeout(t *testing.T) {
	found := false
	for _, pragma := range vfsReaderPragmas {
		if pragma == "PRAGMA busy_timeout=15000" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("vfsReaderPragmas = %v, want PRAGMA busy_timeout=15000", vfsReaderPragmas)
	}
}

func TestCacheProbeBusyTimeoutAndLockWait(t *testing.T) {
	if cacheProbeBusyTimeout < 30*time.Second {
		t.Fatalf("cacheProbeBusyTimeout = %s, want >= 30s", cacheProbeBusyTimeout)
	}
	if !isSQLiteBusyError(context.DeadlineExceeded) == false {
		t.Fatal("context.DeadlineExceeded must not be classified as SQLITE_BUSY")
	}
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.db")
	if err := ensureCacheProbe(ctx, path); err != nil {
		t.Fatal(err)
	}

	// Hold an IMMEDIATE write lock for 200ms while bumpCacheProbe runs; it must
	// wait out the lock cleanly via busy_timeout / retry without failing.
	holder, err := openCacheProbeDB(path, "rw")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Close() }()
	tx, err := holder.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE "+cacheProbeTable+" SET generation = generation WHERE id = 1"); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	go func() {
		time.Sleep(200 * time.Millisecond)
		_ = tx.Commit()
	}()
	if err := bumpCacheProbe(ctx, path, 0); err != nil {
		t.Fatalf("bumpCacheProbe() failed under transient write lock: %v", err)
	}
}
