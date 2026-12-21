package worker

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/corylanou/litestream-soak/internal/workload"
)

const (
	pprofLocalRetentionFiles = 96
	// One baseline set is heap, allocs, goroutine, and memstats.
	pprofBaselineRetentionFiles = 4
	// heap?debug=1 emits full text allocation stacks before the # runtime.MemStats
	// footer, which can exceed pprofMaxCaptureBytes on long-running workers even
	// though binary heap/allocs profiles are captured separately.
	pprofMemStatsMaxScanBytes = 64 << 20
	// pprofMetricsScrapeCooldown prevents flapping /metrics scrapes from
	// firing back-to-back pprof + s3cmd capture storms that starve the VM.
	pprofMetricsScrapeCooldown = 5 * time.Minute
)

type pprofCapturer struct {
	onRecord       func(*profileRecord)
	onStatus       func(string, string)
	availableBytes func(string) (uint64, error)
	cfg            *Config
	workload       workload.Config
	gate           chan struct{}
	statusMu       sync.Mutex
	uploadWake     chan struct{}
	events         chan string
	identityOnce   sync.Once
	binaries       map[string]profileBinary
	lastCPU        time.Time
	triggerMu      sync.Mutex
	lastTriggered  map[string]time.Time
	objectStore    *objectStoreMeter
}

func newPprofCapturer(cfg *Config) *pprofCapturer {
	return &pprofCapturer{cfg: cfg, workload: cfg.WorkloadConfig(), events: make(chan string, 16), gate: make(chan struct{}, 1), uploadWake: make(chan struct{}, 1)}
}

// Run captures Litestream pprof profiles for every worker profile (the
// Litestream control socket exposes /debug/pprof regardless of database
// count) unless capture is disabled with SOAK_PPROF_CAPTURE=false.
func (c *pprofCapturer) Run(ctx context.Context) {
	if !c.cfg.PprofCaptureEnabled {
		return
	}

	uploadDone := make(chan struct{})
	go func() { defer close(uploadDone); c.runUploads(ctx) }()
	defer func() { <-uploadDone }()
	defer func() {
		c.recordStatus("collector", "cancelled")
		for {
			select {
			case label := <-c.events:
				c.recordStatus(label, "queue-cancelled")
			default:
				return
			}
		}
	}()
	ready := time.NewTimer(5 * time.Second)
	defer ready.Stop()
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	waiting := true
	for waiting {
		if _, err := os.Stat(c.cfg.SocketPath); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-ready.C:
			waiting = false
		case <-poll.C:
		}
	}
	c.captureSet(ctx, "baseline")
	hourly := time.NewTicker(time.Hour)
	defer hourly.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case label := <-c.events:
			c.captureSet(ctx, label)
		case <-hourly.C:
			c.captureSet(ctx, "hourly")
		}
	}
}

func (c *pprofCapturer) Trigger(label string) {
	if c == nil || !c.cfg.PprofCaptureEnabled {
		return
	}
	if label == "litestream_metrics_scrape_failed" {
		now := time.Now()
		c.triggerMu.Lock()
		if c.lastTriggered == nil {
			c.lastTriggered = make(map[string]time.Time)
		}
		if last := c.lastTriggered[label]; !last.IsZero() && now.Sub(last) < pprofMetricsScrapeCooldown {
			c.triggerMu.Unlock()
			c.recordStatus(label, "rate-limited")
			return
		}
		c.lastTriggered[label] = now
		c.triggerMu.Unlock()
	}
	select {
	case c.events <- label:
	default:
		c.recordStatus(label, "queue-full")
	}
}

func (c *pprofCapturer) captureSet(ctx context.Context, label string) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	select {
	case c.gate <- struct{}{}:
	case <-ctx.Done():
		c.recordStatus(label, "cancelled-waiting")
		return
	}
	defer func() { <-c.gate }()
	defer func() {
		if ctx.Err() != nil {
			c.recordStatus(label, "cancelled")
		}
		select {
		case c.uploadWake <- struct{}{}:
		default:
		}
	}()
	if label != "final" {
		cpuLabel := label
		if label == "baseline" {
			cpuLabel = "startup"
		}
		if time.Since(c.lastCPU) >= time.Minute {
			c.lastCPU = time.Now()
			c.captureEndpoint(ctx, cpuLabel, "cpu_profile", "profile?seconds=5", 7*time.Second)
		} else {
			c.recordStatus(label, "cpu-rate-limited")
		}
	} else {
		c.recordStatus(label, "cpu-skipped-shutdown")
	}
	for _, item := range []struct{ name, endpoint string }{
		{"heap", "heap"}, {"allocs", "allocs"}, {"goroutine", "goroutine?debug=2"}, {"memstats", "heap?debug=1"},
	} {
		if ctx.Err() != nil {
			return
		}
		if item.name == "memstats" && label == "litestream_metrics_scrape_failed" {
			c.recordStatus(label, "memstats-skipped-scrape-failed")
			continue
		}
		c.captureEndpoint(ctx, label, item.name, item.endpoint, 5*time.Second)
	}
	if label == "final" {
		return
	}

	for _, name := range []string{"block", "mutex", "trace"} {
		if ctx.Err() != nil {
			return
		}
		if os.Getenv("SOAK_PPROF_"+strings.ToUpper(name)) != "true" {
			c.recordStatus(label, name+"-disabled")
			continue
		}
		endpoint := name
		if name == "trace" {
			endpoint += "?seconds=1"
		}
		c.captureEndpoint(ctx, label, name, endpoint, 3*time.Second)
	}
}

func (c *pprofCapturer) captureEndpoint(ctx context.Context, label, name, endpoint string, timeout time.Duration) {
	dir := filepath.Join(c.cfg.DataDir, "profiles")
	if err := os.MkdirAll(dir, 0700); err != nil {
		c.publishProfileStatus(label, "storage-write-failed: "+err.Error())
		slog.Warn("Create pprof directory failed", "error", err)
		return
	}
	if reason := c.captureAdmission(dir); reason != "" {
		c.recordStatus(label, reason)
		return
	}
	ext := "pprof"
	if name == "goroutine" || name == "memstats" {
		ext = "txt"
	}
	filename := fmt.Sprintf("%s_%s_%s.%s", time.Now().UTC().Format("20060102T150405.000000000Z"), profileLabel(label), name, ext)
	target := filepath.Join(dir, filename)
	record := c.newRecord(label, name, filename)
	if name == "block" || name == "mutex" {
		record.Sampling = "unverified: target sampling rate is not exposed by this endpoint"
	}
	defer func() {
		c.saveRecord(ctx, target+".json", record)
		c.pruneLocalProfiles(dir, pprofLocalRetentionFiles)
	}()
	client := newIPCClient(c.cfg.SocketPath, timeout)
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost/debug/pprof/"+endpoint, nil)
	if err != nil {
		record.Error = err.Error()
		return
	}
	resp, err := client.Do(req)
	if err != nil {
		record.Error = err.Error()
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		record.Error = resp.Status
		return
	}
	record.EndpointAvailable = true
	f, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		record.Error = err.Error()
		return
	}
	var (
		n       int64
		copyErr error
	)
	if name == "memstats" {
		n, copyErr = copyMemStatsCapture(f, resp.Body, pprofMemStatsMaxScanBytes, pprofMaxCaptureBytes)
	} else {
		n, copyErr = io.Copy(f, io.LimitReader(resp.Body, pprofMaxCaptureBytes+1))
	}
	closeErr := f.Close()
	if copyErr != nil || closeErr != nil || n == 0 || n > pprofMaxCaptureBytes {
		record.Error = fmt.Sprintf("incomplete capture: bytes=%d copy=%v close=%v", n, copyErr, closeErr)
		if err := os.Remove(target); err != nil {
			slog.Warn("Remove incomplete profile", "error", err)
		}
		return
	}
	record.Status = "available"
}

var pprofMemStatsMarker = []byte("# runtime.MemStats")

func isMemStatsFieldLine(line []byte) bool {
	trimmed := bytes.TrimRight(line, "\r\n")
	if !bytes.HasPrefix(trimmed, []byte("# ")) {
		return false
	}
	name, value, ok := bytes.Cut(trimmed[2:], []byte(" = "))
	if !ok || len(value) == 0 {
		return false
	}
	switch string(name) {
	case "Alloc", "TotalAlloc", "Sys", "Lookups", "Mallocs", "Frees",
		"HeapAlloc", "HeapSys", "HeapIdle", "HeapInuse", "HeapReleased", "HeapObjects",
		"StackInuse", "StackSys", "MSpanInuse", "MSpanSys", "MCacheInuse", "MCacheSys",
		"BuckHashSys", "GCSys", "OtherSys", "NextGC", "LastGC", "NumGC", "NumForcedGC":
	default:
		return false
	}
	for _, b := range value {
		if b < '0' || b > '9' {
			return false
		}
	}
	return true
}

func copyMemStatsCapture(dst io.Writer, src io.Reader, maxScanBytes, maxWriteBytes int64) (int64, error) {
	reader := bufio.NewReaderSize(io.LimitReader(src, maxScanBytes+1), 64*1024)
	var (
		scanned     int64
		written     int64
		found       bool
		hasField    bool
		atLineStart = true
	)
	for {
		chunk, err := reader.ReadSlice('\n')
		if len(chunk) > 0 {
			scanned += int64(len(chunk))
			if scanned > maxScanBytes {
				return written, fmt.Errorf("memstats scan exceeded %d bytes", maxScanBytes)
			}
			if !found && atLineStart && !errors.Is(err, bufio.ErrBufferFull) && bytes.Equal(bytes.TrimRight(chunk, "\r\n"), pprofMemStatsMarker) {
				found = true
			} else if found && atLineStart && !errors.Is(err, bufio.ErrBufferFull) && !hasField && isMemStatsFieldLine(chunk) {
				hasField = true
			}
			if found {
				if written+int64(len(chunk)) > maxWriteBytes {
					return written, fmt.Errorf("memstats section exceeded %d bytes", maxWriteBytes)
				}
				w, writeErr := dst.Write(chunk)
				written += int64(w)
				if writeErr != nil {
					return written, writeErr
				}
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			atLineStart = false
			continue
		}
		if errors.Is(err, io.EOF) {
			if !found {
				return 0, errors.New("missing # runtime.MemStats section")
			}
			if !hasField {
				return 0, errors.New("empty # runtime.MemStats section")
			}
			return written, nil
		}
		if err != nil {
			return written, err
		}
		atLineStart = true
	}
}

type pprofProfileFile struct {
	name    string
	modTime time.Time
}

func (c *pprofCapturer) pruneLocalProfiles(dir string, keep int) {
	if keep <= 0 {
		return
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		slog.Warn("Read pprof directory failed", "dir", dir, "error", err)
		return
	}

	// Baseline captures are pruned separately so the newest baseline set
	// (one file per profile kind) always survives, while restarts cannot
	// accumulate baselines without bound.
	var files, baselines []pprofProfileFile
	names := make(map[string]bool, len(entries))
	for _, entry := range entries {
		names[entry.Name()] = true
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() {
			continue
		}
		if manifest, ok := strings.CutSuffix(name, ".json"); ok {
			if (!strings.HasSuffix(manifest, ".pprof") && !strings.HasSuffix(manifest, ".txt")) || names[manifest] || c.pending(filepath.Join(dir, manifest)) {
				continue
			}
		} else if (!strings.HasSuffix(name, ".pprof") && !strings.HasSuffix(name, ".txt")) || c.pending(filepath.Join(dir, name)) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			slog.Warn("Read pprof file info failed", "file", filepath.Join(dir, entry.Name()), "error", err)
			continue
		}
		file := pprofProfileFile{name: entry.Name(), modTime: info.ModTime()}
		if strings.Contains(entry.Name(), "_baseline_") {
			baselines = append(baselines, file)
		} else {
			files = append(files, file)
		}
	}
	removeOldest(dir, files, keep)
	removeOldest(dir, baselines, pprofBaselineRetentionFiles)
}

// removeOldest deletes all but the newest keep files.
func removeOldest(dir string, files []pprofProfileFile, keep int) {
	if len(files) <= keep {
		return
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].modTime.Equal(files[j].modTime) {
			return files[i].name < files[j].name
		}
		return files[i].modTime.Before(files[j].modTime)
	})
	for _, file := range files[:len(files)-keep] {
		target := filepath.Join(dir, file.name)
		if err := os.Remove(target); err != nil {
			slog.Warn("Remove old pprof file failed", "file", target, "error", err)
		} else if err := os.Remove(target + ".json"); err != nil && !os.IsNotExist(err) {
			slog.Warn("Remove old pprof metadata failed", "error", err)
		}
	}
}

func (c *pprofCapturer) upload(ctx context.Context, filePath, filename string) error {
	store, ok := c.cfg.artifactStore()
	if !ok {
		return nil
	}
	if store.Bucket == "" || store.AccessKey == "" || store.SecretKey == "" {
		return fmt.Errorf("profile upload credentials or bucket unavailable")
	}
	endpoint, err := url.Parse(store.Endpoint)
	if err != nil || endpoint.Host == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https") {
		return fmt.Errorf("invalid profile upload endpoint")
	}
	target := "s3://" + store.Bucket + "/" + path.Join(strings.Trim(c.cfg.S3Path, "/"), "profiles", filename)
	args := []string{"--host=" + endpoint.Host, "--host-bucket=" + endpoint.Host, "--config=/dev/null", "--no-progress"}
	if endpoint.Scheme == "http" {
		args = append(args, "--no-ssl")
	} else {
		args = append(args, "--ssl")
	}
	if store.Region != "" {
		args = append(args, "--region="+store.Region)
	}
	args = append(args, "put", filePath, target)
	size := fileSize(filePath)
	uploadCtx, cancel := context.WithTimeout(ctx, profileUploadTimeout(size))
	defer cancel()
	cmd := exec.CommandContext(uploadCtx, "s3cmd", args...)
	cmd.WaitDelay = time.Second
	diagnostic := &profileUploadDiagnostic{}
	cmd.Stderr = diagnostic
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, "AWS_") {
			cmd.Env = append(cmd.Env, value)
		}
	}
	cmd.Env = append(cmd.Env, "AWS_ACCESS_KEY_ID="+store.AccessKey, "AWS_SECRET_ACCESS_KEY="+store.SecretKey, "AWS_SESSION_TOKEN="+store.SessionToken)
	if err := cmd.Run(); err != nil {
		return &profileUploadError{cause: errors.Join(uploadCtx.Err(), err), diagnostic: diagnostic.sanitized(c.cfg)}
	}
	c.objectStore.recordObjectUpload(size)
	return nil
}

const profileUploadMinTimeout = 15 * time.Second
const profileUploadMaxTimeout = 2 * time.Minute
const profileUploadMinBytesPerSecond = 256 << 10

func profileUploadTimeout(size int64) time.Duration {
	if size <= 0 {
		return profileUploadMinTimeout
	}
	transfer := time.Duration(float64(size) / profileUploadMinBytesPerSecond * float64(time.Second))
	return min(profileUploadMinTimeout+transfer, profileUploadMaxTimeout)
}

type profileUploadError struct {
	cause      error
	diagnostic string
}

func (e *profileUploadError) Error() string {
	return fmt.Sprintf("upload profile: %v: %s", e.cause, e.diagnostic)
}

func (e *profileUploadError) Unwrap() error { return e.cause }

type profileUploadDiagnostic struct {
	body []byte
}

func (d *profileUploadDiagnostic) Write(p []byte) (int, error) {
	n := len(p)
	if remaining := 4096 - len(d.body); remaining > 0 {
		d.body = append(d.body, p[:min(remaining, n)]...)
	}
	return n, nil
}

func (d *profileUploadDiagnostic) sanitized(cfg *Config) string {
	text := string(d.body)
	for _, secret := range []string{cfg.S3AccessKey, cfg.S3SecretKey, cfg.S3SessionToken, cfg.ArtifactS3.AccessKey, cfg.ArtifactS3.SecretKey, cfg.ArtifactS3.SessionToken} {
		if secret == "" {
			continue
		}
		text = strings.ReplaceAll(text, secret, "[redacted]")
		for n := min(len(secret)-1, len(text)); n > 0; n-- {
			if strings.HasSuffix(text, secret[:n]) {
				text = strings.TrimSuffix(text, secret[:n]) + "[redacted]"
				break
			}
		}
	}
	text = strings.Map(func(r rune) rune {
		if r < 32 || r == 127 {
			return ' '
		}
		return r
	}, text)
	return strings.TrimSpace(text[:min(len(text), 4096)])
}
