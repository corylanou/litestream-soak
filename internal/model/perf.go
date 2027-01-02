package model

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/corylanou/litestream-soak/internal/reporting"
)

const perfBucketSeconds = 300 // 5-minute materialized buckets

var knownLitestreamReleaseTags = map[string]string{
	"dd363f050aad4e6c901e16a5d2f6c8790ec093da": "v0.5.22",
	"e641bf355a6d0242970f55a5cb60677f890e85a1": "v0.5.21",
	"f0d0c5de5cb274932a64e719302478e2710988ba": "v0.5.20",
	"d6427461176366926fa89f75d24fe78c7a68b69b": "v0.5.19",
	"057d39564c75ebd67ba042410a7ffa05ad4c242d": "v0.5.18",
	"ccd326c175b583b5e82893a6078f06dcef5fba3f": "v0.5.17",
	"6d61ef5d007756d62e473daee4c760ac395a55c6": "v0.5.16",
	"4e3f0c0f98a8808788c721b3637b41e7f9ce4a9c": "v0.5.15",
	"2b340132ec7ea5bd9863ca6fef010bb484076e00": "v0.5.14",
	"0a2a39f1823b17df057b368e2beb9b21a984304f": "v0.5.13",
	"4784cc97e9fb0f3a3acb8101f2be2df3486c24ce": "v0.5.12",
	"016c368704e63db0088b9b61e2e96c0019f11832": "v0.5.11",
	"ae88b164dd6304bcbb654a681df767ee59042eed": "v0.5.10",
	"aa81289ee77dd3d92a8f6a60369b1f1826d03c5a": "v0.5.9",
	"7265b6b4ee9632346ebc18d8647015466302465d": "v0.5.8",
	"2a0335490db46a347e1f546991862a3a87add7f6": "v0.5.7",
	"7a38f8b5d9a94044bbb65ea88db63cba8ef5b2e2": "v0.5.6",
	"803aad1704ccd8fc002f437872ef62e9c1ee0efd": "v0.5.5",
	"d1688406ab89f15dcb2daf22f0a9ad687042ea4e": "v0.5.4",
	"111443ace8d2c22722fb8bbd7c213296a14781b3": "v0.5.3",
	"34fc7def4994b66ef9c234fef6b2838068dab586": "v0.5.2",
	"6465f6b18bb0f87c50c4f5ea83e830f535b30618": "v0.5.1",
	"4e7ca3d82c2c018ac20a4af385af3a3fd9e52183": "v0.5.0",
}

func lookupReleaseTag(tags map[string]string, sha string) string {
	sha = strings.ToLower(strings.TrimSpace(sha))
	if sha == "" {
		return ""
	}
	if tag, ok := tags[sha]; ok {
		return tag
	}
	if len(sha) >= 8 {
		if tag, ok := tags[sha[:8]]; ok {
			return tag
		}
	}
	return ""
}

func (d *DB) loadReleaseTagMap() map[string]string {
	tags := make(map[string]string, len(knownLitestreamReleaseTags)*2)
	add := func(sha, tag string) {
		sha = strings.ToLower(strings.TrimSpace(sha))
		tag = strings.TrimSpace(tag)
		if sha == "" || tag == "" {
			return
		}
		tags[sha] = tag
		if len(sha) >= 8 {
			tags[sha[:8]] = tag
		}
	}
	for sha, tag := range knownLitestreamReleaseTags {
		add(sha, tag)
	}
	if rows, err := d.query(`SELECT sha, tag FROM litestream_release_tags`); err == nil {
		for rows.Next() {
			var sha, tag string
			if scanErr := rows.Scan(&sha, &tag); scanErr == nil {
				add(sha, tag)
			}
		}
		_ = rows.Close()
	}
	return tags
}

// RefreshLitestreamReleaseTags seeds known v0.5.x release tags and opportunistically
// refreshes newer tags from the GitHub API into litestream_release_tags.
func (d *DB) RefreshLitestreamReleaseTags(ctx context.Context) {
	upsert := func(entries map[string]string) {
		if len(entries) == 0 {
			return
		}
		tx, err := d.writer.Begin()
		if err != nil {
			return
		}
		defer func() { _ = tx.Rollback() }()
		stmt, err := tx.Prepare(`
			INSERT INTO litestream_release_tags (sha, tag, updated_at)
			VALUES (?, ?, datetime('now'))
			ON CONFLICT(sha) DO UPDATE SET tag = excluded.tag, updated_at = datetime('now')
		`)
		if err != nil {
			return
		}
		for sha, tag := range entries {
			_, _ = stmt.Exec(strings.ToLower(strings.TrimSpace(sha)), strings.TrimSpace(tag))
		}
		_ = stmt.Close()
		_ = tx.Commit()
	}

	upsert(knownLitestreamReleaseTags)

	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "https://api.github.com/repos/benbjohnson/litestream/tags?per_page=100", nil)
	if err != nil {
		return
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "litestream-soak-ctl")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return
	}
	var ghTags []struct {
		Name   string `json:"name"`
		Commit struct {
			SHA string `json:"sha"`
		} `json:"commit"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&ghTags); err != nil {
		return
	}
	fetched := make(map[string]string, len(ghTags))
	for _, t := range ghTags {
		if strings.HasPrefix(t.Name, "v") && t.Commit.SHA != "" {
			fetched[t.Commit.SHA] = t.Name
		}
	}
	upsert(fetched)
}

type PerfRun struct {
	DeploymentID  int        `json:"deployment_id"`
	Source        string     `json:"source"`
	LitestreamRef string     `json:"litestream_ref,omitempty"`
	LitestreamSHA string     `json:"litestream_sha"`
	GitSHA        string     `json:"git_sha"`
	StartedAt     time.Time  `json:"started_at"`
	EndedAt       *time.Time `json:"ended_at,omitempty"`
	Profiles      []string   `json:"profiles"`
}

type PerfPoint struct {
	DeploymentID     int       `json:"deployment_id"`
	Profile          string    `json:"profile"`
	At               time.Time `json:"at"`
	CPUPct           *float64  `json:"cpu_pct,omitempty"`
	RSSMB            *float64  `json:"rss_mb,omitempty"`
	HeapMB           *float64  `json:"heap_mb,omitempty"`
	SyncP50MS        *float64  `json:"sync_p50_ms,omitempty"`
	SyncP95MS        *float64  `json:"sync_p95_ms,omitempty"`
	RestoreP50MS     *float64  `json:"restore_p50_ms,omitempty"`
	RestoreP95MS     *float64  `json:"restore_p95_ms,omitempty"`
	RestoreStepKind  string    `json:"restore_step_kind,omitempty"` // "restore" or "restore_validate"
	IntegrityCheckMS *float64  `json:"integrity_check_ms,omitempty"`
	CompareMS        *float64  `json:"compare_ms,omitempty"`
	VerifyTotalMS    *float64  `json:"verify_total_ms,omitempty"`
	DBSizeMB         *float64  `json:"db_size_mb,omitempty"`
	ChecksPassed     int       `json:"checks_passed,omitempty"`
	ChecksFailed     int       `json:"checks_failed,omitempty"`
	ChecksAborted    int       `json:"checks_aborted,omitempty"`
}

type PerfBenchResult struct {
	DeploymentID int       `json:"deployment_id"`
	Scenario     string    `json:"scenario"`
	Metric       string    `json:"metric"`
	Value        float64   `json:"value"`
	Variant      string    `json:"variant,omitempty"`
	Provenance   string    `json:"provenance,omitempty"`
	RecordedAt   time.Time `json:"recorded_at,omitempty"`
}

type perfCPUPrev struct {
	pid         int
	startTicks  string
	cpuSeconds  float64
	collectedAt time.Time
	uptimeSec   float64
}

type perfBucketKey struct {
	profile    string
	bucketUnix int64
}

type perfBucketRow struct {
	deploymentID     int
	profile          string
	bucketUnix       int64
	cpuSum           float64
	cpuCount         int
	rssMaxMB         float64
	heapMaxMB        float64
	syncP50SumMS     float64
	syncP50Count     int
	syncP95SumMS     float64
	syncP95Count     int
	restoreSumMS     float64
	restoreMaxMS     float64
	restoreCount     int
	restoreStepKind  string
	integritySumMS   float64
	integrityCount   int
	compareSumMS     float64
	compareCount     int
	verifyTotalSumMS float64
	verifyTotalCount int
	dbSizeMaxMB      float64
	checksPassed     int
	checksFailed     int
	checksAborted    int
}

// ListPerfRuns returns recent deployments with batched metadata enrichment (zero evidence_runtime scans).
func (d *DB) ListPerfRuns(limit int) ([]PerfRun, error) {
	if limit <= 0 {
		limit = 50
	}

	// 1. Fetch deployments ordered newest-first; track the immediately newer deployment's
	// started_at per source in Go so SQLite's DATETIME column type is preserved cleanly.
	rows, err := d.query(`
		SELECT id, source, litestream_sha, git_sha, started_at, completed_at
		FROM deployments
		ORDER BY started_at DESC, id DESC
	`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	type rawRun struct {
		run           PerfRun
		completedAt   sql.NullTime
		nextStartedAt *time.Time
	}
	var rawRuns []rawRun
	newerStartBySource := make(map[string]time.Time)
	for rows.Next() {
		var rr rawRun
		if err := rows.Scan(
			&rr.run.DeploymentID,
			&rr.run.Source,
			&rr.run.LitestreamSHA,
			&rr.run.GitSHA,
			&rr.run.StartedAt,
			&rr.completedAt,
		); err != nil {
			return nil, err
		}
		if nextStart, ok := newerStartBySource[rr.run.Source]; ok {
			t := nextStart
			rr.nextStartedAt = &t
		}
		newerStartBySource[rr.run.Source] = rr.run.StartedAt.UTC()
		if len(rawRuns) < limit {
			rawRuns = append(rawRuns, rr)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	_ = rows.Close()

	if len(rawRuns) == 0 {
		return nil, nil
	}

	// 2. Batch-load RC gate metadata (tiny table).
	type gateMeta struct {
		ref         string
		completedAt *time.Time
	}
	gatesBySource := make(map[string]gateMeta)
	if grows, err := d.query(`
		SELECT candidate_source, baseline_source, COALESCE(candidate_ref, ''), completed_at
		FROM rc_gates
		ORDER BY id ASC
	`); err == nil {
		for grows.Next() {
			var candSrc, baseSrc, candRef string
			var comp sql.NullTime
			if scanErr := grows.Scan(&candSrc, &baseSrc, &candRef, &comp); scanErr == nil {
				var compPtr *time.Time
				if comp.Valid {
					t := comp.Time.UTC()
					compPtr = &t
				}
				if candSrc != "" {
					gatesBySource[candSrc] = gateMeta{ref: candRef, completedAt: compPtr}
				}
				if baseSrc != "" {
					gatesBySource[baseSrc] = gateMeta{completedAt: compPtr}
				}
			}
		}
		_ = grows.Close()
	}

	// 3. Batch-load worker active counts and profiles by source (tiny table).
	activeBySource := make(map[string]int)
	profilesBySource := make(map[string]map[string]struct{})
	if wrows, err := d.query(`
		SELECT source, profile_name,
		       SUM(CASE WHEN status NOT IN ('stopped', 'archived') THEN 1 ELSE 0 END)
		FROM workers
		GROUP BY source, profile_name
	`); err == nil {
		for wrows.Next() {
			var src, prof string
			var active int
			if scanErr := wrows.Scan(&src, &prof, &active); scanErr == nil {
				activeBySource[src] += active
				if p := strings.TrimSpace(prof); p != "" {
					if profilesBySource[src] == nil {
						profilesBySource[src] = make(map[string]struct{})
					}
					profilesBySource[src][p] = struct{}{}
				}
			}
		}
		_ = wrows.Close()
	}

	// 4. Batch-load archive timestamps by deployment_id + materialized profiles from perf_buckets.
	archiveByDep := make(map[int]time.Time)
	if arows, err := d.query(`SELECT deployment_id, MAX(archived_at) FROM run_archives GROUP BY deployment_id`); err == nil {
		for arows.Next() {
			var depID int
			var at sql.NullTime
			if scanErr := arows.Scan(&depID, &at); scanErr == nil && at.Valid {
				archiveByDep[depID] = at.Time.UTC()
			}
		}
		_ = arows.Close()
	}

	profilesByDep := make(map[int]map[string]struct{})
	maxBucketByDep := make(map[int]time.Time)
	if brows, err := d.query(`SELECT deployment_id, profile, MAX(bucket_unix) FROM perf_buckets GROUP BY deployment_id, profile`); err == nil {
		for brows.Next() {
			var depID int
			var prof string
			var maxUnix int64
			if scanErr := brows.Scan(&depID, &prof, &maxUnix); scanErr == nil {
				if p := strings.TrimSpace(prof); p != "" {
					if profilesByDep[depID] == nil {
						profilesByDep[depID] = make(map[string]struct{})
					}
					profilesByDep[depID][p] = struct{}{}
				}
				if maxUnix > 0 {
					t := time.Unix(maxUnix+perfBucketSeconds, 0).UTC()
					if prev, ok := maxBucketByDep[depID]; !ok || t.After(prev) {
						maxBucketByDep[depID] = t
					}
				}
			}
		}
		_ = brows.Close()
	}

	releaseTags := d.loadReleaseTagMap()
	mainSHAs := make(map[string]bool)
	for _, rr := range rawRuns {
		if rr.run.Source == "main" && rr.run.LitestreamSHA != "" {
			mainSHAs[strings.ToLower(rr.run.LitestreamSHA)] = true
		}
	}

	runs := make([]PerfRun, 0, len(rawRuns))
	for _, rr := range rawRuns {
		r := rr.run
		if rr.nextStartedAt != nil {
			t := *rr.nextStartedAt
			r.EndedAt = &t
		}
		if gm, ok := gatesBySource[r.Source]; ok {
			if gm.ref != "" {
				r.LitestreamRef = gm.ref
			}
			if r.EndedAt == nil && gm.completedAt != nil {
				t := *gm.completedAt
				r.EndedAt = &t
			}
		}
		if tag := lookupReleaseTag(releaseTags, r.LitestreamSHA); tag != "" {
			r.LitestreamRef = tag
		} else if r.Source == "main" || (strings.HasPrefix(r.Source, "rc-") && mainSHAs[strings.ToLower(r.LitestreamSHA)]) {
			r.LitestreamRef = "main"
		}
		if r.EndedAt == nil && activeBySource[r.Source] == 0 {
			if at, ok := archiveByDep[r.DeploymentID]; ok {
				t := at
				r.EndedAt = &t
			} else if bt, ok := maxBucketByDep[r.DeploymentID]; ok {
				t := bt
				r.EndedAt = &t
			} else if rr.completedAt.Valid {
				t := rr.completedAt.Time.UTC()
				r.EndedAt = &t
			}
		}

		profSet := make(map[string]struct{})
		for p := range profilesByDep[r.DeploymentID] {
			profSet[p] = struct{}{}
		}
		if len(profSet) == 0 {
			for p := range profilesBySource[r.Source] {
				profSet[p] = struct{}{}
			}
		}
		profiles := make([]string, 0, len(profSet))
		for p := range profSet {
			profiles = append(profiles, p)
		}
		sort.Strings(profiles)
		r.Profiles = profiles
		runs = append(runs, r)
	}
	return runs, nil
}

func (d *DB) GetPerfRun(deploymentID int) (*PerfRun, error) {
	r, err := d.getPerfRunBase(deploymentID)
	if err != nil || r == nil {
		return nil, err
	}

	// Ensure materialized perf_buckets are backfilled for this deployment (one-time per deployment).
	if err := d.ensurePerfBackfilled(r); err != nil {
		return nil, err
	}

	// Collect profiles from perf_buckets (indexed, instant) + workers fallback.
	profSet := make(map[string]struct{})
	if brows, err := d.query(`SELECT DISTINCT profile FROM perf_buckets WHERE deployment_id = ?`, r.DeploymentID); err == nil {
		for brows.Next() {
			var p string
			if scanErr := brows.Scan(&p); scanErr == nil && strings.TrimSpace(p) != "" {
				profSet[strings.TrimSpace(p)] = struct{}{}
			}
		}
		_ = brows.Close()
	}
	if len(profSet) == 0 {
		if wrows, err := d.query(`SELECT DISTINCT profile_name FROM workers WHERE source = ?`, r.Source); err == nil {
			for wrows.Next() {
				var p string
				if scanErr := wrows.Scan(&p); scanErr == nil && strings.TrimSpace(p) != "" {
					profSet[strings.TrimSpace(p)] = struct{}{}
				}
			}
			_ = wrows.Close()
		}
	}
	profiles := make([]string, 0, len(profSet))
	for p := range profSet {
		profiles = append(profiles, p)
	}
	sort.Strings(profiles)
	r.Profiles = profiles
	return r, nil
}

func (d *DB) getPerfRunBase(deploymentID int) (*PerfRun, error) {
	var r PerfRun
	var completedAt sql.NullTime
	err := d.queryRow(`
		SELECT id, source, litestream_sha, git_sha, started_at, completed_at
		FROM deployments
		WHERE id = ?
	`, deploymentID).Scan(&r.DeploymentID, &r.Source, &r.LitestreamSHA, &r.GitSHA, &r.StartedAt, &completedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var nextStart sql.NullTime
	if err := d.queryRow(`
		SELECT started_at FROM deployments
		WHERE source = ? AND (started_at > ? OR (started_at = ? AND id > ?))
		ORDER BY started_at ASC, id ASC
		LIMIT 1
	`, r.Source, r.StartedAt, r.StartedAt, r.DeploymentID).Scan(&nextStart); err == nil && nextStart.Valid {
		t := nextStart.Time.UTC()
		r.EndedAt = &t
	}

	var gateRef string
	var gateCompleted sql.NullTime
	if err := d.queryRow(`
		SELECT
			CASE WHEN candidate_source = ? THEN COALESCE(candidate_ref, '') ELSE '' END,
			completed_at
		FROM rc_gates
		WHERE candidate_source = ? OR baseline_source = ?
		ORDER BY id DESC
		LIMIT 1
	`, r.Source, r.Source, r.Source).Scan(&gateRef, &gateCompleted); err == nil {
		if gateRef != "" {
			r.LitestreamRef = gateRef
		}
		if r.EndedAt == nil && gateCompleted.Valid {
			t := gateCompleted.Time.UTC()
			r.EndedAt = &t
		}
	}

	if r.EndedAt == nil {
		var running int
		if err := d.queryRow(`SELECT COUNT(*) FROM workers WHERE source = ? AND status NOT IN ('stopped', 'archived')`, r.Source).Scan(&running); err == nil && running == 0 {
			var archivedAt sql.NullTime
			if err := d.queryRow(`SELECT MAX(archived_at) FROM run_archives WHERE deployment_id = ?`, r.DeploymentID).Scan(&archivedAt); err == nil && archivedAt.Valid {
				t := archivedAt.Time.UTC()
				r.EndedAt = &t
			} else if completedAt.Valid {
				t := completedAt.Time.UTC()
				r.EndedAt = &t
			}
		}
	}

	releaseTags := d.loadReleaseTagMap()
	if tag := lookupReleaseTag(releaseTags, r.LitestreamSHA); tag != "" {
		r.LitestreamRef = tag
	} else if r.Source == "main" {
		r.LitestreamRef = "main"
	} else if strings.HasPrefix(r.Source, "rc-") && r.LitestreamSHA != "" {
		var mainMatch int
		if err := d.queryRow(`SELECT COUNT(*) FROM deployments WHERE source = 'main' AND litestream_sha = ?`, r.LitestreamSHA).Scan(&mainMatch); err == nil && mainMatch > 0 {
			r.LitestreamRef = "main"
		}
	}
	return &r, nil
}

func (d *DB) perfDeploymentMutex(deploymentID int) *sync.Mutex {
	mu, _ := d.perfBackfillMu.LoadOrStore(deploymentID, &sync.Mutex{})
	return mu.(*sync.Mutex)
}

func (d *DB) isPerfBackfilled(deploymentID int) bool {
	if _, ok := d.perfBackfilled.Load(deploymentID); ok {
		return true
	}
	var complete bool
	if err := d.queryRow(`SELECT complete FROM perf_backfill_state WHERE deployment_id = ?`, deploymentID).Scan(&complete); err == nil && complete {
		d.perfBackfilled.Store(deploymentID, struct{}{})
		return true
	}
	return false
}

// MarkPerfDeploymentLive marks a newly created deployment as backfilled so live
// heartbeats and verifications populate perf_buckets immediately without a scan.
func (d *DB) MarkPerfDeploymentLive(deploymentID int) {
	if deploymentID <= 0 {
		return
	}
	_, _ = d.exec(`INSERT OR IGNORE INTO perf_backfill_state (deployment_id, complete, updated_at) VALUES (?, 1, datetime('now'))`, deploymentID)
	d.perfBackfilled.Store(deploymentID, struct{}{})
}

// WarmRecentPerfBuckets backfills the most recent deployments in the background on startup
// so the very first /ui/compare request after deploy is served straight from perf_buckets.
func (d *DB) WarmRecentPerfBuckets(limit int) {
	if limit <= 0 {
		limit = 12
	}
	rows, err := d.query(`SELECT id FROM deployments ORDER BY started_at DESC, id DESC LIMIT ?`, limit)
	if err != nil {
		return
	}
	var ids []int
	for rows.Next() {
		var id int
		if scanErr := rows.Scan(&id); scanErr == nil {
			ids = append(ids, id)
		}
	}
	_ = rows.Close()
	for _, id := range ids {
		if d.isPerfBackfilled(id) {
			continue
		}
		if r, err := d.getPerfRunBase(id); err == nil && r != nil {
			_ = d.ensurePerfBackfilled(r)
		}
	}
}

// ensurePerfBackfilled runs a one-time streaming aggregation of raw evidence tables into
// compact 5-minute perf_buckets for deployments created before incremental materialization.
func (d *DB) ensurePerfBackfilled(run *PerfRun) error {
	if run == nil || run.DeploymentID <= 0 {
		return nil
	}
	if d.isPerfBackfilled(run.DeploymentID) {
		return nil
	}

	mu := d.perfDeploymentMutex(run.DeploymentID)
	mu.Lock()
	defer mu.Unlock()

	if d.isPerfBackfilled(run.DeploymentID) {
		return nil
	}

	// Build worker_id -> profile_name fallback map.
	workerProfiles := make(map[string]string)
	if wrows, err := d.query(`SELECT id, profile_name FROM workers WHERE source = ?`, run.Source); err == nil {
		for wrows.Next() {
			var id, p string
			if scanErr := wrows.Scan(&id, &p); scanErr == nil {
				workerProfiles[id] = p
			}
		}
		_ = wrows.Close()
	}

	resolveProfile := func(id reporting.WorkerIdentity, fallback string) string {
		if p := strings.TrimSpace(id.ProfileName); p != "" {
			return p
		}
		if p := strings.TrimSpace(fallback); p != "" {
			return p
		}
		return strings.TrimSpace(workerProfiles[id.WorkerID])
	}

	buckets := make(map[perfBucketKey]*perfBucketRow)
	getBucket := func(profile string, at time.Time) *perfBucketRow {
		bUnix := (at.UTC().Unix() / perfBucketSeconds) * perfBucketSeconds
		k := perfBucketKey{profile: profile, bucketUnix: bUnix}
		b := buckets[k]
		if b == nil {
			b = &perfBucketRow{
				deploymentID: run.DeploymentID,
				profile:      profile,
				bucketUnix:   bUnix,
			}
			buckets[k] = b
		}
		return b
	}

	// 1. Stream runtime heartbeat evidence into 5-minute buckets.
	lastCPUByWorker := make(map[string]perfCPUPrev)
	rtRows, err := d.query(`
		SELECT identity_json, runtime_json, received_at
		FROM evidence_runtime
		WHERE source = ? AND deployment_id = ? AND attributed = 1 AND (kind = '' OR kind = 'heartbeat')
		ORDER BY id ASC
	`, run.Source, run.DeploymentID)
	if err != nil {
		return err
	}
	for rtRows.Next() {
		var identityRaw string
		var runtimeRaw []byte
		var receivedAt time.Time
		if err := rtRows.Scan(&identityRaw, &runtimeRaw, &receivedAt); err != nil {
			_ = rtRows.Close()
			return err
		}
		var ident reporting.WorkerIdentity
		if identityRaw != "" {
			_ = json.Unmarshal([]byte(identityRaw), &ident)
		}
		if ident.DeploymentID != 0 && ident.DeploymentID != run.DeploymentID {
			continue
		}
		p := resolveProfile(ident, "")
		if p == "" {
			continue
		}
		var rt reporting.RuntimePayload
		if err := json.Unmarshal(runtimeRaw, &rt); err != nil {
			continue
		}
		sampleAt := receivedAt.UTC()
		if !rt.SnapshotCollectedAt.IsZero() {
			sampleAt = rt.SnapshotCollectedAt.UTC()
		}
		b := getBucket(p, sampleAt)
		applyRuntimeToBucket(b, ident.WorkerID, p, sampleAt, rt, lastCPUByWorker)
	}
	if err := rtRows.Err(); err != nil {
		_ = rtRows.Close()
		return err
	}
	_ = rtRows.Close()

	// Seed in-memory CPU state from the last sample per worker for smooth live continuation.
	for wkey, prev := range lastCPUByWorker {
		d.perfCPUState.Store(fmt.Sprintf("%d:%s", run.DeploymentID, wkey), prev)
	}

	// 2. Extract named verification phase durations from verification_passed events.
	type verKey struct {
		workerID  string
		startedAt int64
	}
	type verPhases struct {
		restoreMS        float64
		restoreKind      string
		integrityCheckMS float64
		compareMS        float64
		hasSteps         bool
	}
	phasesByVer := make(map[verKey]verPhases)
	evQuery := `
		SELECT COALESCE(worker_id, ''), COALESCE(details, '')
		FROM evidence_events
		WHERE evidence_source = ? AND event_type = 'verification_passed' AND julianday(created_at) >= julianday(?)`
	evArgs := []any{run.Source, run.StartedAt.UTC()}
	if run.EndedAt != nil {
		evQuery += ` AND julianday(created_at) <= julianday(?)`
		evArgs = append(evArgs, run.EndedAt.UTC())
	}
	evRows, err := d.query(evQuery, evArgs...)
	if err != nil {
		return err
	}
	for evRows.Next() {
		var workerID, details string
		if err := evRows.Scan(&workerID, &details); err != nil {
			_ = evRows.Close()
			return err
		}
		if details == "" {
			continue
		}
		var payload reporting.VerificationPayload
		if err := json.Unmarshal([]byte(details), &payload); err != nil {
			continue
		}
		if payload.DeploymentID != 0 && payload.DeploymentID != run.DeploymentID {
			continue
		}
		k := verKey{workerID: workerID, startedAt: payload.StartedAt.UTC().UnixNano()}
		if _, exists := phasesByVer[k]; exists {
			continue
		}
		restMS, restKind, integMS, cmpMS, hasSteps := extractVerificationPhases(payload.Steps)
		if hasSteps {
			phasesByVer[k] = verPhases{
				restoreMS:        restMS,
				restoreKind:      restKind,
				integrityCheckMS: integMS,
				compareMS:        cmpMS,
				hasSteps:         true,
			}
		}
	}
	if err := evRows.Err(); err != nil {
		_ = evRows.Close()
		return err
	}
	_ = evRows.Close()

	// 3. Stream verification outcomes into 5-minute buckets.
	verRows, err := d.query(`
		SELECT COALESCE(worker_id, ''), started_at, completed_at, COALESCE(status, ''), COALESCE(check_type, ''),
		       COALESCE(passed, 0), COALESCE(duration_ms, 0), COALESCE(run_identity_json, ''), COALESCE(evidence_profile, '')
		FROM evidence_verifications
		WHERE evidence_source = ? AND `+verificationDeployment+` = ? AND attributed = 1
	`, run.Source, run.DeploymentID)
	if err != nil {
		return err
	}
	seenVer := make(map[verKey]struct{})
	for verRows.Next() {
		var workerID, status, checkType, identRaw, evProfile string
		var startedAt time.Time
		var completedAt sql.NullTime
		var passed bool
		var durationMS int64
		if err := verRows.Scan(&workerID, &startedAt, &completedAt, &status, &checkType, &passed, &durationMS, &identRaw, &evProfile); err != nil {
			_ = verRows.Close()
			return err
		}
		var ident reporting.WorkerIdentity
		if identRaw != "" {
			_ = json.Unmarshal([]byte(identRaw), &ident)
		}
		if ident.DeploymentID != 0 && ident.DeploymentID != run.DeploymentID {
			continue
		}
		p := resolveProfile(ident, evProfile)
		if p == "" {
			continue
		}
		k := verKey{workerID: workerID, startedAt: startedAt.UTC().UnixNano()}
		if _, dup := seenVer[k]; dup {
			continue
		}
		seenVer[k] = struct{}{}

		at := startedAt.UTC()
		if completedAt.Valid && !completedAt.Time.IsZero() {
			at = completedAt.Time.UTC()
		}
		b := getBucket(p, at)
		vp, hasVP := phasesByVer[k]
		applyVerificationToBucket(b, status, checkType, passed, durationMS, vp.restoreMS, vp.restoreKind, vp.integrityCheckMS, vp.compareMS, hasVP)
	}
	if err := verRows.Err(); err != nil {
		_ = verRows.Close()
		return err
	}
	_ = verRows.Close()

	// 4. Write all materialized buckets and mark complete atomically.
	tx, err := d.writer.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM perf_buckets WHERE deployment_id = ?`, run.DeploymentID); err != nil {
		return err
	}
	if len(buckets) > 0 {
		stmt, err := tx.Prepare(`
			INSERT INTO perf_buckets (
				deployment_id, profile, bucket_unix,
				cpu_sum, cpu_count, rss_max_mb, heap_max_mb,
				sync_p50_sum_ms, sync_p50_count, sync_p95_sum_ms, sync_p95_count,
				restore_sum_ms, restore_max_ms, restore_count, restore_step_kind,
				integrity_sum_ms, integrity_count, compare_sum_ms, compare_count,
				verify_total_sum_ms, verify_total_count, db_size_max_mb,
				checks_passed, checks_failed, checks_aborted
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`)
		if err != nil {
			return err
		}
		for _, b := range buckets {
			if _, err := stmt.Exec(
				b.deploymentID, b.profile, b.bucketUnix,
				b.cpuSum, b.cpuCount, b.rssMaxMB, b.heapMaxMB,
				b.syncP50SumMS, b.syncP50Count, b.syncP95SumMS, b.syncP95Count,
				b.restoreSumMS, b.restoreMaxMS, b.restoreCount, b.restoreStepKind,
				b.integritySumMS, b.integrityCount, b.compareSumMS, b.compareCount,
				b.verifyTotalSumMS, b.verifyTotalCount, b.dbSizeMaxMB,
				b.checksPassed, b.checksFailed, b.checksAborted,
			); err != nil {
				_ = stmt.Close()
				return err
			}
		}
		_ = stmt.Close()
	}

	if _, err := tx.Exec(`
		INSERT INTO perf_backfill_state (deployment_id, complete, updated_at)
		VALUES (?, 1, datetime('now'))
		ON CONFLICT(deployment_id) DO UPDATE SET complete = 1, updated_at = datetime('now')
	`, run.DeploymentID); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}

	d.perfBackfilled.Store(run.DeploymentID, struct{}{})
	return nil
}

func extractVerificationPhases(steps []reporting.VerificationStep) (restoreMS float64, restoreKind string, integrityMS float64, compareMS float64, hasSteps bool) {
	var restoreValSum float64
	for _, step := range steps {
		hasSteps = true
		if step.Status != "" && !strings.EqualFold(step.Status, "passed") && !strings.EqualFold(step.Status, "ok") {
			continue
		}
		if step.DurationMS <= 0 {
			continue
		}
		name := strings.ToLower(strings.TrimSpace(step.Name))
		switch {
		case name == "restore":
			if restoreMS == 0 {
				restoreMS = float64(step.DurationMS)
				restoreKind = "restore"
			}
		case name == "restore_validate" || strings.HasPrefix(name, "restore_validate "):
			restoreValSum += float64(step.DurationMS)
		case name == "integrity_check":
			integrityMS += float64(step.DurationMS)
		case name == "compare":
			compareMS += float64(step.DurationMS)
		}
	}
	if restoreMS == 0 && restoreValSum > 0 {
		restoreMS = restoreValSum
		restoreKind = "restore_validate"
	}
	return
}

func applyRuntimeToBucket(b *perfBucketRow, workerID, profile string, sampleAt time.Time, rt reporting.RuntimePayload, lastCPU map[string]perfCPUPrev) {
	if rt.LitestreamCPUSecondsTotal > 0 {
		wkey := workerID
		if wkey == "" {
			wkey = profile
		}
		curPID := rt.LitestreamProcess.PID
		curTicks := rt.LitestreamProcess.StartTicks
		if prev, ok := lastCPU[wkey]; ok {
			sameProc := (curPID == 0 && prev.pid == 0) || (curPID == prev.pid && curTicks == prev.startTicks)
			dt := sampleAt.Sub(prev.collectedAt).Seconds()
			dCPU := rt.LitestreamCPUSecondsTotal - prev.cpuSeconds
			if sameProc && dt > 0 && dCPU >= 0 && (rt.LitestreamUptimeSeconds == 0 || rt.LitestreamUptimeSeconds >= prev.uptimeSec) {
				pct := (dCPU / dt) * 100.0
				if !math.IsNaN(pct) && !math.IsInf(pct, 0) && pct >= 0 && pct <= 1600 {
					b.cpuSum += pct
					b.cpuCount++
				}
			}
		}
		if prev, ok := lastCPU[wkey]; !ok || sampleAt.After(prev.collectedAt) {
			lastCPU[wkey] = perfCPUPrev{
				pid:         curPID,
				startTicks:  curTicks,
				cpuSeconds:  rt.LitestreamCPUSecondsTotal,
				collectedAt: sampleAt,
				uptimeSec:   rt.LitestreamUptimeSeconds,
			}
		}
	}
	if rt.LitestreamRSSBytes > 0 {
		rss := float64(rt.LitestreamRSSBytes) / (1024 * 1024)
		if rss > b.rssMaxMB {
			b.rssMaxMB = rss
		}
	}
	if rt.LitestreamHeapInuseBytes > 0 {
		heap := float64(rt.LitestreamHeapInuseBytes) / (1024 * 1024)
		if heap > b.heapMaxMB {
			b.heapMaxMB = heap
		}
	}
	syncP50 := rt.LastSyncAgeP50Seconds
	if syncP50 <= 0 && rt.LastSyncAgeSeconds > 0 {
		syncP50 = rt.LastSyncAgeSeconds
	}
	syncP95 := rt.LastSyncAgeP95Seconds
	if syncP95 <= 0 && syncP50 > 0 {
		syncP95 = syncP50
	}
	if syncP50 > 0 {
		b.syncP50SumMS += syncP50 * 1000.0
		b.syncP50Count++
	}
	if syncP95 > 0 {
		b.syncP95SumMS += syncP95 * 1000.0
		b.syncP95Count++
	}
	dbBytes := rt.DBTotalSizeBytes
	if dbBytes <= 0 {
		dbBytes = rt.DBSizeBytes
	}
	if dbBytes > 0 {
		dbMB := float64(dbBytes) / (1024 * 1024)
		if dbMB > b.dbSizeMaxMB {
			b.dbSizeMaxMB = dbMB
		}
	}
}

func applyVerificationToBucket(b *perfBucketRow, status, checkType string, passed bool, durationMS int64, restMS float64, restKind string, integMS, cmpMS float64, hasSteps bool) {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "passed":
		b.checksPassed++
		if durationMS > 0 && !strings.EqualFold(checkType, "coverage") {
			b.verifyTotalSumMS += float64(durationMS)
			b.verifyTotalCount++
		}
		if hasSteps {
			if restMS > 0 {
				b.restoreSumMS += restMS
				if restMS > b.restoreMaxMS {
					b.restoreMaxMS = restMS
				}
				b.restoreCount++
				if restKind != "" {
					b.restoreStepKind = restKind
				}
			}
			if integMS > 0 {
				b.integritySumMS += integMS
				b.integrityCount++
			}
			if cmpMS > 0 {
				b.compareSumMS += cmpMS
				b.compareCount++
			}
		} else if durationMS > 0 && !strings.EqualFold(checkType, "coverage") {
			ms := float64(durationMS)
			b.restoreSumMS += ms
			if ms > b.restoreMaxMS {
				b.restoreMaxMS = ms
			}
			b.restoreCount++
		}
	case "aborted":
		b.checksAborted++
	case "failed":
		b.checksFailed++
	case "pending":
		return
	default:
		if passed {
			b.checksPassed++
		} else {
			b.checksFailed++
		}
	}
}

// RecordPerfHeartbeat incrementally updates the materialized 5-minute perf_buckets row
// for an incoming attributed worker heartbeat.
func (d *DB) RecordPerfHeartbeat(ident reporting.WorkerIdentity, rt reporting.RuntimePayload) {
	if ident.DeploymentID <= 0 || strings.TrimSpace(ident.ProfileName) == "" {
		return
	}
	if !d.isPerfBackfilled(ident.DeploymentID) {
		return
	}
	sampleAt := time.Now().UTC()
	if !rt.SnapshotCollectedAt.IsZero() {
		sampleAt = rt.SnapshotCollectedAt.UTC()
	}
	bUnix := (sampleAt.Unix() / perfBucketSeconds) * perfBucketSeconds
	b := &perfBucketRow{
		deploymentID: ident.DeploymentID,
		profile:      strings.TrimSpace(ident.ProfileName),
		bucketUnix:   bUnix,
	}

	wkey := ident.WorkerID
	if wkey == "" {
		wkey = b.profile
	}
	stateKey := fmt.Sprintf("%d:%s", ident.DeploymentID, wkey)
	localPrev := make(map[string]perfCPUPrev, 1)
	if v, ok := d.perfCPUState.Load(stateKey); ok {
		localPrev[wkey] = v.(perfCPUPrev)
	}
	applyRuntimeToBucket(b, wkey, b.profile, sampleAt, rt, localPrev)
	if updated, ok := localPrev[wkey]; ok {
		d.perfCPUState.Store(stateKey, updated)
	}

	_ = d.upsertPerfBucketDelta(b)
}

// RecordPerfVerification incrementally updates the materialized 5-minute perf_buckets row
// for an incoming attributed worker verification report.
func (d *DB) RecordPerfVerification(payload reporting.VerificationPayload) {
	if payload.DeploymentID <= 0 || strings.TrimSpace(payload.ProfileName) == "" {
		return
	}
	if !d.isPerfBackfilled(payload.DeploymentID) {
		return
	}
	at := payload.StartedAt.UTC()
	if !payload.CompletedAt.IsZero() {
		at = payload.CompletedAt.UTC()
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	bUnix := (at.Unix() / perfBucketSeconds) * perfBucketSeconds
	b := &perfBucketRow{
		deploymentID: payload.DeploymentID,
		profile:      strings.TrimSpace(payload.ProfileName),
		bucketUnix:   bUnix,
	}
	restMS, restKind, integMS, cmpMS, hasSteps := extractVerificationPhases(payload.Steps)
	applyVerificationToBucket(b, payload.Status, payload.CheckType, payload.Passed, int64(payload.DurationMS), restMS, restKind, integMS, cmpMS, hasSteps)
	_ = d.upsertPerfBucketDelta(b)
}

func (d *DB) upsertPerfBucketDelta(b *perfBucketRow) error {
	_, err := d.exec(`
		INSERT INTO perf_buckets (
			deployment_id, profile, bucket_unix,
			cpu_sum, cpu_count, rss_max_mb, heap_max_mb,
			sync_p50_sum_ms, sync_p50_count, sync_p95_sum_ms, sync_p95_count,
			restore_sum_ms, restore_max_ms, restore_count, restore_step_kind,
			integrity_sum_ms, integrity_count, compare_sum_ms, compare_count,
			verify_total_sum_ms, verify_total_count, db_size_max_mb,
			checks_passed, checks_failed, checks_aborted
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(deployment_id, profile, bucket_unix) DO UPDATE SET
			cpu_sum = perf_buckets.cpu_sum + excluded.cpu_sum,
			cpu_count = perf_buckets.cpu_count + excluded.cpu_count,
			rss_max_mb = MAX(perf_buckets.rss_max_mb, excluded.rss_max_mb),
			heap_max_mb = MAX(perf_buckets.heap_max_mb, excluded.heap_max_mb),
			sync_p50_sum_ms = perf_buckets.sync_p50_sum_ms + excluded.sync_p50_sum_ms,
			sync_p50_count = perf_buckets.sync_p50_count + excluded.sync_p50_count,
			sync_p95_sum_ms = perf_buckets.sync_p95_sum_ms + excluded.sync_p95_sum_ms,
			sync_p95_count = perf_buckets.sync_p95_count + excluded.sync_p95_count,
			restore_sum_ms = perf_buckets.restore_sum_ms + excluded.restore_sum_ms,
			restore_max_ms = MAX(perf_buckets.restore_max_ms, excluded.restore_max_ms),
			restore_count = perf_buckets.restore_count + excluded.restore_count,
			restore_step_kind = CASE WHEN excluded.restore_step_kind != '' THEN excluded.restore_step_kind ELSE perf_buckets.restore_step_kind END,
			integrity_sum_ms = perf_buckets.integrity_sum_ms + excluded.integrity_sum_ms,
			integrity_count = perf_buckets.integrity_count + excluded.integrity_count,
			compare_sum_ms = perf_buckets.compare_sum_ms + excluded.compare_sum_ms,
			compare_count = perf_buckets.compare_count + excluded.compare_count,
			verify_total_sum_ms = perf_buckets.verify_total_sum_ms + excluded.verify_total_sum_ms,
			verify_total_count = perf_buckets.verify_total_count + excluded.verify_total_count,
			db_size_max_mb = MAX(perf_buckets.db_size_max_mb, excluded.db_size_max_mb),
			checks_passed = perf_buckets.checks_passed + excluded.checks_passed,
			checks_failed = perf_buckets.checks_failed + excluded.checks_failed,
			checks_aborted = perf_buckets.checks_aborted + excluded.checks_aborted
	`,
		b.deploymentID, b.profile, b.bucketUnix,
		b.cpuSum, b.cpuCount, b.rssMaxMB, b.heapMaxMB,
		b.syncP50SumMS, b.syncP50Count, b.syncP95SumMS, b.syncP95Count,
		b.restoreSumMS, b.restoreMaxMS, b.restoreCount, b.restoreStepKind,
		b.integritySumMS, b.integrityCount, b.compareSumMS, b.compareCount,
		b.verifyTotalSumMS, b.verifyTotalCount, b.dbSizeMaxMB,
		b.checksPassed, b.checksFailed, b.checksAborted,
	)
	return err
}

// ListPerfPoints reads materialized 5-minute buckets from perf_buckets (lazily backfilling
// once per historical deployment).
func (d *DB) ListPerfPoints(deploymentID int, profile string) ([]PerfPoint, error) {
	run, err := d.getPerfRunBase(deploymentID)
	if err != nil || run == nil {
		return nil, err
	}
	if err := d.ensurePerfBackfilled(run); err != nil {
		return nil, err
	}

	profile = strings.TrimSpace(profile)
	q := `
		SELECT profile, bucket_unix,
		       cpu_sum, cpu_count, rss_max_mb, heap_max_mb,
		       sync_p50_sum_ms, sync_p50_count, sync_p95_sum_ms, sync_p95_count,
		       restore_sum_ms, restore_max_ms, restore_count, restore_step_kind,
		       integrity_sum_ms, integrity_count, compare_sum_ms, compare_count,
		       verify_total_sum_ms, verify_total_count, db_size_max_mb,
		       checks_passed, checks_failed, checks_aborted
		FROM perf_buckets
		WHERE deployment_id = ?`
	args := []any{deploymentID}
	if profile != "" {
		q += ` AND profile = ?`
		args = append(args, profile)
	}
	q += ` ORDER BY bucket_unix ASC, profile ASC`

	rows, err := d.query(q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var points []PerfPoint
	for rows.Next() {
		var b perfBucketRow
		b.deploymentID = deploymentID
		if err := rows.Scan(
			&b.profile, &b.bucketUnix,
			&b.cpuSum, &b.cpuCount, &b.rssMaxMB, &b.heapMaxMB,
			&b.syncP50SumMS, &b.syncP50Count, &b.syncP95SumMS, &b.syncP95Count,
			&b.restoreSumMS, &b.restoreMaxMS, &b.restoreCount, &b.restoreStepKind,
			&b.integritySumMS, &b.integrityCount, &b.compareSumMS, &b.compareCount,
			&b.verifyTotalSumMS, &b.verifyTotalCount, &b.dbSizeMaxMB,
			&b.checksPassed, &b.checksFailed, &b.checksAborted,
		); err != nil {
			return nil, err
		}
		pt := PerfPoint{
			DeploymentID:    deploymentID,
			Profile:         b.profile,
			At:              time.Unix(b.bucketUnix, 0).UTC(),
			RestoreStepKind: b.restoreStepKind,
			ChecksPassed:    b.checksPassed,
			ChecksFailed:    b.checksFailed,
			ChecksAborted:   b.checksAborted,
		}
		if b.cpuCount > 0 {
			pt.CPUPct = floatPtr(b.cpuSum / float64(b.cpuCount))
		}
		if b.rssMaxMB > 0 {
			pt.RSSMB = floatPtr(b.rssMaxMB)
		}
		if b.heapMaxMB > 0 {
			pt.HeapMB = floatPtr(b.heapMaxMB)
		}
		if b.syncP50Count > 0 {
			pt.SyncP50MS = floatPtr(b.syncP50SumMS / float64(b.syncP50Count))
		}
		if b.syncP95Count > 0 {
			pt.SyncP95MS = floatPtr(b.syncP95SumMS / float64(b.syncP95Count))
		}
		if b.restoreCount > 0 {
			pt.RestoreP50MS = floatPtr(b.restoreSumMS / float64(b.restoreCount))
			pt.RestoreP95MS = floatPtr(b.restoreMaxMS)
		}
		if b.integrityCount > 0 {
			pt.IntegrityCheckMS = floatPtr(b.integritySumMS / float64(b.integrityCount))
		}
		if b.compareCount > 0 {
			pt.CompareMS = floatPtr(b.compareSumMS / float64(b.compareCount))
		}
		if b.verifyTotalCount > 0 {
			pt.VerifyTotalMS = floatPtr(b.verifyTotalSumMS / float64(b.verifyTotalCount))
		}
		if b.dbSizeMaxMB > 0 {
			pt.DBSizeMB = floatPtr(b.dbSizeMaxMB)
		}
		points = append(points, pt)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	slices.SortFunc(points, func(a, b PerfPoint) int {
		if a.At.Before(b.At) {
			return -1
		}
		if a.At.After(b.At) {
			return 1
		}
		return strings.Compare(a.Profile, b.Profile)
	})
	return points, nil
}

func (d *DB) UpsertPerfBenchResults(deploymentID int, provenance string, results []PerfBenchResult) error {
	if deploymentID <= 0 {
		return fmt.Errorf("deployment_id must be positive")
	}
	tx, err := d.writer.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.Prepare(`
		INSERT INTO perf_bench_results (deployment_id, scenario, metric, value, variant, provenance, recorded_at)
		VALUES (?, ?, ?, ?, ?, ?, datetime('now'))
		ON CONFLICT(deployment_id, scenario, metric, variant) DO UPDATE SET
			value = excluded.value,
			provenance = excluded.provenance,
			recorded_at = excluded.recorded_at
	`)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()

	for _, r := range results {
		scenario := strings.TrimSpace(r.Scenario)
		metric := strings.TrimSpace(r.Metric)
		if scenario == "" || metric == "" {
			return fmt.Errorf("scenario and metric are required")
		}
		prov := strings.TrimSpace(r.Provenance)
		if prov == "" {
			prov = strings.TrimSpace(provenance)
		}
		if _, err := stmt.Exec(deploymentID, scenario, metric, r.Value, strings.TrimSpace(r.Variant), prov); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (d *DB) ListPerfBenchResults(deploymentID int) ([]PerfBenchResult, error) {
	rows, err := d.query(`
		SELECT deployment_id, scenario, metric, value, variant, provenance, recorded_at
		FROM perf_bench_results
		WHERE deployment_id = ?
		ORDER BY scenario ASC, variant ASC, metric ASC
	`, deploymentID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []PerfBenchResult
	for rows.Next() {
		var r PerfBenchResult
		if err := rows.Scan(&r.DeploymentID, &r.Scenario, &r.Metric, &r.Value, &r.Variant, &r.Provenance, &r.RecordedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// FindWorkerIDForRun returns the most recent worker ID for a source (preferring a matching profile).
func (d *DB) FindWorkerIDForRun(source, profile string) string {
	source = strings.TrimSpace(source)
	profile = strings.TrimSpace(profile)
	if source == "" {
		return ""
	}
	var id string
	if profile != "" {
		if err := d.queryRow(`SELECT id FROM workers WHERE source = ? AND profile_name = ? ORDER BY created_at DESC LIMIT 1`, source, profile).Scan(&id); err == nil && id != "" {
			return id
		}
	}
	if err := d.queryRow(`SELECT id FROM workers WHERE source = ? ORDER BY created_at DESC LIMIT 1`, source).Scan(&id); err == nil {
		return id
	}
	return ""
}

// PerfCheckTotals holds summed verification pass/fail/abort counts from perf_buckets.
type PerfCheckTotals struct {
	Passed  int
	Failed  int
	Aborted int
}

// ListPerfCheckTotals returns summed verification counts per deployment from perf_buckets.
func (d *DB) ListPerfCheckTotals() map[int]PerfCheckTotals {
	out := make(map[int]PerfCheckTotals)
	rows, err := d.query(`
		SELECT deployment_id, SUM(checks_passed), SUM(checks_failed), SUM(checks_aborted)
		FROM perf_buckets
		GROUP BY deployment_id
	`)
	if err != nil {
		return out
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var depID int
		var t PerfCheckTotals
		if err := rows.Scan(&depID, &t.Passed, &t.Failed, &t.Aborted); err == nil {
			out[depID] = t
		}
	}
	return out
}

func floatPtr(v float64) *float64 { return &v }
