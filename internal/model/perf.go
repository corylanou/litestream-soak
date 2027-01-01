package model

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/corylanou/litestream-soak/internal/reporting"
)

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

func (d *DB) ListPerfRuns(limit int) ([]PerfRun, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := d.query(`
		SELECT d.id, d.source, d.litestream_sha, d.git_sha, d.started_at
		FROM deployments d
		ORDER BY d.started_at DESC, d.id DESC
		LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var runs []PerfRun
	for rows.Next() {
		var r PerfRun
		if err := rows.Scan(&r.DeploymentID, &r.Source, &r.LitestreamSHA, &r.GitSHA, &r.StartedAt); err != nil {
			return nil, err
		}
		runs = append(runs, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	_ = rows.Close()

	for i := range runs {
		if err := d.enrichPerfRun(&runs[i], false); err != nil {
			return nil, err
		}
	}
	return runs, nil
}

func (d *DB) GetPerfRun(deploymentID int) (*PerfRun, error) {
	var r PerfRun
	err := d.queryRow(`
		SELECT id, source, litestream_sha, git_sha, started_at
		FROM deployments
		WHERE id = ?
	`, deploymentID).Scan(&r.DeploymentID, &r.Source, &r.LitestreamSHA, &r.GitSHA, &r.StartedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := d.enrichPerfRun(&r, true); err != nil {
		return nil, err
	}
	return &r, nil
}

func (d *DB) enrichPerfRun(r *PerfRun, includeEvidenceProfiles bool) error {
	// 1. Resolve EndedAt: next deployment of the same source, or RC gate completion, or archive time if no running workers.
	var nextStart sql.NullTime
	err := d.queryRow(`
		SELECT started_at FROM deployments
		WHERE source = ? AND (started_at > ? OR (started_at = ? AND id > ?))
		ORDER BY started_at ASC, id ASC
		LIMIT 1
	`, r.Source, r.StartedAt, r.StartedAt, r.DeploymentID).Scan(&nextStart)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if nextStart.Valid {
		t := nextStart.Time.UTC()
		r.EndedAt = &t
	}

	// 2. Check RC gate metadata for LitestreamRef and CompletedAt.
	var gateRef string
	var gateCompleted sql.NullTime
	err = d.queryRow(`
		SELECT
			CASE
				WHEN candidate_source = ? THEN candidate_ref
				WHEN baseline_source = ? THEN 'baseline-' || substr(baseline_sha, 1, 8)
				ELSE ''
			END,
			completed_at
		FROM rc_gates
		WHERE candidate_source = ? OR baseline_source = ?
		ORDER BY id DESC
		LIMIT 1
	`, r.Source, r.Source, r.Source, r.Source).Scan(&gateRef, &gateCompleted)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if gateRef != "" && !strings.HasPrefix(gateRef, "baseline-") {
		r.LitestreamRef = gateRef
	}
	if r.EndedAt == nil && gateCompleted.Valid {
		t := gateCompleted.Time.UTC()
		r.EndedAt = &t
	}

	// 3. If still no EndedAt, check if archived and no active workers remain for this deployment/source.
	if r.EndedAt == nil {
		var running int
		if err := d.queryRow(`SELECT COUNT(*) FROM workers WHERE source = ? AND status NOT IN ('stopped', 'archived')`, r.Source).Scan(&running); err != nil {
			return err
		}
		if running == 0 {
			var archivedAt sql.NullTime
			if err := d.queryRow(`SELECT MAX(archived_at) FROM run_archives WHERE deployment_id = ?`, r.DeploymentID).Scan(&archivedAt); err == nil && archivedAt.Valid {
				t := archivedAt.Time.UTC()
				r.EndedAt = &t
			} else {
				var lastHB sql.NullTime
				if err := d.queryRow(`SELECT MAX(received_at) FROM evidence_runtime WHERE source = ? AND deployment_id = ?`, r.Source, r.DeploymentID).Scan(&lastHB); err == nil && lastHB.Valid {
					t := lastHB.Time.UTC()
					r.EndedAt = &t
				}
			}
		}
	}

	// 4. Discover profiles from workers (always indexed & fast), plus evidence tables for single-run detail.
	profileSet := make(map[string]struct{})
	addProfile := func(p string) {
		p = strings.TrimSpace(p)
		if p != "" {
			profileSet[p] = struct{}{}
		}
	}

	profileQueries := []struct {
		sql  string
		args []any
	}{
		{`SELECT DISTINCT profile_name FROM workers WHERE source = ?`, []any{r.Source}},
	}
	if includeEvidenceProfiles {
		profileQueries = append(profileQueries,
			struct {
				sql  string
				args []any
			}{`SELECT DISTINCT COALESCE(json_extract(identity_json, '$.profile_name'), '') FROM evidence_runtime WHERE source = ? AND deployment_id = ? AND json_valid(identity_json)`, []any{r.Source, r.DeploymentID}},
			struct {
				sql  string
				args []any
			}{`SELECT DISTINCT COALESCE(NULLIF(evidence_profile, ''), json_extract(run_identity_json, '$.profile_name'), '') FROM evidence_verifications WHERE evidence_source = ? AND ` + verificationDeployment + ` = ?`, []any{r.Source, r.DeploymentID}},
		)
	}
	for _, q := range profileQueries {
		prows, err := d.query(q.sql, q.args...)
		if err != nil {
			return err
		}
		for prows.Next() {
			var p string
			if err := prows.Scan(&p); err == nil {
				addProfile(p)
			}
		}
		_ = prows.Close()
	}

	profiles := make([]string, 0, len(profileSet))
	for p := range profileSet {
		profiles = append(profiles, p)
	}
	sort.Strings(profiles)
	r.Profiles = profiles
	return nil
}

// ListPerfPoints projects time-series performance points directly from existing
// evidence_runtime, evidence_verifications, and evidence_events tables without
// introducing a second write path.
func (d *DB) ListPerfPoints(deploymentID int, profile string) ([]PerfPoint, error) {
	run, err := d.GetPerfRun(deploymentID)
	if err != nil || run == nil {
		return nil, err
	}
	profile = strings.TrimSpace(profile)

	window := EvidenceWindow{
		DeploymentID: run.DeploymentID,
		Start:        run.StartedAt,
		End:          run.EndedAt,
	}

	// Map worker_id -> profile_name as fallback for older/unpopulated identity fields.
	workerProfiles := make(map[string]string)
	wrows, err := d.query(`SELECT id, profile_name FROM workers WHERE source = ?`, run.Source)
	if err == nil {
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

	var points []PerfPoint

	// 1. Project runtime heartbeat samples (CPU %, RSS, Heap, Sync age, DB size).
	type prevCPU struct {
		pid         int
		startTicks  string
		cpuSeconds  float64
		collectedAt time.Time
		uptimeSec   float64
	}
	lastCPUByWorker := make(map[string]prevCPU)

	err = d.EachRuntimeEvidenceCompact(run.Source, run.DeploymentID, []EvidenceWindow{window}, func(e RuntimeEvidence) error {
		if !e.Attributed || (e.Kind != "" && e.Kind != "heartbeat") {
			return nil
		}
		if e.Run.DeploymentID != 0 && e.Run.DeploymentID != run.DeploymentID {
			return nil
		}
		p := resolveProfile(e.Run, "")
		if profile != "" && p != profile {
			return nil
		}
		if p == "" {
			return nil
		}

		var rt reporting.RuntimePayload
		if err := json.Unmarshal(e.RuntimeJSON, &rt); err != nil {
			return nil
		}

		sampleAt := e.ReceivedAt.UTC()
		if !rt.SnapshotCollectedAt.IsZero() {
			sampleAt = rt.SnapshotCollectedAt.UTC()
		}

		pt := PerfPoint{
			DeploymentID: run.DeploymentID,
			Profile:      p,
			At:           sampleAt,
		}

		// Derive CPU % from uninterrupted process CPU deltas (dropping process-reset intervals).
		if rt.LitestreamCPUSecondsTotal > 0 {
			wkey := e.Run.WorkerID
			if wkey == "" {
				wkey = p
			}
			curPID := rt.LitestreamProcess.PID
			curTicks := rt.LitestreamProcess.StartTicks
			if prev, ok := lastCPUByWorker[wkey]; ok {
				sameProc := (curPID == 0 && prev.pid == 0) || (curPID == prev.pid && curTicks == prev.startTicks)
				dt := sampleAt.Sub(prev.collectedAt).Seconds()
				dCPU := rt.LitestreamCPUSecondsTotal - prev.cpuSeconds
				if sameProc && dt > 0 && dCPU >= 0 && (rt.LitestreamUptimeSeconds == 0 || rt.LitestreamUptimeSeconds >= prev.uptimeSec) {
					pct := (dCPU / dt) * 100.0
					if !math.IsNaN(pct) && !math.IsInf(pct, 0) && pct >= 0 && pct <= 1600 {
						pt.CPUPct = floatPtr(pct)
					}
				}
			}
			if prev, ok := lastCPUByWorker[wkey]; !ok || sampleAt.After(prev.collectedAt) {
				lastCPUByWorker[wkey] = prevCPU{
					pid:         curPID,
					startTicks:  curTicks,
					cpuSeconds:  rt.LitestreamCPUSecondsTotal,
					collectedAt: sampleAt,
					uptimeSec:   rt.LitestreamUptimeSeconds,
				}
			}
		}

		if rt.LitestreamRSSBytes > 0 {
			pt.RSSMB = floatPtr(float64(rt.LitestreamRSSBytes) / (1024 * 1024))
		}
		if rt.LitestreamHeapInuseBytes > 0 && rt.LitestreamMemStatsMetricsPresent {
			pt.HeapMB = floatPtr(float64(rt.LitestreamHeapInuseBytes) / (1024 * 1024))
		} else if rt.LitestreamHeapInuseBytes > 0 {
			pt.HeapMB = floatPtr(float64(rt.LitestreamHeapInuseBytes) / (1024 * 1024))
		}

		// Sync age (freshness, labeled "Sync age" in UI).
		syncP50 := rt.LastSyncAgeP50Seconds
		if syncP50 <= 0 && rt.LastSyncAgeSeconds > 0 {
			syncP50 = rt.LastSyncAgeSeconds
		}
		syncP95 := rt.LastSyncAgeP95Seconds
		if syncP95 <= 0 && syncP50 > 0 {
			syncP95 = syncP50
		}
		if syncP50 > 0 {
			pt.SyncP50MS = floatPtr(syncP50 * 1000.0)
		}
		if syncP95 > 0 {
			pt.SyncP95MS = floatPtr(syncP95 * 1000.0)
		}

		dbBytes := rt.DBTotalSizeBytes
		if dbBytes <= 0 {
			dbBytes = rt.DBSizeBytes
		}
		if dbBytes > 0 {
			pt.DBSizeMB = floatPtr(float64(dbBytes) / (1024 * 1024))
		}

		if pt.CPUPct != nil || pt.RSSMB != nil || pt.HeapMB != nil || pt.SyncP50MS != nil || pt.DBSizeMB != nil {
			points = append(points, pt)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	// 2. Extract named verification phase durations from verification_passed events (deduped by worker + started_at).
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
	events, err := d.ListEvidenceEvents(run.Source, window)
	if err != nil {
		return nil, err
	}
	for _, ev := range events {
		if ev.EventType != "verification_passed" || ev.Details == "" {
			continue
		}
		var payload reporting.VerificationPayload
		if err := json.Unmarshal([]byte(ev.Details), &payload); err != nil {
			continue
		}
		if payload.DeploymentID != 0 && payload.DeploymentID != run.DeploymentID {
			continue
		}
		k := verKey{workerID: ev.WorkerID, startedAt: payload.StartedAt.UTC().UnixNano()}
		if _, exists := phasesByVer[k]; exists {
			continue
		}
		var vp verPhases
		var restoreValSum float64
		for _, step := range payload.Steps {
			vp.hasSteps = true
			if step.Status != "" && !strings.EqualFold(step.Status, "passed") && !strings.EqualFold(step.Status, "ok") {
				continue
			}
			if step.DurationMS <= 0 {
				continue
			}
			name := strings.ToLower(strings.TrimSpace(step.Name))
			switch {
			case name == "restore":
				if vp.restoreMS == 0 {
					vp.restoreMS = float64(step.DurationMS)
					vp.restoreKind = "restore"
				}
			case name == "restore_validate" || strings.HasPrefix(name, "restore_validate "):
				restoreValSum += float64(step.DurationMS)
			case name == "integrity_check":
				vp.integrityCheckMS += float64(step.DurationMS)
			case name == "compare":
				vp.compareMS += float64(step.DurationMS)
			}
		}
		if vp.restoreMS == 0 && restoreValSum > 0 {
			vp.restoreMS = restoreValSum
			vp.restoreKind = "restore_validate"
		}
		if vp.hasSteps {
			phasesByVer[k] = vp
		}
	}

	// 3. Project verification pass/fail/abort counts and restore phase durations.
	verifs, err := d.ListEvidenceVerifications(run.Source, window)
	if err != nil {
		return nil, err
	}
	seenVer := make(map[verKey]struct{})
	for _, v := range verifs {
		if !v.Attributed {
			continue
		}
		if v.Run.DeploymentID != 0 && v.Run.DeploymentID != run.DeploymentID {
			continue
		}
		p := resolveProfile(v.Run, "")
		if profile != "" && p != profile {
			continue
		}
		if p == "" {
			continue
		}
		k := verKey{workerID: v.WorkerID, startedAt: v.StartedAt.UTC().UnixNano()}
		if _, dup := seenVer[k]; dup {
			continue
		}
		seenVer[k] = struct{}{}

		at := v.StartedAt.UTC()
		if v.CompletedAt != nil && !v.CompletedAt.IsZero() {
			at = v.CompletedAt.UTC()
		}
		pt := PerfPoint{
			DeploymentID: run.DeploymentID,
			Profile:      p,
			At:           at,
		}
		switch strings.ToLower(strings.TrimSpace(v.Status)) {
		case "passed":
			pt.ChecksPassed = 1
			if v.DurationMS > 0 && !strings.EqualFold(v.CheckType, "coverage") {
				pt.VerifyTotalMS = floatPtr(float64(v.DurationMS))
			}
			// Prefer extracted named "restore" (or manydb "restore_validate") phase duration.
			if vp, ok := phasesByVer[k]; ok {
				if vp.restoreMS > 0 {
					pt.RestoreP50MS = floatPtr(vp.restoreMS)
					pt.RestoreP95MS = floatPtr(vp.restoreMS)
					pt.RestoreStepKind = vp.restoreKind
				}
				if vp.integrityCheckMS > 0 {
					pt.IntegrityCheckMS = floatPtr(vp.integrityCheckMS)
				}
				if vp.compareMS > 0 {
					pt.CompareMS = floatPtr(vp.compareMS)
				}
			} else if v.DurationMS > 0 && !strings.EqualFold(v.CheckType, "coverage") {
				ms := float64(v.DurationMS)
				pt.RestoreP50MS = floatPtr(ms)
				pt.RestoreP95MS = floatPtr(ms)
			}
		case "aborted":
			pt.ChecksAborted = 1
		case "failed":
			pt.ChecksFailed = 1
		case "pending":
			continue
		default:
			if v.Passed {
				pt.ChecksPassed = 1
			} else {
				pt.ChecksFailed = 1
			}
		}
		points = append(points, pt)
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

func floatPtr(v float64) *float64 { return &v }
