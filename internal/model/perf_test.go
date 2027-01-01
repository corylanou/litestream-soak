package model

import (
	"encoding/json"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/corylanou/litestream-soak/internal/reporting"
)

func TestPerfBenchResultsUpsertAndList(t *testing.T) {
	t.Parallel()

	db, err := Open(filepath.Join(t.TempDir(), "soak.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	depID := 42
	in := []PerfBenchResult{
		{Scenario: "first_copy", Metric: "duration_ms", Value: 719.3, Variant: "mixed"},
		{Scenario: "snapshot_restore", Metric: "duration_ms", Value: 915.2, Variant: "mixed"},
	}
	if err := db.UpsertPerfBenchResults(depID, "local darwin/arm64 seed=7", in); err != nil {
		t.Fatalf("UpsertPerfBenchResults: %v", err)
	}

	// Upsert updated value idempotently.
	if err := db.UpsertPerfBenchResults(depID, "local darwin/arm64 seed=7 v2", []PerfBenchResult{
		{Scenario: "first_copy", Metric: "duration_ms", Value: 650.0, Variant: "mixed"},
	}); err != nil {
		t.Fatalf("UpsertPerfBenchResults update: %v", err)
	}

	got, err := db.ListPerfBenchResults(depID)
	if err != nil {
		t.Fatalf("ListPerfBenchResults: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2", len(got))
	}
	if got[0].Scenario != "first_copy" || got[0].Value != 650.0 || got[0].Provenance != "local darwin/arm64 seed=7 v2" {
		t.Fatalf("got[0] = %+v, want updated first_copy", got[0])
	}
	if got[1].Scenario != "snapshot_restore" || got[1].Value != 915.2 {
		t.Fatalf("got[1] = %+v, want snapshot_restore", got[1])
	}
}

func TestListPerfPointsProjectsEvidenceAndRestoreStep(t *testing.T) {
	t.Parallel()

	db, err := Open(filepath.Join(t.TempDir(), "soak.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	baseTime := time.Date(2027, 1, 1, 2, 0, 0, 0, time.UTC)
	source := "rc-f5caac05-abcd"
	depID64, err := db.CreateDeployment(&Deployment{
		Source:        source,
		GitSHA:        "soaksha1",
		LitestreamSHA: "f5caac05",
		ImageRef:      "img:1",
		WorkloadSHA:   "ae88b164",
		Status:        "ready",
		StartedAt:     baseTime,
	})
	if err != nil {
		t.Fatalf("CreateDeployment: %v", err)
	}
	depID := int(depID64)
	if _, err := db.writer.Exec(`UPDATE deployments SET started_at = ? WHERE id = ?`, baseTime, depID); err != nil {
		t.Fatalf("update started_at: %v", err)
	}

	ident := reporting.WorkerIdentity{
		DeploymentID:  depID,
		WorkerID:      "worker-rc-gate-remote",
		Source:        source,
		ProfileName:   "gate-remote",
		LitestreamSHA: "f5caac05",
		GitSHA:        "soaksha1",
	}

	// Two consecutive heartbeats from the same PID -> CPU delta = 2.5s / 100s = 2.5%.
	rt1 := reporting.RuntimePayload{
		SnapshotCollectedAt:              baseTime.Add(1 * time.Minute),
		LitestreamProcess:                reporting.ProcessObservation{PID: 100, StartTicks: "55"},
		LitestreamCPUSecondsTotal:        10.0,
		LitestreamUptimeSeconds:          60,
		LitestreamRSSBytes:               64 * 1024 * 1024,
		LitestreamHeapInuseBytes:         16 * 1024 * 1024,
		LitestreamMemStatsMetricsPresent: true,
		LastSyncAgeP50Seconds:            0.25,
		LastSyncAgeP95Seconds:            0.40,
		DBTotalSizeBytes:                 120 * 1024 * 1024,
	}
	rt2 := reporting.RuntimePayload{
		SnapshotCollectedAt:              baseTime.Add(1*time.Minute + 100*time.Second),
		LitestreamProcess:                reporting.ProcessObservation{PID: 100, StartTicks: "55"},
		LitestreamCPUSecondsTotal:        12.5,
		LitestreamUptimeSeconds:          160,
		LitestreamRSSBytes:               72 * 1024 * 1024,
		LitestreamHeapInuseBytes:         20 * 1024 * 1024,
		LitestreamMemStatsMetricsPresent: true,
		LastSyncAgeP50Seconds:            0.20,
		LastSyncAgeP95Seconds:            0.35,
		DBTotalSizeBytes:                 128 * 1024 * 1024,
	}
	// Third heartbeat after process restart (PID changed) -> CPU delta must be dropped (nil).
	rt3 := reporting.RuntimePayload{
		SnapshotCollectedAt:              baseTime.Add(4 * time.Minute),
		LitestreamProcess:                reporting.ProcessObservation{PID: 200, StartTicks: "99"},
		LitestreamCPUSecondsTotal:        1.0,
		LitestreamUptimeSeconds:          10,
		LitestreamRSSBytes:               50 * 1024 * 1024,
		LitestreamHeapInuseBytes:         12 * 1024 * 1024,
		LitestreamMemStatsMetricsPresent: true,
	}

	for _, rt := range []reporting.RuntimePayload{rt1, rt2, rt3} {
		raw, _ := json.Marshal(rt)
		if err := db.RecordRuntimeEvidence(ident, raw, true, "heartbeat"); err != nil {
			t.Fatalf("RecordRuntimeEvidence: %v", err)
		}
	}

	// Record a verification + matching verification_passed event containing a named "restore" step (1234ms)
	// inside a 5000ms total verification cycle — ListPerfPoints must prefer 1234ms!
	verStart := baseTime.Add(5 * time.Minute)
	verEnd := verStart.Add(5 * time.Second)
	ver := &Verification{
		WorkerID:    ident.WorkerID,
		StartedAt:   verStart,
		CompletedAt: &verEnd,
		Status:      "passed",
		CheckType:   "integrity",
		Passed:      true,
		DurationMS:  5000,
		Run:         ident,
		Attributed:  true,
	}
	if err := db.RecordVerification(ver); err != nil {
		t.Fatalf("RecordVerification: %v", err)
	}
	evPayload := reporting.VerificationPayload{
		WorkerIdentity: ident,
		StartedAt:      verStart,
		CompletedAt:    verEnd,
		Status:         "passed",
		Passed:         true,
		DurationMS:     5000,
		Steps: []reporting.VerificationStep{
			{Name: "checkpoint", Status: "passed", DurationMS: 400},
			{Name: "restore", Status: "passed", DurationMS: 1234},
			{Name: "integrity_check", Status: "passed", DurationMS: 3366},
		},
	}
	evJSON, _ := json.Marshal(evPayload)
	if err := db.RecordEvent(ident.WorkerID, "verification_passed", "passed", string(evJSON)); err != nil {
		t.Fatalf("RecordEvent: %v", err)
	}

	pts, err := db.ListPerfPoints(depID, "gate-remote")
	if err != nil {
		t.Fatalf("ListPerfPoints: %v", err)
	}
	if len(pts) != 4 {
		t.Fatalf("len(pts) = %d, want 4", len(pts))
	}
	// Point 1 (rt2): CPU % = 2.5, RSS = 72 MB, Sync p50 = 200ms
	if pts[1].CPUPct == nil || math.Abs(*pts[1].CPUPct-2.5) > 0.01 {
		t.Fatalf("pts[1].CPUPct = %v, want 2.5", pts[1].CPUPct)
	}
	if pts[1].RSSMB == nil || math.Abs(*pts[1].RSSMB-72.0) > 0.01 {
		t.Fatalf("pts[1].RSSMB = %v, want 72.0", pts[1].RSSMB)
	}
	if pts[1].SyncP50MS == nil || math.Abs(*pts[1].SyncP50MS-200.0) > 0.01 {
		t.Fatalf("pts[1].SyncP50MS = %v, want 200.0", pts[1].SyncP50MS)
	}
	// Point 2 (rt3 after restart): CPU % must be nil (reset interval dropped)
	if pts[2].CPUPct != nil {
		t.Fatalf("pts[2].CPUPct = %v, want nil after PID change", *pts[2].CPUPct)
	}
	// Point 3 (verification): must extract named "restore" step = 1234ms, not total 5000ms
	if pts[3].ChecksPassed != 1 || pts[3].RestoreP50MS == nil || *pts[3].RestoreP50MS != 1234.0 {
		t.Fatalf("pts[3] = %+v, want ChecksPassed=1 RestoreP50MS=1234", pts[3])
	}
}
