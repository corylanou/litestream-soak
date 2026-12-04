package orchestrator

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/corylanou/litestream-soak/internal/flyapi"
	"github.com/corylanou/litestream-soak/internal/model"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestIsWorkerVolumeNameMatchesAttemptAndLegacyOnly(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		want bool
	}{
		{name: "soak_worker_main_low_vol", want: true},
		{name: "soak_809f2c355f484aab9411d84b", want: true},
		{name: "soak_000000000000000000000000", want: true},
		{name: "soak_data", want: false},
		{name: "soakctl_data", want: false},
		{name: "soak_809f2c355f484aab9411d84", want: false},   // 23 hex chars
		{name: "soak_809f2c355f484aab9411d84ba", want: false}, // 25 hex chars
		{name: "soak_809f2c355f484aab9411d84z", want: false},  // non-hex
		{name: "soak_809F2C355F484AAB9411D84B", want: false},  // uppercase
	}
	for _, tc := range cases {
		if got := isWorkerVolumeName(tc.name); got != tc.want {
			t.Errorf("isWorkerVolumeName(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestVolumeInventoryGCDestroysAttemptVolumeAndSkipsActiveProvisioning(t *testing.T) {
	t.Parallel()

	volName := "soak_809f2c355f484aab9411d84b"
	volume := flyapi.Volume{
		ID:        "vol_attempt_stale",
		Name:      volName,
		State:     "created",
		SizeGB:    10,
		CreatedAt: time.Now().UTC().Add(-3 * time.Hour),
	}
	fake := newVolumeGCInventoryTestServer(t, volume, "pending_destroy")
	db := openTestDB(t)
	if err := db.CreateWorker(&model.Worker{
		ID:            "worker-main-sentinel-single",
		AppName:       "litestream-soak",
		Name:          "worker-main-sentinel-single",
		Status:        model.WorkerPending,
		Source:        "main",
		GitSHA:        "sha1",
		LitestreamSHA: "ls1",
		ProfileName:   "sentinel-single",
		ProfileConfig: "{}",
	}); err != nil {
		t.Fatalf("CreateWorker() error = %v", err)
	}
	attempt, err := db.BeginProvisioning(model.ProvisioningAttempt{
		ID:            "attempt-1",
		WorkerID:      "worker-main-sentinel-single",
		ImageRef:      "img:1",
		GitSHA:        "sha1",
		LitestreamSHA: "ls1",
		VolumeSizeGB:  10,
		VolumeName:    volName,
	})
	if err != nil {
		t.Fatalf("BeginProvisioning() error = %v", err)
	}

	manager := NewManager(fake.client, db, NewControlMetrics(db), nil, "litestream-soak", ReplicaConfig{}, "", "")

	// Active provisioning attempt must protect the unattached volume from GC.
	manager.syncVolumeInventory(t.Context(), time.Hour)
	if _, _, deletes := fake.requestCounts(); deletes != 0 {
		t.Fatalf("deletes while provisioning active = %d, want 0", deletes)
	}

	// Once abandoned, the attempt-named volume is eligible for GC.
	if err := db.AbandonProvisioning(*attempt, model.Event{WorkerID: attempt.WorkerID, EventType: "test_abandoned", Message: "abandoned"}); err != nil {
		t.Fatalf("AbandonProvisioning() error = %v", err)
	}
	manager.syncVolumeInventory(t.Context(), time.Hour)
	if _, _, deletes := fake.requestCounts(); deletes != 1 {
		t.Fatalf("deletes after provisioning abandoned = %d, want 1", deletes)
	}
}

func TestStoppedWorkerWithLiveResourcesIsRevisitedUntilDestroyed(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	worker := &model.Worker{
		ID:            "worker-pr-42-sentinel-single",
		AppName:       "litestream-soak",
		Name:          "worker-pr-42-sentinel-single",
		Status:        model.WorkerStopped,
		Source:        "pr-42",
		GitSHA:        "sha1",
		LitestreamSHA: "ls1",
		ProfileName:   "sentinel-single",
		ProfileConfig: "{}",
		FlyMachineID:  "mach-42",
		FlyVolumeID:   "vol-42",
	}
	if err := db.CreateWorker(worker); err != nil {
		t.Fatalf("CreateWorker() error = %v", err)
	}

	// Stopped worker whose resources were NOT destroyed must still be visible to PR polling.
	sources, err := db.ListWorkerSourcesWithLiveResources()
	if err != nil {
		t.Fatalf("ListWorkerSourcesWithLiveResources() error = %v", err)
	}
	if len(sources) != 1 || sources[0] != "pr-42" {
		t.Fatalf("ListWorkerSourcesWithLiveResources() = %v, want [pr-42]", sources)
	}

	// After MarkWorkerDestroyed, Fly IDs remain for forensics, ResourcesDestroyed() is true,
	// and the source is no longer listed as holding live resources.
	if err := db.MarkWorkerDestroyed(worker.ID); err != nil {
		t.Fatalf("MarkWorkerDestroyed() error = %v", err)
	}
	got, err := db.GetWorker(worker.ID)
	if err != nil {
		t.Fatalf("GetWorker() error = %v", err)
	}
	if !got.ResourcesDestroyed() {
		t.Fatal("ResourcesDestroyed() = false, want true")
	}
	if got.FlyMachineID != "mach-42" || got.FlyVolumeID != "vol-42" {
		t.Fatalf("forensic Fly IDs cleared unexpectedly: machine=%q volume=%q", got.FlyMachineID, got.FlyVolumeID)
	}
	sources, err = db.ListWorkerSourcesWithLiveResources()
	if err != nil {
		t.Fatalf("ListWorkerSourcesWithLiveResources() after destroy error = %v", err)
	}
	if len(sources) != 0 {
		t.Fatalf("ListWorkerSourcesWithLiveResources() after destroy = %v, want []", sources)
	}
}

func TestPendingReplicaCleanupRetriesFailedDelete(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n == 1 {
			http.Error(w, "transient 408", http.StatusRequestTimeout)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`))
	}))
	defer s3Server.Close()

	db := openTestDB(t)
	mgr := NewManager(nil, db, NewControlMetrics(db), nil, "litestream-soak", ReplicaConfig{
		Bucket:    "test-bucket",
		Endpoint:  s3Server.URL,
		AccessKey: "k",
		SecretKey: "s",
		Region:    "auto",
	}, "", "")

	worker := model.Worker{
		ID:          "worker-main-sentinel-single",
		Name:        "worker-main-sentinel-single",
		FlyVolumeID: "vol_failed_clear",
	}
	mgr.clearOldWorkerReplicaPrefix(context.Background(), worker)

	count, err := db.CountPendingReplicaCleanups()
	if err != nil {
		t.Fatalf("CountPendingReplicaCleanups() error = %v", err)
	}
	if count != 1 {
		t.Fatalf("pending replica cleanups after failure = %d, want 1", count)
	}

	// Make the entry immediately due and drain.
	if err := db.UpsertPendingReplicaCleanup(model.PendingReplicaCleanup{
		WorkerID:    worker.ID,
		WorkerName:  worker.Name,
		VolumeID:    worker.FlyVolumeID,
		Attempts:    1,
		LastError:   "retry now",
		NextRetryAt: time.Now().UTC().Add(-time.Minute),
	}); err != nil {
		t.Fatalf("UpsertPendingReplicaCleanup() error = %v", err)
	}

	mgr.drainPendingReplicaCleanups(context.Background())

	count, err = db.CountPendingReplicaCleanups()
	if err != nil {
		t.Fatalf("CountPendingReplicaCleanups() after drain error = %v", err)
	}
	if count != 0 {
		t.Fatalf("pending replica cleanups after drain = %d, want 0", count)
	}
}

func TestPRStatePollerSendsBearerTokenWhenConfigured(t *testing.T) {
	t.Parallel()

	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
		_, _ = w.Write([]byte(`{"number":99,"state":"open","merged":false,"labels":[],"base":{"repo":{"full_name":"benbjohnson/litestream"}}}`))
	}))
	defer srv.Close()

	db := openTestDB(t)
	mgr := NewManager(nil, db, nil, nil, "litestream-soak", ReplicaConfig{}, "", "")
	poller := NewPRStatePoller(PRStatePollerConfig{
		APIBaseURL:          srv.URL,
		GitHubToken:         "ghp_test_token_123",
		RepositoryAllowlist: []string{"benbjohnson/litestream"},
		Client:              srv.Client(),
	}, mgr)

	if _, err := poller.fetchPullRequestState(t.Context(), "benbjohnson/litestream", 99); err != nil {
		t.Fatalf("fetchPullRequestState() error = %v", err)
	}
	if gotAuth != "Bearer ghp_test_token_123" {
		t.Fatalf("Authorization header = %q, want %q", gotAuth, "Bearer ghp_test_token_123")
	}
}

func TestObserveEvidenceHoldsTracksCountAndOldestAge(t *testing.T) {
	now := time.Now().UTC()
	older := now.Add(-48 * time.Hour)
	newer := now.Add(-6 * time.Hour)

	db := openTestDB(t)
	m := NewControlMetrics(db)
	m.observeEvidenceHolds([]model.Worker{
		{ID: "w1", EvidenceHoldAt: &older},
		{ID: "w2", EvidenceHoldAt: &newer},
		{ID: "w3"},
	}, now)

	if got := testutil.ToFloat64(controlEvidenceHoldCount); got != 2 {
		t.Fatalf("soak_control_evidence_hold_count = %v, want 2", got)
	}
	oldestAge := testutil.ToFloat64(controlEvidenceHoldOldestAgeSeconds)
	if oldestAge < 47*3600 || oldestAge > 49*3600 {
		t.Fatalf("soak_control_evidence_hold_oldest_age_seconds = %v, want ~%v", oldestAge, 48*3600)
	}

	m.observeEvidenceHolds(nil, now)
	if got := testutil.ToFloat64(controlEvidenceHoldCount); got != 0 {
		t.Fatalf("soak_control_evidence_hold_count after clear = %v, want 0", got)
	}
	if got := testutil.ToFloat64(controlEvidenceHoldOldestAgeSeconds); got != 0 {
		t.Fatalf("soak_control_evidence_hold_oldest_age_seconds after clear = %v, want 0", got)
	}
}

func TestCreateWorkerUpsertResetsResourcesDestroyedAt(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	worker := &model.Worker{
		ID:            "worker-pr-77-sentinel-single",
		AppName:       "litestream-soak",
		Name:          "worker-pr-77-sentinel-single",
		Status:        model.WorkerRunning,
		Source:        "pr-77",
		GitSHA:        "sha1",
		LitestreamSHA: "ls1",
		ProfileName:   "sentinel-single",
		ProfileConfig: "{}",
		FlyMachineID:  "mach-old",
		FlyVolumeID:   "vol-old",
	}
	if err := db.CreateWorker(worker); err != nil {
		t.Fatalf("CreateWorker() error = %v", err)
	}
	if err := db.MarkWorkerDestroyed(worker.ID); err != nil {
		t.Fatalf("MarkWorkerDestroyed() error = %v", err)
	}

	// Re-provisioning the same worker ID must clear resources_destroyed_at.
	worker.Status = model.WorkerPending
	worker.GitSHA = "sha2"
	if err := db.CreateWorker(worker); err != nil {
		t.Fatalf("CreateWorker() reuse error = %v", err)
	}
	got, err := db.GetWorker(worker.ID)
	if err != nil {
		t.Fatalf("GetWorker() error = %v", err)
	}
	if got.ResourcesDestroyed() {
		t.Fatal("ResourcesDestroyed() after worker ID reuse = true, want false")
	}
}

func TestArchiveAndDestroySourceRevisitsStoppedWorkerWithLiveResources(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	if _, err := db.CreateDeployment(&model.Deployment{
		Source:        "pr-88",
		GitSHA:        "sha1",
		LitestreamSHA: "ls1",
		ImageRef:      "img:1",
		Status:        "ready",
	}); err != nil {
		t.Fatalf("CreateDeployment() error = %v", err)
	}
	stoppedLive := &model.Worker{
		ID:            "worker-pr-88-live",
		AppName:       "litestream-soak",
		Name:          "worker-pr-88-live",
		Status:        model.WorkerStopped,
		Source:        "pr-88",
		GitSHA:        "sha1",
		LitestreamSHA: "ls1",
		ProfileName:   "sentinel-single",
		ProfileConfig: "{}",
		FlyMachineID:  "mach-88-live",
		FlyVolumeID:   "vol-88-live",
	}
	alreadyDestroyed := &model.Worker{
		ID:            "worker-pr-88-gone",
		AppName:       "litestream-soak",
		Name:          "worker-pr-88-gone",
		Status:        model.WorkerStopped,
		Source:        "pr-88",
		GitSHA:        "sha1",
		LitestreamSHA: "ls1",
		ProfileName:   "sentinel-manydb",
		ProfileConfig: "{}",
		FlyMachineID:  "mach-88-gone",
		FlyVolumeID:   "vol-88-gone",
	}
	if err := db.CreateWorker(stoppedLive); err != nil {
		t.Fatalf("CreateWorker(stoppedLive) error = %v", err)
	}
	if err := db.CreateWorker(alreadyDestroyed); err != nil {
		t.Fatalf("CreateWorker(alreadyDestroyed) error = %v", err)
	}
	if err := db.MarkWorkerDestroyed(alreadyDestroyed.ID); err != nil {
		t.Fatalf("MarkWorkerDestroyed() error = %v", err)
	}

	var destroyedMachines, destroyedVolumes atomic.Int32
	flyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodDelete && r.URL.Path == "/apps/litestream-soak/machines/mach-88-live":
			destroyedMachines.Add(1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodDelete && r.URL.Path == "/apps/litestream-soak/volumes/vol-88-live":
			destroyedVolumes.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected Fly request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer flyServer.Close()

	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`))
	}))
	defer s3Server.Close()

	flyClient := flyapi.NewClientWithBaseURL("litestream-soak", "token", flyServer.URL)
	mgr := NewManager(flyClient, db, NewControlMetrics(db), nil, "litestream-soak", ReplicaConfig{
		Bucket:    "test-bucket",
		Endpoint:  s3Server.URL,
		AccessKey: "k",
		SecretKey: "s",
		Region:    "auto",
	}, "", "")

	resp, err := mgr.archiveAndDestroySource(t.Context(), "pr-88")
	if err != nil {
		t.Fatalf("archiveAndDestroySource() error = %v", err)
	}
	if resp.DestroyedWorkers != 1 || resp.AlreadyStoppedWorkers != 1 {
		t.Fatalf("teardown counts = destroyed:%d already_stopped:%d failed:%d workers:%+v, want 1/1/0", resp.DestroyedWorkers, resp.AlreadyStoppedWorkers, resp.FailedWorkers, resp.Workers)
	}
	if destroyedMachines.Load() != 1 || destroyedVolumes.Load() != 1 {
		t.Fatalf("Fly deletes = machines:%d volumes:%d, want 1/1", destroyedMachines.Load(), destroyedVolumes.Load())
	}
}

func TestAuxiliaryCoveragePassPreservesPrimaryFailureHealthDormancyAndAlertDedupe(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	workerID := "worker-main-sentinel-single"
	if err := db.CreateWorker(&model.Worker{
		ID:            workerID,
		AppName:       "litestream-soak",
		Name:          workerID,
		Status:        model.WorkerRunning,
		Source:        "main",
		GitSHA:        "sha1",
		LitestreamSHA: "ls1",
		ProfileName:   "sentinel-single",
		ProfileConfig: "{}",
	}); err != nil {
		t.Fatalf("CreateWorker() error = %v", err)
	}

	now := time.Now().UTC()
	// Record 3 failing integrity checks interleaved with 3 passing coverage checks.
	for i := 0; i < 3; i++ {
		ts := now.Add(-time.Duration(30-i*10) * time.Hour)
		vFail := &model.Verification{
			WorkerID:     workerID,
			StartedAt:    ts,
			Status:       "failed",
			CheckType:    "integrity",
			Passed:       false,
			ErrorMessage: "restore checksum mismatch",
		}
		if err := db.RecordVerification(vFail); err != nil {
			t.Fatalf("RecordVerification(fail %d) error = %v", i, err)
		}
		vCov := &model.Verification{
			WorkerID:  workerID,
			StartedAt: ts.Add(time.Minute),
			Status:    "passed",
			CheckType: "coverage",
			Passed:    true,
		}
		if err := db.RecordVerification(vCov); err != nil {
			t.Fatalf("RecordVerification(cov %d) error = %v", i, err)
		}
	}

	// 1. Passing coverage check must see that integrity is still failing.
	otherFailing, err := db.HasActiveFailingCheckType(workerID, "coverage")
	if err != nil {
		t.Fatalf("HasActiveFailingCheckType(coverage) error = %v", err)
	}
	if !otherFailing {
		t.Fatal("HasActiveFailingCheckType(coverage) = false, want true")
	}

	// 2. Dormancy candidate detection must still detect the 3-failure integrity streak.
	verifications, err := db.ListVerifications(workerID, 20)
	if err != nil {
		t.Fatalf("ListVerifications() error = %v", err)
	}
	cand, ok := detectDormancyCandidate(verifications, now, 24*time.Hour, 3)
	if !ok || cand.Count != 3 {
		t.Fatalf("detectDormancyCandidate() = (%+v, %v), want count=3, ok=true", cand, ok)
	}

	// 3. Alert deduplication must suppress a repeated identical integrity failure even
	// when a passing coverage check sits between the two integrity failures.
	dispatcher := NewAlertDispatcher(db, "", "", "")
	latestFail := verifications[1] // verifications[0] is the latest coverage pass; [1] is the latest integrity fail.
	if latestFail.CheckType != "integrity" || !latestFail.Failed() {
		t.Fatalf("expected verifications[1] to be latest integrity failure, got %+v", latestFail)
	}
	if dispatcher.shouldAlertVerificationFailure(workerID, latestFail) {
		t.Fatal("shouldAlertVerificationFailure() = true for repeated identical integrity failure after interleaved coverage pass, want false")
	}
}

func TestGateProfileEnvDerivesFromRealGateSpec(t *testing.T) {
	t.Parallel()

	vfsEnv, err := GateProfileEnv("gate-vfs")
	if err != nil {
		t.Fatalf("GateProfileEnv(gate-vfs) error = %v", err)
	}
	if vfsEnv["VFS_READER_CHECK"] != "true" || vfsEnv["LTX_COVERAGE_CHECK"] != "true" {
		t.Fatalf("gate-vfs env missing expected flags: %+v", vfsEnv)
	}
	if _, leaked := vfsEnv["CONTROL_BASE_URL"]; leaked {
		t.Fatal("gate-vfs env must strip Fly/control-plane keys")
	}

	walEnv, err := GateProfileEnv("gate-walreset")
	if err != nil {
		t.Fatalf("GateProfileEnv(gate-walreset) error = %v", err)
	}
	if walEnv["WAL_RESET_CHECK"] != "true" || walEnv["SNAPSHOT_INTERVAL"] != "8760h" {
		t.Fatalf("gate-walreset env missing expected flags: %+v", walEnv)
	}

	if _, err := GateProfileEnv("nonexistent-gate"); err == nil {
		t.Fatal("GateProfileEnv(nonexistent-gate) = nil, want error")
	}
}
