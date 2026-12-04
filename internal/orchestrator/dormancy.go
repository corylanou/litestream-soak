package orchestrator

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/corylanou/litestream-soak/internal/flyapi"
	"github.com/corylanou/litestream-soak/internal/model"
	"github.com/corylanou/litestream-soak/internal/reporting"
	workerconfig "github.com/corylanou/litestream-soak/internal/worker"
	"github.com/corylanou/litestream-soak/internal/workload"
	"github.com/google/uuid"
)

type DormancyPolicy struct {
	Threshold     time.Duration
	CheckInterval time.Duration
	MinFailures   int
}

type dormancyCandidate struct {
	Signature string
	Since     time.Time
	Count     int
}

func normalizeWorkloadConfig(cfg workload.Config) workload.Config {
	if cfg.InitialSize == "" {
		cfg.InitialSize = "5MB"
	}
	if cfg.VerifyInterval == "" {
		cfg.VerifyInterval = "30m"
	}
	if cfg.SnapshotInterval == "" {
		cfg.SnapshotInterval = "10m"
	}
	if cfg.SyncInterval == "" {
		cfg.SyncInterval = "1s"
	}
	if cfg.LoadMode == "" {
		cfg.LoadMode = "synthetic"
	}
	if cfg.UsesTigrisReplica() {
		cfg.ReplicaBackend = ""
	}
	if cfg.CPUs == 0 {
		cfg.CPUs = 1
	}
	if cfg.MemoryMB == 0 {
		cfg.MemoryMB = 1024
	}
	if cfg.NumDatabases > 0 {
		if cfg.MaxRowsPerDatabase == 0 {
			cfg.MaxRowsPerDatabase = workload.DefaultMaxRowsPerDatabase(cfg.NumDatabases)
		}
		if cfg.ActivePercent == 0 && !cfg.ActivePercentSet {
			cfg.ActivePercent = 2
		}
		if strings.TrimSpace(cfg.ActiveRotateInterval) == "" {
			cfg.ActiveRotateInterval = "30m"
		}
		if cfg.ActiveSetSeed == 0 {
			cfg.ActiveSetSeed = 1
		}
		if strings.TrimSpace(cfg.ConfigMode) == "" {
			cfg.ConfigMode = "list"
		}
		if cfg.VerifySampleSize == 0 {
			cfg.VerifySampleSize = 5
		}
		if cfg.VerifyChangedLimit == 0 {
			cfg.VerifyChangedLimit = 100
		}
	}
	return cfg
}

func (m *Manager) workerEnv(worker model.Worker, workloadCfg workload.Config) map[string]string {
	s3Path := workerReplicaPath(worker)
	env := map[string]string{
		"WORKER_ID":           worker.ID,
		"WORKER_NAME":         worker.Name,
		"GIT_SHA":             worker.GitSHA,
		"SOURCE":              worker.Source,
		"PROFILE":             worker.ProfileName,
		"INITIAL_SIZE":        workloadCfg.InitialSize,
		"VERIFY_INTERVAL":     workloadCfg.VerifyInterval,
		"VERIFY_TYPE":         workloadCfg.VerifyType,
		"SNAPSHOT_INTERVAL":   workloadCfg.SnapshotInterval,
		"SYNC_INTERVAL":       workloadCfg.SyncInterval,
		"LOAD_MODE":           workloadCfg.LoadMode,
		"REPLICA_BACKEND":     workloadCfg.ReplicaBackendName(),
		"REPLICA_TYPE":        workload.ReplicaTypeForBackend(workloadCfg.ReplicaBackend),
		"S3_BUCKET":           m.replica.Bucket,
		"BUCKET_NAME":         m.replica.Bucket,
		"S3_PATH":             s3Path,
		"S3_ENDPOINT":         m.replica.Endpoint,
		"AWS_ENDPOINT_URL_S3": m.replica.Endpoint,
		"CONTROL_BASE_URL":    m.controlBaseURL,
	}
	if workloadCfg.LoadMode == "queue" || workloadCfg.LoadMode == "cache" {
		env["CHURN_CONFIG"] = workloadCfg.Churn.JSON()
	}
	if token := strings.TrimSpace(os.Getenv("SOAK_WORKER_TOKEN")); token != "" {
		env["SOAK_WORKER_TOKEN"] = token
	}
	if m.replica.AccessKey != "" {
		env["AWS_ACCESS_KEY_ID"] = m.replica.AccessKey
	}
	if m.replica.SecretKey != "" {
		env["AWS_SECRET_ACCESS_KEY"] = m.replica.SecretKey
	}
	if m.replica.Region != "" {
		env["AWS_REGION"] = m.replica.Region
	}
	if strings.TrimSpace(worker.LitestreamSHA) != "" {
		env["LITESTREAM_SHA"] = worker.LitestreamSHA
	}

	if workloadCfg.WriteRate > 0 {
		env["WRITE_RATE"] = fmt.Sprintf("%d", workloadCfg.WriteRate)
	}
	if workloadCfg.Pattern != "" {
		env["PATTERN"] = workloadCfg.Pattern
	}
	if workloadCfg.PayloadSize > 0 {
		env["PAYLOAD_SIZE"] = fmt.Sprintf("%d", workloadCfg.PayloadSize)
	}
	if workloadCfg.ReadRatio > 0 {
		env["READ_RATIO"] = fmt.Sprintf("%.2f", workloadCfg.ReadRatio)
	}
	if workloadCfg.PopulateIndexRatio > 0 {
		env["POPULATE_INDEX_RATIO"] = strconv.FormatFloat(workloadCfg.PopulateIndexRatio, 'f', -1, 64)
	}
	if workloadCfg.PopulateStopOnFailure {
		env["POPULATE_STOP_ON_FAILURE"] = "true"
	}
	if workloadCfg.Workers > 0 {
		env["LOAD_WORKERS"] = fmt.Sprintf("%d", workloadCfg.Workers)
	}
	if strings.TrimSpace(workloadCfg.MonitorInterval) != "" {
		env["MONITOR_INTERVAL"] = workloadCfg.MonitorInterval
	}
	if strings.TrimSpace(workloadCfg.L1CompactionInterval) != "" {
		env["L1_COMPACTION_INTERVAL"] = workloadCfg.L1CompactionInterval
	}
	if strings.TrimSpace(workloadCfg.L2CompactionInterval) != "" {
		env["L2_COMPACTION_INTERVAL"] = workloadCfg.L2CompactionInterval
	}
	if strings.TrimSpace(workloadCfg.L3CompactionInterval) != "" {
		env["L3_COMPACTION_INTERVAL"] = workloadCfg.L3CompactionInterval
	}
	if strings.TrimSpace(workloadCfg.L0Retention) != "" {
		env["L0_RETENTION"] = workloadCfg.L0Retention
	}
	if strings.TrimSpace(workloadCfg.L0RetentionCheckInterval) != "" {
		env["L0_RETENTION_CHECK_INTERVAL"] = workloadCfg.L0RetentionCheckInterval
	}
	if workloadCfg.S3PartSize != "" {
		env["LITESTREAM_S3_PART_SIZE"] = workloadCfg.S3PartSize
	}
	if workloadCfg.S3Concurrency > 0 {
		env["LITESTREAM_S3_CONCURRENCY"] = fmt.Sprintf("%d", workloadCfg.S3Concurrency)
	}
	if strings.TrimSpace(workloadCfg.VerifySyncDegradedAfter) != "" {
		env["VERIFY_SYNC_DEGRADED_AFTER"] = workloadCfg.VerifySyncDegradedAfter
	}
	if strings.TrimSpace(workloadCfg.VerifySyncTimeout) != "" {
		env["VERIFY_SYNC_TIMEOUT"] = workloadCfg.VerifySyncTimeout
	}
	for key, value := range map[string]string{
		"VERIFY_SOURCE_SNAPSHOT_BUDGET": workloadCfg.VerifySourceSnapshotBudget,
		"VERIFY_RESTORE_BUDGET":         workloadCfg.VerifyRestoreBudget,
		"VERIFY_INTEGRITY_CHECK_BUDGET": workloadCfg.VerifyIntegrityCheckBudget,
		"VERIFY_COMPARE_BUDGET":         workloadCfg.VerifyCompareBudget,
	} {
		if strings.TrimSpace(value) != "" {
			env[key] = value
		}
	}
	if strings.TrimSpace(workloadCfg.DiskFullNoProgressWindow) != "" {
		env["DISK_FULL_NO_PROGRESS_WINDOW"] = workloadCfg.DiskFullNoProgressWindow
	}
	if workloadCfg.DiskFullRecoveryReserve > 0 {
		env["DISK_FULL_RECOVERY_RESERVE_BYTES"] = fmt.Sprintf("%d", workloadCfg.DiskFullRecoveryReserve)
	}
	if strings.TrimSpace(workloadCfg.DiskFullRecoveryTimeout) != "" {
		env["DISK_FULL_RECOVERY_TIMEOUT"] = workloadCfg.DiskFullRecoveryTimeout
	}
	if workloadCfg.S3FaultProxyEnabled && workloadCfg.UsesTigrisReplica() {
		env["S3_FAULT_PROXY_ENABLED"] = "true"
		env["S3_FAULT_PROXY_TARGET_ENDPOINT"] = m.replica.Endpoint
	}
	if strings.TrimSpace(workloadCfg.S3FaultProxyMode) != "" {
		env["S3_FAULT_PROXY_MODE"] = workloadCfg.S3FaultProxyMode
	}
	if workloadCfg.MeteringWindow {
		env["SOAK_METERING_WINDOW"] = "true"
	}
	if workloadCfg.S3ObserveProxyRequired {
		env["S3_OBSERVE_PROXY_REQUIRED"] = "true"
	}
	if workloadCfg.S3FaultProxyListenAddr != "" {
		env["S3_FAULT_PROXY_LISTEN_ADDR"] = workloadCfg.S3FaultProxyListenAddr
	}
	if workloadCfg.S3FaultProxyMinContentLength > 0 {
		env["S3_FAULT_PROXY_MIN_CONTENT_LENGTH"] = fmt.Sprintf("%d", workloadCfg.S3FaultProxyMinContentLength)
	}
	if workloadCfg.S3FaultProxyResetAfterBytes > 0 {
		env["S3_FAULT_PROXY_RESET_AFTER_BYTES"] = fmt.Sprintf("%d", workloadCfg.S3FaultProxyResetAfterBytes)
	}
	if workloadCfg.S3FaultProxyFailFirstAttempts > 0 {
		env["S3_FAULT_PROXY_FAIL_FIRST_ATTEMPTS"] = fmt.Sprintf("%d", workloadCfg.S3FaultProxyFailFirstAttempts)
	}
	if workloadCfg.S3FaultProxyMaxFailures > 0 {
		env["S3_FAULT_PROXY_MAX_FAILURES"] = fmt.Sprintf("%d", workloadCfg.S3FaultProxyMaxFailures)
	}
	if strings.TrimSpace(workloadCfg.S3FaultProxySourceLevel) != "" {
		env["S3_FAULT_PROXY_SOURCE_LEVEL"] = workloadCfg.S3FaultProxySourceLevel
	}
	if workloadCfg.S3FaultProxyRequireObservedSourceGet {
		env["S3_FAULT_PROXY_REQUIRE_OBSERVED_SOURCE_GET"] = "true"
	}
	if workloadCfg.S3FaultProxyRequireObservedSourceRangeGet {
		env["S3_FAULT_PROXY_REQUIRE_OBSERVED_SOURCE_RANGE_GET"] = "true"
	}
	if workloadCfg.ReplicaLevelReporting {
		env["REPLICA_LEVEL_REPORTING"] = "true"
	}
	if workloadCfg.NumDatabases > 0 {
		env["NUM_DATABASES"] = fmt.Sprintf("%d", workloadCfg.NumDatabases)
		if workloadCfg.MaxRowsPerDatabase > 0 {
			env["MAX_ROWS_PER_DATABASE"] = fmt.Sprintf("%d", workloadCfg.MaxRowsPerDatabase)
		}
		env["ACTIVE_PERCENT"] = fmt.Sprintf("%.2f", workloadCfg.ActivePercent)
	}
	if strings.TrimSpace(workloadCfg.ActiveRotateInterval) != "" {
		env["ACTIVE_ROTATE_INTERVAL"] = workloadCfg.ActiveRotateInterval
	}
	if workloadCfg.ActiveSetSeed != 0 {
		env["ACTIVE_SET_SEED"] = fmt.Sprintf("%d", workloadCfg.ActiveSetSeed)
	}
	if strings.TrimSpace(workloadCfg.ConfigMode) != "" {
		env["CONFIG_MODE"] = workloadCfg.ConfigMode
	}
	if workloadCfg.VerifySampleSize > 0 {
		env["VERIFY_SAMPLE_SIZE"] = fmt.Sprintf("%d", workloadCfg.VerifySampleSize)
	}
	if workloadCfg.VerifyChangedLimit > 0 {
		env["VERIFY_CHANGED_LIMIT"] = fmt.Sprintf("%d", workloadCfg.VerifyChangedLimit)
	}
	if workloadCfg.ReplicationLagThreshold > 0 {
		env["REPLICATION_LAG_THRESHOLD"] = fmt.Sprintf("%d", workloadCfg.ReplicationLagThreshold)
	}
	if workloadCfg.TruncatePageN != nil {
		env["TRUNCATE_PAGE_N"] = fmt.Sprintf("%d", *workloadCfg.TruncatePageN)
	}
	if strings.TrimSpace(workloadCfg.PinnedReaderHold) != "" {
		env["PINNED_READER_HOLD"] = workloadCfg.PinnedReaderHold
	}
	if strings.TrimSpace(workloadCfg.PinnedReaderPause) != "" {
		env["PINNED_READER_PAUSE"] = workloadCfg.PinnedReaderPause
	}
	if strings.TrimSpace(workloadCfg.StressScenarios) != "" {
		env["STRESS_SCENARIOS"] = workloadCfg.StressScenarios
		env["STRESS_SCENARIO_PHASE"] = workloadCfg.StressScenarioPhase
	}
	if workloadCfg.UpgradeLane {
		env["UPGRADE_LANE"] = "true"
		if strings.TrimSpace(workloadCfg.UpgradeWarmup) != "" {
			env["UPGRADE_WARMUP"] = workloadCfg.UpgradeWarmup
		}
		if strings.TrimSpace(workloadCfg.UpgradePostSnapshotInterval) != "" {
			env["UPGRADE_POST_SNAPSHOT_INTERVAL"] = workloadCfg.UpgradePostSnapshotInterval
		}
		if workloadCfg.UpgradeDeleteL9AtSwitch {
			env["UPGRADE_DELETE_L9_AT_SWITCH"] = "true"
		}
	}
	if workloadCfg.FollowCheck {
		env["FOLLOW_CHECK"] = "true"
	}
	if workloadCfg.CompactionProgressCheck {
		env["COMPACTION_PROGRESS_CHECK"] = "true"
	}
	if workloadCfg.LTXCoverageCheck {
		env["LTX_COVERAGE_CHECK"] = "true"
	}
	if workloadCfg.VFSReaderCheck {
		env["VFS_READER_CHECK"] = "true"
	}
	if workloadCfg.WALResetCheck {
		env["WAL_RESET_CHECK"] = "true"
	}
	if workloadCfg.CompactionL0ObjectBound > 0 {
		env["COMPACTION_L0_OBJECT_BOUND"] = fmt.Sprintf("%d", workloadCfg.CompactionL0ObjectBound)
	}
	if workloadCfg.CompactionL1ObjectBound > 0 {
		env["COMPACTION_L1_OBJECT_BOUND"] = fmt.Sprintf("%d", workloadCfg.CompactionL1ObjectBound)
	}
	if workloadCfg.ReplayDataset != "" {
		env["REPLAY_DATASET"] = workloadCfg.ReplayDataset
	}
	if workloadCfg.ReplayDataPath != "" {
		env["REPLAY_DATA_PATH"] = workloadCfg.ReplayDataPath
	}
	if workloadCfg.ReplayDataURL != "" {
		env["REPLAY_DATA_URL"] = workloadCfg.ReplayDataURL
	}
	if workloadCfg.ReplaySpeed > 0 {
		env["REPLAY_SPEED"] = fmt.Sprintf("%.2f", workloadCfg.ReplaySpeed)
	}
	if !workloadCfg.ReplayLoop {
		env["REPLAY_LOOP"] = "false"
	}

	return env
}

func (m *Manager) flyClientForWorker(worker model.Worker) *flyapi.Client {
	appName := strings.TrimSpace(worker.AppName)
	if appName == "" {
		appName = m.appName
	}
	return m.fly.ForApp(appName)
}

func (m *Manager) createWorkerMachine(ctx context.Context, worker model.Worker, imageRef string, volumeID string, workloadCfg workload.Config) (*flyapi.Machine, error) {
	workloadCfg = normalizeWorkloadConfig(workloadCfg)
	if strings.TrimSpace(worker.FlyVolumeID) == "" {
		worker.FlyVolumeID = volumeID
	}
	env := m.workerEnv(worker, workloadCfg)
	env["SOAK_RUN_ID"] = uuid.NewString()
	provisioning, err := m.db.ActiveProvisioning(worker.ID)
	if err != nil {
		return nil, err
	}
	if provisioning != nil {
		env["SOAK_RUN_ID"] = provisioning.ID
	}

	var deployment *model.Deployment
	if provisioning == nil {
		deployment, err = m.db.GetLatestDeployment(worker.Source)
		if err != nil {
			return nil, fmt.Errorf("get worker deployment: %w", err)
		}
	}
	effectiveConfig, err := workerconfig.WorkloadFromEnvironment(env)
	if err != nil {
		return nil, fmt.Errorf("resolve expected worker config: %w", err)
	}
	expectedProfile := effectiveConfig.JSON()
	env["SOAK_WORKLOAD_ID"] = fmt.Sprintf("%x", sha256.Sum256([]byte(expectedProfile)))
	identity := reporting.WorkerIdentity{
		ImageRef:      imageRef,
		VolumeID:      volumeID,
		ProfileConfig: expectedProfile,
		WorkloadID:    env["SOAK_WORKLOAD_ID"],
		WorkerID:      worker.ID,
		RunID:         env["SOAK_RUN_ID"],
		GitSHA:        worker.GitSHA,
		LitestreamSHA: worker.LitestreamSHA,
		Source:        worker.Source,
		ProfileName:   worker.ProfileName,
	}
	if provisioning != nil {
		identity.DeploymentID = provisioning.DeploymentID
		identity.WorkloadSHA = provisioning.WorkloadSHA
		if provisioning.DeploymentID > 0 {
			env["SOAK_DEPLOYMENT_ID"] = fmt.Sprint(provisioning.DeploymentID)
		}
		if provisioning.WorkloadSHA != "" {
			env["WORKLOAD_SHA"] = provisioning.WorkloadSHA
		}
	} else if deployment != nil && workerMatchesDeployment(worker, *deployment) && deployment.ImageRef == imageRef {
		identity.DeploymentID = deployment.ID
		identity.WorkloadSHA = deployment.WorkloadSHA
		env["SOAK_DEPLOYMENT_ID"] = fmt.Sprint(deployment.ID)
	}
	saveIdentity := m.db.ExpectWorkerRun
	if provisioning != nil {
		saveIdentity = func(identity reporting.WorkerIdentity) error {
			return m.db.ExpectProvisioningRun(*provisioning, identity)
		}
	}
	if err := saveIdentity(identity); err != nil {
		return nil, fmt.Errorf("register worker run: %w", err)
	}

	env["SOAK_IMAGE_REF"] = imageRef
	env["SOAK_VOLUME_ID"] = volumeID
	if workloadCfg.VolumeSizeGB > 0 {
		env["SOAK_VOLUME_SIZE_GB"] = fmt.Sprintf("%d", workloadCfg.VolumeSizeGB)
	}

	request := flyapi.CreateMachineRequest{
		Name:   worker.Name,
		Region: worker.Region,
		Config: flyapi.MachineConfig{
			Image: imageRef,
			Env:   env,
			Guest: flyapi.Guest{
				CPUKind:  "shared",
				CPUs:     workloadCfg.CPUs,
				MemoryMB: workloadCfg.MemoryMB,
			},
			Mounts: []flyapi.Mount{{
				Volume: volumeID,
				Path:   "/data",
			}},
			Metrics: &flyapi.MetricsConfig{
				Port: 9091,
				Path: "/metrics",
			},
			StopConfig: flyapi.WorkerStopConfig(),
		},
	}

	var lastErr error
	for attempt := 1; attempt <= 5; attempt++ {
		machine, err := m.flyClientForWorker(worker).CreateMachine(ctx, request)
		if err == nil {
			identity.MachineID = machine.ID
			if err := saveIdentity(identity); err != nil {
				return nil, fmt.Errorf("bind worker machine: %w", err)
			}
			return machine, nil
		}
		if provisioning != nil || !retriableMachineCreateError(err) || attempt == 5 {
			return nil, err
		}

		lastErr = err
		delay := time.Duration(attempt*2) * time.Second
		slog.Warn("Retrying worker machine creation", "worker_id", worker.ID, "attempt", attempt, "delay", delay, "error", err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}

	return nil, lastErr
}

func retriableMachineCreateError(err error) bool {
	message := strings.ToLower(err.Error())
	var apiErr *flyapi.APIError
	if errors.As(err, &apiErr) {
		message = strings.ToLower(apiErr.Body)
	}
	return strings.Contains(message, "failed to get manifest") ||
		strings.Contains(message, "manifest unknown") ||
		strings.Contains(message, "http 404")
}

func (m *Manager) RunDormancyLoop(ctx context.Context, policy DormancyPolicy) {
	if policy.CheckInterval <= 0 {
		policy.CheckInterval = 10 * time.Minute
	}
	if policy.Threshold <= 0 {
		policy.Threshold = 24 * time.Hour
	}
	if policy.MinFailures <= 0 {
		policy.MinFailures = 3
	}

	m.evaluateDormancy(ctx, policy)

	ticker := time.NewTicker(policy.CheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.evaluateDormancy(ctx, policy)
		}
	}
}

func (m *Manager) evaluateDormancy(ctx context.Context, policy DormancyPolicy) {
	workers, err := m.db.ListDormancyWorkers()
	if err != nil {
		slog.Error("Failed to list workers for dormancy", "error", err)
		return
	}

	now := time.Now().UTC()
	for _, worker := range workers {
		if worker.Status != model.WorkerRunning && worker.Status != model.WorkerDegraded {
			continue
		}

		verifications, err := dormancyHistory(m.db, worker)
		if err != nil {
			slog.Error("Failed to list worker verifications for dormancy", "worker_id", worker.ID, "error", err)
			continue
		}

		candidate, ok := detectDormancyCandidate(verifications, now, policy.Threshold, policy.MinFailures)
		if !ok {
			continue
		}

		reason := fmt.Sprintf("worker paused after %d consecutive %s failures since %s", candidate.Count, candidate.Signature, candidate.Since.Format(time.RFC3339))
		archive, created, err := m.archiveFailureWorker(worker, candidate, reason, now)
		if err != nil {
			slog.Warn("Failed to archive dormant worker failure evidence", "worker_id", worker.ID, "error", err)
		} else if created {
			_ = m.db.RecordEvent(worker.ID, "run_failure_archived", "Archived failure evidence before pausing worker compute", fmt.Sprintf("archive_id=%d", archive.ID))
		}
		if err := m.DormantWorker(ctx, worker.ID, reason, candidate.Signature, "sustained_failure"); err != nil {
			slog.Error("Failed to pause dormant worker", "worker_id", worker.ID, "error", err)
		}
	}
}

func dormancyHistory(db *model.DB, worker model.Worker) ([]model.Verification, error) {
	verifications, err := db.ListVerificationsExcludingMeteringRuns(worker.ID, 256)
	if err != nil {
		return nil, err
	}
	return dormancyVerifications(worker, verifications), nil
}

func dormancyVerifications(worker model.Worker, verifications []model.Verification) []model.Verification {
	kept, _ := excludeMeteringRunVerifications(verificationsSince(verifications, dormancyEvaluationStart(worker)))
	return kept
}

func dormancyEvaluationStart(worker model.Worker) time.Time {
	start := worker.CreatedAt
	if worker.LastProbeAt != nil && worker.LastProbeAt.After(start) {
		start = *worker.LastProbeAt
	}
	return start
}

func verificationsSince(verifications []model.Verification, cutoff time.Time) []model.Verification {
	if cutoff.IsZero() {
		return verifications
	}

	filtered := verifications[:0]
	for _, verification := range verifications {
		observedAt := verification.StartedAt
		if verification.CompletedAt != nil && !verification.CompletedAt.IsZero() {
			observedAt = *verification.CompletedAt
		}
		if !observedAt.Before(cutoff) {
			filtered = append(filtered, verification)
		}
	}
	return filtered
}

func detectDormancyCandidate(verifications []model.Verification, now time.Time, threshold time.Duration, minFailures int) (dormancyCandidate, bool) {
	if len(verifications) == 0 {
		return dormancyCandidate{}, false
	}
	if minFailures <= 0 {
		minFailures = 1
	}

	// Evaluate streaks independently per check_type so an auxiliary passing
	// check (e.g. "coverage") cannot break a failing primary restore streak.
	byType := make(map[string][]model.Verification)
	order := make([]string, 0, 2)
	for _, v := range verifications {
		if _, seen := byType[v.CheckType]; !seen {
			order = append(order, v.CheckType)
		}
		byType[v.CheckType] = append(byType[v.CheckType], v)
	}

	var best dormancyCandidate
	found := false
	for _, checkType := range order {
		cand, ok := detectDormancyCandidateForType(byType[checkType], now, threshold, minFailures)
		if !ok {
			continue
		}
		if !found || cand.Since.Before(best.Since) {
			best = cand
			found = true
		}
	}
	return best, found
}

func detectDormancyCandidateForType(verifications []model.Verification, now time.Time, threshold time.Duration, minFailures int) (dormancyCandidate, bool) {
	if len(verifications) == 0 {
		return dormancyCandidate{}, false
	}
	latest := verifications[0]
	if !activeFailure(&latest) {
		return dormancyCandidate{}, false
	}

	signature := inferFailureSignature(&latest)
	if signature == "" {
		signature = "unknown_failure"
	}

	count := 0
	var oldest time.Time
	for _, verification := range verifications {
		if !activeFailure(&verification) {
			break
		}
		if inferFailureSignature(&verification) != signature {
			break
		}

		count++
		oldest = verification.StartedAt
		if verification.CompletedAt != nil && !verification.CompletedAt.IsZero() {
			oldest = *verification.CompletedAt
		}
	}

	if count < minFailures || oldest.IsZero() {
		return dormancyCandidate{}, false
	}
	if now.Sub(oldest) < threshold {
		return dormancyCandidate{}, false
	}

	return dormancyCandidate{
		Signature: signature,
		Since:     oldest,
		Count:     count,
	}, true
}

func (m *Manager) DormantWorker(ctx context.Context, workerID, reason, signature, resumeTrigger string) error {
	unlock, err := m.lockWorker(ctx, workerID)
	if err != nil {
		return err
	}
	defer unlock()

	return m.dormantWorkerLocked(ctx, workerID, reason, signature, resumeTrigger)
}

func (m *Manager) dormantWorkerLocked(ctx context.Context, workerID, reason, signature, resumeTrigger string) error {
	worker, err := m.db.GetWorker(workerID)
	if err != nil {
		return fmt.Errorf("get worker: %w", err)
	}
	if worker.Status == model.WorkerStopped || worker.Status == model.WorkerFailed {
		slog.Info("Skipping dormancy for inactive worker", "worker_id", workerID, "status", worker.Status, "signature", signature)
		return nil
	}

	if worker.FlyMachineID != "" {
		if err := m.flyClientForWorker(*worker).StopMachine(ctx, worker.FlyMachineID); err != nil {
			slog.Warn("Failed to stop dormant worker machine", "worker_id", workerID, "machine_id", worker.FlyMachineID, "error", err)
		}
	}

	if err := m.db.MarkWorkerDormant(workerID, reason, signature, resumeTrigger); err != nil {
		return fmt.Errorf("mark worker dormant: %w", err)
	}
	m.observeWorkerByID(workerID)
	if err := m.db.RecordEvent(workerID, "worker_dormant", reason, signature); err != nil {
		return fmt.Errorf("record dormant event: %w", err)
	}
	return nil
}

func (m *Manager) PauseSourceWorkers(ctx context.Context, source, reason, signature, resumeTrigger string) ([]string, error) {
	source = firstNonEmpty(strings.TrimSpace(source), "main")
	reason = firstNonEmpty(strings.TrimSpace(reason), fmt.Sprintf("%s paused until the next deployment", sourceHumanLabel(source)))
	signature = firstNonEmpty(strings.TrimSpace(signature), "source_paused")
	resumeTrigger = firstNonEmpty(strings.TrimSpace(resumeTrigger), "next_deploy")

	workers, err := m.db.ListWorkersForSource(source)
	if err != nil {
		return nil, fmt.Errorf("list %s workers: %w", source, err)
	}

	paused := make([]string, 0, len(workers))
	var pauseErrors []error
	for _, worker := range workers {
		if !workerActiveForSourcePause(worker, model.Deployment{}) {
			continue
		}
		if err := m.DormantWorker(ctx, worker.ID, reason, signature, resumeTrigger); err != nil {
			pauseErrors = append(pauseErrors, fmt.Errorf("%s: %w", worker.ID, err))
			continue
		}
		paused = append(paused, worker.ID)
	}
	return paused, errors.Join(pauseErrors...)
}

func (m *Manager) ResumeDormantWorkers(ctx context.Context, source, imageRef, gitSHA, litestreamSHA, resumeTrigger string) error {
	source = firstNonEmpty(strings.TrimSpace(source), "main")
	if isGateSource(source) {
		unlock, err := m.lockSource(ctx, source)
		if err != nil {
			return err
		}
		defer unlock()
	}
	workers, err := m.db.ListDormantWorkers(source)
	if err != nil {
		return fmt.Errorf("list dormant workers: %w", err)
	}

	return m.resumeDormantWorkers(ctx, source, workers, imageRef, gitSHA, litestreamSHA, resumeTrigger)
}

func (m *Manager) resumeDormantWorkers(ctx context.Context, source string, workers []model.Worker, imageRef, gitSHA, litestreamSHA, resumeTrigger string) error {
	deployment, err := resolveReadyDeploymentTarget(m.db, source, imageRef, gitSHA, litestreamSHA)
	if err != nil {
		return fmt.Errorf("validate dormant resume target: %w", err)
	}
	imageRef = deployment.ImageRef
	gitSHA = deployment.GitSHA
	litestreamSHA = deployment.LitestreamSHA

	var resumeErrors []error
	for _, worker := range workers {
		workerSource := firstNonEmpty(strings.TrimSpace(worker.Source), "main")
		if workerSource != source {
			resumeErrors = append(resumeErrors, fmt.Errorf("%s: worker source %s does not match resume source %s", worker.ID, workerSource, source))
			continue
		}
		if err := m.resumeDormantWorker(ctx, worker, imageRef, gitSHA, litestreamSHA, resumeTrigger); err != nil {
			slog.Error("Failed to resume dormant worker", "worker_id", worker.ID, "error", err)
			_ = m.db.RecordEvent(worker.ID, "worker_probe_start_failed", err.Error(), imageRef)
			resumeErrors = append(resumeErrors, fmt.Errorf("%s: %w", worker.ID, err))
		}
	}
	return errors.Join(resumeErrors...)
}

func (m *Manager) resumeDormantWorker(ctx context.Context, worker model.Worker, imageRef, gitSHA, litestreamSHA, resumeTrigger string) error {
	unlock, err := m.lockWorker(ctx, worker.ID)
	if err != nil {
		return err
	}
	defer unlock()
	current, err := m.db.GetWorker(worker.ID)
	if err != nil {
		return err
	}
	if current.Status != model.WorkerDormant {
		return nil
	}
	return m.resumeDormantWorkerLocked(ctx, *current, imageRef, gitSHA, litestreamSHA, resumeTrigger)
}

func (m *Manager) resumeDormantWorkerLocked(ctx context.Context, worker model.Worker, imageRef, gitSHA, litestreamSHA, resumeTrigger string) error {
	if worker.EvidenceHeld() {
		return fmt.Errorf("%w: %s", errWorkerEvidenceHeld, worker.Name)
	}
	if err := m.checkRCGateProvisioning(worker.Source, worker.ProfileName, strings.TrimSpace(imageRef), litestreamSHA, time.Now().UTC()); err != nil {
		return err
	}
	imageRef = strings.TrimSpace(imageRef)
	if imageRef == "" {
		return fmt.Errorf("worker %s resume image is required", worker.ID)
	}
	resumeSHA := strings.TrimSpace(gitSHA)
	if resumeSHA == "" {
		return fmt.Errorf("worker %s resume git sha is required", worker.ID)
	}
	resumeLitestreamSHA := strings.TrimSpace(litestreamSHA)
	if resumeLitestreamSHA == "" {
		return fmt.Errorf("worker %s resume litestream sha is required", worker.ID)
	}

	request, err := replacementRequest(worker, imageRef, resumeSHA, resumeLitestreamSHA)
	if err != nil {
		return fmt.Errorf("build dormant worker replacement: %w", err)
	}
	if desired, ok := defaultFleetDesiredWorker(worker.Source, worker.ID, worker.Name); ok && !workerPhysicalSpecMatchesDesired(worker, desired) {
		return m.recreateDormantWorkerForProbeLocked(
			ctx,
			worker,
			request,
			resumeTrigger,
			errors.New("desired worker region or volume size changed"),
		)
	}

	volumeID, err := m.resolveWorkerVolumeID(ctx, worker)
	if err != nil {
		return err
	}

	workloadCfg := request.Workload

	if worker.FlyMachineID != "" {
		if err := m.flyClientForWorker(worker).DestroyMachine(ctx, worker.FlyMachineID, true); err != nil {
			slog.Warn("Failed to destroy dormant worker machine before resume", "worker_id", worker.ID, "machine_id", worker.FlyMachineID, "error", err)
		}
	}

	resumeWorker := worker
	resumeWorker.GitSHA = resumeSHA
	resumeWorker.LitestreamSHA = resumeLitestreamSHA
	resumeWorker.ProfileName = request.ProfileName
	resumeWorker.Region = request.Region
	machine, err := m.createWorkerMachine(ctx, resumeWorker, imageRef, volumeID, workloadCfg)
	if err != nil {
		resumeErr := fmt.Errorf("create probe machine: %w", err)
		if recreateErr := m.recreateDormantWorkerForProbeLocked(ctx, worker, request, resumeTrigger, resumeErr); recreateErr != nil {
			return fmt.Errorf("%w; recreate dormant worker: %v", resumeErr, recreateErr)
		}
		return nil
	}

	if err := m.db.UpdateWorkerMachine(worker.ID, machine.ID, volumeID); err != nil {
		return fmt.Errorf("update worker machine: %w", err)
	}
	profileConfig, err := marshalWorkloadConfig(normalizeWorkloadConfig(workloadCfg))
	if err != nil {
		return err
	}
	if err := m.db.UpdateWorkerMachineVersionAndConfig(
		worker.ID,
		machine.ID,
		resumeSHA,
		resumeLitestreamSHA,
		request.ProfileName,
		profileConfig,
	); err != nil {
		return fmt.Errorf("update worker machine version and config: %w", err)
	}
	if err := m.db.MarkWorkerProbing(worker.ID, resumeTrigger); err != nil {
		return fmt.Errorf("mark worker probing: %w", err)
	}
	if err := m.resolveDormantFleetCondition(worker.Source); err != nil {
		return err
	}
	m.observeWorkerByID(worker.ID)

	message := fmt.Sprintf("Worker resumed for probe on soak %s / litestream %s (%s)", shortVersionValue(resumeSHA), shortVersionValue(resumeLitestreamSHA), resumeTrigger)
	if err := m.db.RecordEvent(worker.ID, "worker_probe_started", message, imageRef); err != nil {
		return fmt.Errorf("record probe event: %w", err)
	}
	return nil
}

func (m *Manager) recreateDormantWorkerForProbeLocked(ctx context.Context, worker model.Worker, request WorkerRequest, resumeTrigger string, resumeErr error) error {
	fly := m.flyClientForWorker(worker)
	if worker.FlyMachineID != "" {
		if err := fly.DestroyMachine(ctx, worker.FlyMachineID, true); err != nil && !flyapi.IsNotFound(err) {
			return fmt.Errorf("destroy stale dormant machine %s: %w", worker.FlyMachineID, err)
		}
	}
	if worker.FlyVolumeID != "" {
		if err := fly.DestroyVolume(ctx, worker.FlyVolumeID); err != nil && !flyapi.IsNotFound(err) {
			return fmt.Errorf("destroy stale dormant volume %s: %w", worker.FlyVolumeID, err)
		}
	}
	m.clearOldWorkerReplicaPrefix(ctx, worker)

	message := fmt.Sprintf("Recreating dormant worker with a fresh volume: %v", resumeErr)
	if err := m.db.RecordEvent(worker.ID, "worker_probe_recreate", message, request.ImageRef); err != nil {
		return fmt.Errorf("record recreate event: %w", err)
	}

	if _, err := m.createWorker(ctx, request); err != nil {
		return err
	}

	if err := m.db.MarkWorkerProbing(worker.ID, resumeTrigger); err != nil {
		return fmt.Errorf("mark recreated worker probing: %w", err)
	}
	if err := m.resolveDormantFleetCondition(worker.Source); err != nil {
		return err
	}
	m.observeWorkerByID(worker.ID)

	message = fmt.Sprintf("Worker recreated for probe on soak %s / litestream %s (%s)", shortVersionValue(request.GitSHA), shortVersionValue(request.LitestreamSHA), resumeTrigger)
	if err := m.db.RecordEvent(worker.ID, "worker_probe_started", message, request.ImageRef); err != nil {
		return fmt.Errorf("record probe event: %w", err)
	}
	return nil
}

func (m *Manager) resolveDormantFleetCondition(source string) error {
	source = firstNonEmpty(strings.TrimSpace(source), "main")
	if _, err := m.db.ResolveActiveAlertCondition(fleetFullyDormantAlertType, source, time.Now().UTC()); err != nil {
		return fmt.Errorf("resolve dormant fleet condition: %w", err)
	}
	return nil
}

func (m *Manager) resolveWorkerVolumeID(ctx context.Context, worker model.Worker) (string, error) {
	if worker.FlyVolumeID != "" {
		return worker.FlyVolumeID, nil
	}
	if worker.FlyMachineID == "" {
		return "", fmt.Errorf("worker %s has no machine or volume to resume", worker.ID)
	}

	machine, err := m.flyClientForWorker(worker).GetMachine(ctx, worker.FlyMachineID)
	if err != nil {
		return "", fmt.Errorf("worker %s has no volume to resume: %w", worker.ID, err)
	}
	for _, mount := range machine.Config.Mounts {
		if mount.Volume == "" {
			continue
		}
		if err := m.db.UpdateWorkerMachine(worker.ID, worker.FlyMachineID, mount.Volume); err != nil {
			return "", fmt.Errorf("backfill worker volume: %w", err)
		}
		return mount.Volume, nil
	}

	return "", fmt.Errorf("worker %s has no mounted volume in machine config", worker.ID)
}
