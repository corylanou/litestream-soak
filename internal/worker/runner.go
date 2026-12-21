package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/corylanou/litestream-soak/internal/reporting"
)

type Runner struct {
	profileEvidence profileEvidenceState
	cfg             Config
	identity        reporting.WorkerIdentity
	profiles        *pprofCapturer

	litestreamManager
	statsPoller
	loadReplayManager
	churnLoad     *churnLoad
	churnEvidence churnEvidence

	failureDebug            failureDebugState
	noProgress              diskPressureNoProgressState
	litestreamMetricsStatus string
	verifier                *Verifier
	reporter                *Reporter
	s3FaultProxy            *s3FaultProxy
	harnessWriters          *harnessWriterTracker
	objectStore             *objectStoreMeter
	lastReplicaLevels       *reporting.ReplicaLevelReport
	checkGate               *checkGate
	// plannedLitestreamDowntime is set while a check has stopped Litestream
	// on purpose, so a failed metrics scrape in that window is not reported.
	plannedLitestreamDowntime atomic.Bool
}

func NewRunner(cfg Config) *Runner {
	runner := &Runner{
		cfg:            cfg,
		identity:       workerIdentity(cfg),
		harnessWriters: harnessWriters,
		objectStore:    newObjectStoreMeter(),
		checkGate:      newCheckGate(),
	}
	runner.profiles = newPprofCapturer(&runner.cfg)
	runner.profiles.objectStore = runner.objectStore
	runner.litestreamManager = newLitestreamManager(&runner.cfg)
	runner.statsPoller = newStatsPoller(&runner.cfg)
	runner.maintenanceEvidence = runner.litestreamLog.MaintenanceEvidence
	runner.statsPoller.litestreamPID = runner.litestreamManager.litestreamPID
	runner.s3ListRequests = func() int64 {
		if runner.s3FaultProxy == nil {
			return 0
		}
		return runner.s3FaultProxy.ListRequests()
	}
	runner.loadReplayManager = newLoadReplayManager(&runner.cfg)
	return runner
}

func (r *Runner) Run(ctx context.Context) (runErr error) {
	runCtx, cancelRun := context.WithCancelCause(ctx)
	defer cancelRun(nil)

	SetWorkerInfo(r.cfg)
	startTime := time.Now()
	r.identity = workerIdentity(r.cfg)
	r.profiles.workload = r.cfg.WorkloadConfig()
	r.reporter = NewReporter(r.cfg)
	r.observeLogIncidents(cancelRun)
	r.observeProfiling(cancelRun)
	stopEvidenceUploader := r.startEvidenceUploader(runCtx)
	defer func() {
		stopEvidenceUploader()
		if err := r.finalizeProfileSummaries(); err != nil {
			slog.Error("Final profiling evidence not persisted", "error", err)
			runErr = errors.Join(runErr, fmt.Errorf("finalize profiling evidence: %w", err))
		}
		if err := r.flushRunEvidence(context.WithoutCancel(runCtx)); err != nil {
			slog.Warn("Final evidence delivery pending", "error", err)
		}
	}()

	r.setStartupPhase(reporting.StartupPhaseProxy)
	if err := r.startS3FaultProxy(runCtx); err != nil {
		err = fmt.Errorf("start s3 fault proxy: %w", err)
		r.sendPreStartFailureEvent(err)
		return err
	}
	defer r.stopS3FaultProxy()
	defer r.sendFinalHeartbeat(runCtx)

	go func() {
		defer func() {
			if r.localStateScan != nil {
				r.localStateScan.close()
			}
		}()
		ticker := time.NewTicker(r.cfg.monitorInterval())
		defer ticker.Stop()
		lastHeartbeat := time.Time{}
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				uptime := time.Since(startTime).Seconds()
				SetUptime(uptime)
				r.setUptime(uptime)
				r.pollDBStats()
				snapshot := r.currentSnapshot()
				metricsCondition := r.observeLitestreamMetricsCondition(snapshot.RuntimePayload)
				if metricsCondition.ShouldReport {
					if metricsCondition.EventType != "litestream_metrics_recovered" {
						r.triggerProfile(metricsCondition.EventType)
					}
					r.sendLitestreamMetricsEvent(runCtx, metricsCondition)
				}
				pressure := r.observeDiskPressureNoProgress(time.Now().UTC(), snapshot)
				if pressure.ShouldReport {
					r.triggerProfile("disk-pressure")
					r.sendDiskFullEvent(runCtx, pressure)
				}
				if lastHeartbeat.IsZero() || time.Since(lastHeartbeat) >= 15*time.Second {
					r.sendHeartbeat(runCtx)
					lastHeartbeat = time.Now()
				}
			}
		}
	}()

	r.setStartupPhase(reporting.StartupPhasePopulate)
	if err := r.populate(runCtx); err != nil {
		err = fmt.Errorf("populate: %w", err)
		r.sendPreStartFailureEvent(err)
		return err
	}
	r.setStartupPhase(reporting.StartupPhaseLitestream)
	if err := r.prepareDiskFullRecoveryReserve(); err != nil {
		err = fmt.Errorf("prepare disk-full recovery reserve: %w", err)
		r.sendPreStartFailureEvent(err)
		return err
	}

	if err := r.writeLitestreamConfig(); err != nil {
		err = fmt.Errorf("write litestream config: %w", err)
		r.sendPreStartFailureEvent(err)
		return err
	}

	litestreamCtx, cancelLitestream := context.WithCancel(context.WithoutCancel(runCtx))
	if err := r.startLitestream(litestreamCtx); err != nil {
		cancelLitestream()
		err = fmt.Errorf("start litestream: %w", err)
		r.sendPreStartFailureEvent(err)
		return err
	}
	defer func() {
		r.stopLitestreamThenCancel(cancelLitestream, litestreamStopGraceFor(context.Cause(runCtx)))
	}()
	r.monitorLitestream(runCtx, cancelRun)
	stopProfiles := r.startProfileCapture(runCtx)
	defer stopProfiles()

	if err := r.waitForFirstSync(runCtx); err != nil {
		err = fmt.Errorf("wait for first sync: %w", err)
		r.sendPreStartFailureEvent(err)
		return err
	}
	r.setStartupPhase("")
	go newReplicaLevelPoller(&r.cfg).Run(runCtx)
	if r.cfg.CompactionProgressCheck && r.cfg.ReplicaLevelReporting {
		r.lastReplicaLevels = collectReplicaLevelReport(r.cfg, 0)
	}

	if r.cfg.churnEnabled() {
		load, err := startChurn(runCtx, r.cfg, func(op string, n int64, duration time.Duration, attemptErr error) {
			if err := r.recordChurnAttempt(runCtx, op, n, duration, attemptErr); err != nil {
				cancelRun(fmt.Errorf("persist churn evidence: %w", err))
			}
		})
		if err != nil {
			return err
		}
		r.churnLoad = load
		defer load.Stop()
	} else if r.cfg.ManyDBEnabled() {
		r.manyDBStateEvent = r.sendManyDBStateEvent
		if err := r.startManyDBLoad(runCtx); err != nil {
			return fmt.Errorf("start many database load: %w", err)
		}
		defer r.stopLoad()
	} else if r.cfg.LoadMode == "synthetic" || r.cfg.LoadMode == "both" {
		if err := r.startLoad(runCtx); err != nil {
			return fmt.Errorf("start load: %w", err)
		}
		defer r.stopLoad()
	}

	if r.cfg.LoadMode == "replay" || r.cfg.LoadMode == "both" {
		if err := r.startReplay(runCtx); err != nil {
			return fmt.Errorf("start replay: %w", err)
		}
	}

	var fts *ftsLoad
	if r.cfg.LoadMode == "fts" {
		var err error
		fts, err = r.startFTS(runCtx, func(err error) { cancelRun(err) })
		if err != nil {
			return err
		}
		defer fts.Stop()
	}

	var pinned *pinnedReader
	if r.cfg.PinnedReaderHold > 0 && !r.cfg.ManyDBEnabled() {
		pinned = newPinnedReader(r.cfg.DBPath, r.cfg.PinnedReaderHold, r.cfg.PinnedReaderPause)
		pinned.Start(runCtx)
		defer pinned.Stop()
	}

	var cacheProbe *cacheProbeWriter
	var mutator *vfsMutator
	var vfs *vfsReaderCheck
	if r.vfsReaderCheckEnabled() {
		cacheProbe = newCacheProbeWriter(r.cfg.DBPath, cacheProbeInterval)
		cacheProbe.Start(runCtx)
		defer cacheProbe.Stop()
		mutator = newVFSMutator(r.cfg.DBPath, vfsMutatorInterval)
		mutator.Start(runCtx)
		defer mutator.Stop()
		vfs = newVFSReaderCheck(r.cfg)
		vfs.StartObserveProxy(runCtx)
		vfs.useProbeWriter(cacheProbe)
		vfs.StartSnapshotLoop(runCtx, func(result VerificationResult) { r.reportVFSResult(runCtx, result) })
		defer vfs.Stop()
	}

	var pausers []loadPauser
	if r.churnLoad != nil {
		pausers = append(pausers, r.churnLoad.engine)
	}
	if fts != nil {
		pausers = append(pausers, fts)
	}
	if r.loadSup != nil {
		pausers = append(pausers, r.loadSup)
	}
	if r.replayEngine != nil {
		pausers = append(pausers, r.replayEngine)
	}
	if r.manyDBLoad != nil {
		pausers = append(pausers, r.manyDBLoad)
	}
	if pinned != nil {
		pausers = append(pausers, pinned)
	}
	if cacheProbe != nil {
		pausers = append(pausers, cacheProbe)
	}
	if mutator != nil {
		pausers = append(pausers, mutator)
	}
	if r.walResetCheckEnabled() {
		walReset := newWALResetCheck(r.cfg)
		walReset.stop = func(ctx context.Context) (string, error) { return r.stopLitestreamForCheck(ctx, syscall.SIGTERM) }
		walReset.start = func(ctx context.Context) error {
			return r.ensureLitestreamForCheck(ctx, func() error {
				if err := r.startLitestream(litestreamCtx); err != nil {
					return err
				}
				r.monitorLitestream(runCtx, cancelRun)
				return nil
			})
		}
		walReset.validate = walResetValidator(r.cfg, r.objectStore, pausers)
		walReset.pauseLoad = walResetLoadPauser(r.cfg, pausers)
		walReset.uploaded = r.walResetUploadedCounter
		walReset.acquireGate = r.checkGate.acquire
		walReset.downtime = r.plannedLitestreamDowntime.Store
		walReset.Start(runCtx, func(result VerificationResult) { r.reportWALResetResult(runCtx, result) })
		defer walReset.Stop()
	}
	r.verifier = NewVerifier(r.cfg, pausers...)
	r.verifier.objectStore = r.objectStore
	if vfs != nil {
		r.verifier.vfsRead = vfs.ReadCheck
	}
	r.verifier.SetStartHook(r.sendVerificationStarted)
	r.verifier.onProfileIncident = r.triggerProfile
	r.verifier.onManyDBTruncated = r.sendManyDBTruncatedEvent
	defer r.verifier.stopFollow()

	if err := r.runVerifyLoop(runCtx); err != nil {
		if !phaseEnded(err) {
			r.sendWorkerFailureEvent(err)
		}
		return err
	}
	return nil
}

// phaseEnded reports whether a run stopped because its scheduled phase ended
// (a stress scenario slot or the upgrade warm-up), which is a planned restart
// rather than a worker failure.
func phaseEnded(err error) bool {
	return errors.Is(err, errStressScenarioPhaseEnded) || errors.Is(err, errUpgradeWarmupEnded)
}

func (r *Runner) populate(ctx context.Context) error {
	if r.cfg.churnEnabled() {
		return populateChurn(ctx, r.cfg)
	}
	if r.cfg.LoadMode == "fts" {
		db, err := openFTS(ctx, r.cfg.DBPath)
		if err != nil {
			ftsCapability.WithLabelValues(r.cfg.WorkerID).Set(0)
			ftsFailures.WithLabelValues(r.cfg.WorkerID).Inc()
			return err
		}
		return db.Close()
	}
	if r.cfg.ManyDBEnabled() {
		return populateManyDBs(ctx, r.cfg)
	}
	if err := populateSingleDBWithRetry(ctx, r.cfg, populateAttempts); err != nil {
		return err
	}
	if r.vfsReaderCheckEnabled() {
		if err := ensureCacheProbe(ctx, r.cfg.DBPath); err != nil {
			return err
		}
	}
	if r.walResetCheckEnabled() {
		return ensureWALResetTable(ctx, r.cfg.DBPath)
	}
	return nil
}

func (r *Runner) runVerifyLoop(ctx context.Context) error {
	slog.Info("Starting verification loop", "interval", r.cfg.VerifyInterval)

	timer := time.NewTimer(r.cfg.VerifyInterval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("Verification loop stopped")
			if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
				return cause
			}
			return nil
		case <-timer.C:
			cycleStarted := time.Now()
			releaseGate, gateErr := r.checkGate.acquire(ctx)
			if gateErr != nil {
				continue
			}
			r.resetS3FaultProxyCycle()
			result, err := r.verifier.RunCycle(ctx)
			result = r.applyS3FaultProxyVerificationGuards(result)
			levels := r.replicaLevelReport(result)
			result = r.applyCompactionProgressGuard(result, levels)
			if !result.Passed {
				r.triggerProfile("verification-failed")
			}
			r.sendVerification(context.WithoutCancel(ctx), result, levels)
			r.recordLocalResult(result)
			r.recordUpgradePreTXID(result)
			for _, extra := range r.verifier.takeExtraResults() {
				if extra.Status == "failed" {
					r.triggerProfile("verification-failed")
				}
				r.sendVerification(context.WithoutCancel(ctx), extra, levels)
				r.recordLocalResult(extra)
			}
			if r.ltxCoverageCheckEnabled() && ctx.Err() == nil {
				coverage := r.checkLTXCoverage()
				if coverage.Status == "failed" {
					r.triggerProfile("verification-failed")
				}
				r.sendVerification(context.WithoutCancel(ctx), coverage, nil)
				r.recordLocalResult(coverage)
			}
			releaseGate()
			if err != nil {
				slog.Error("Verification cycle error", "error", err)
			}
			timer.Reset(r.cfg.verificationCooldown(time.Since(cycleStarted)))
			switch result.Status {
			case "failed":
				slog.Error("VERIFICATION FAILED — replication integrity compromised")
			case "aborted":
				slog.Warn("Verification aborted", "cause", context.Cause(ctx))
			}
		}
	}
}

func (r *Runner) recordUpgradePreTXID(result VerificationResult) {
	if r.cfg.upgradePhase != UpgradePhasePre || !result.Passed || result.restoreTXID() == 0 {
		return
	}
	if err := recordUpgradePreEvidence(r.cfg.DataDir, result.restoreTXID(), result.RestoreMode); err != nil {
		slog.Warn("Failed to record pre-upgrade txid", "error", err)
	}
}

func (r *Runner) applyS3FaultProxyVerificationGuards(result VerificationResult) VerificationResult {
	if !result.Passed {
		return result
	}
	if r.cfg.S3FaultProxyEnabled && r.cfg.s3FaultProxyObserveMode() {
		return result
	}

	if r.cfg.ReplicaType == "s3" && r.cfg.S3FaultProxyRequireObservedSourceGet {
		if r.s3FaultProxy == nil || r.s3FaultProxy.ObservedSourceGETs() == 0 {
			level := strings.Trim(strings.TrimSpace(r.cfg.S3FaultProxySourceLevel), "/")
			if level == "" {
				level = defaultS3FaultProxySourceLevel
			}
			return failedS3FaultGuardResult(result, "s3 source GET fault guard failed", fmt.Sprintf("s3 source GET fault guard: no remote %s source GET observed by fault proxy; local compactor cache may have bypassed the source-read path", level))
		}
	}
	if r.cfg.ReplicaType == "s3" && r.cfg.S3FaultProxyRequireObservedSourceRangeGet {
		if r.s3FaultProxy == nil || r.s3FaultProxy.ObservedSourceRangeGETs() == 0 {
			level := strings.Trim(strings.TrimSpace(r.cfg.S3FaultProxySourceLevel), "/")
			if level == "" {
				level = defaultS3FaultProxySourceLevel
			}
			return failedS3FaultGuardResult(result, "s3 source range GET fault guard failed", fmt.Sprintf("s3 source range GET fault guard: no resumed remote %s source range GET observed by fault proxy", level))
		}
	}

	if r.cfg.ReplicaType == "s3" && r.cfg.S3FaultProxyEnabled && r.cfg.S3FaultProxyFailFirstAttempts > 0 {
		if r.s3FaultProxy != nil && r.s3FaultProxy.TotalFailures() > 0 {
			return result
		}
		mode := firstNonEmpty(r.cfg.S3FaultProxyMode, s3FaultProxyModeUploadPartReset)
		return failedS3FaultGuardResult(result, "s3 fault guard failed", fmt.Sprintf("s3 fault guard: no induced %s fault observed by fault proxy", mode))
	}

	return result
}

func (r *Runner) resetS3FaultProxyCycle() {
	if r.s3FaultProxy != nil {
		r.s3FaultProxy.ResetCycle()
	}
}

func failedS3FaultGuardResult(result VerificationResult, summary string, message string) VerificationResult {
	result.Status = "failed"
	result.Passed = false
	result.ErrorMessage = message
	result.Summary = summary
	return result
}
