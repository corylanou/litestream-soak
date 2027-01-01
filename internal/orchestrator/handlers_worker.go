package orchestrator

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/corylanou/litestream-soak/internal/model"
	"github.com/corylanou/litestream-soak/internal/reporting"
)

const litestreamMetricsEventWindow = 24 * time.Hour

// upsertReportedWorker records a heartbeat or event. A report sent from a
// startup phase (the worker is still seeding its database) keeps the worker
// in starting rather than flipping it to running, so gate readiness and the
// verification clock begin only once the worker has finished starting.
func (a *API) upsertReportedWorker(identity reporting.WorkerIdentity, runtime reporting.RuntimePayload) error {
	if runtime.PreStart() {
		return a.db.UpsertStartingWorker(identity)
	}
	return a.db.UpsertReportedWorker(identity)
}

// upsertEventWorker is upsertReportedWorker for events. A worker_failed event,
// whatever the worker's stored status and whether or not the payload carries
// a startup phase, never promotes the status and never refreshes the heartbeat
// timestamp: a pre-start failure must not pair a gate side whose Litestream
// never ran, and a worker failing on every restart must still go stale, be
// degraded, and be replaced like any other silent worker. Only heartbeats and
// startup reports refresh the clock or recover the status.
func (a *API) upsertEventWorker(payload reporting.WorkerEventPayload) error {
	switch {
	case strings.TrimSpace(payload.EventType) == "worker_failed":
		return a.db.UpsertFailedWorker(payload.WorkerIdentity)
	case payload.PreStart():
		return a.db.UpsertStartingWorker(payload.WorkerIdentity)
	default:
		return a.db.UpsertReportedWorker(payload.WorkerIdentity)
	}
}

func (a *API) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	workerID := r.PathValue("id")
	var payload reporting.HeartbeatPayload
	rawPayload, err := decodeEvidenceReport(r.Body, &payload)
	if err != nil {
		respondError(w, r, http.StatusBadRequest, nil, "invalid payload")
		return
	}
	unlockReports := a.db.LockWorkerReports(workerID)
	defer unlockReports()
	payload.WorkerID = workerID
	if payload.Name == "" {
		payload.Name = workerID
	}
	payload.RuntimePayload = payload.Normalize(payload.SentAt)

	attributed, quarantined, err := a.db.ReportAttribution(payload.WorkerIdentity)
	if err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to check report identity")
		return
	}
	if err := a.db.RecordRuntimeEvidence(payload.WorkerIdentity, rawPayload, attributed, "heartbeat"); err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to preserve runtime evidence")
		return
	}
	if attributed {
		a.db.RecordPerfHeartbeat(payload.WorkerIdentity, payload.RuntimePayload)
	}
	if quarantined {
		details, err := json.Marshal(payload)
		if err == nil {
			err = a.db.RecordEvent(workerID, "quarantined_report", "Report does not match the expected worker run", string(details))
		}
		if err != nil {
			respondError(w, r, http.StatusInternalServerError, err, "failed to preserve report")
			return
		}
		w.WriteHeader(http.StatusAccepted)
		return
	}
	if err := a.upsertReportedWorker(payload.WorkerIdentity, payload.RuntimePayload); err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to record worker")
		return
	}
	if err := a.db.UpdateWorkerRuntimeSnapshot(workerID, payload.RuntimePayload); err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to record runtime snapshot")
		return
	}
	if worker, err := a.db.GetWorker(workerID); err == nil {
		a.recordCostMeter(*worker, payload.SentAt, payload.RuntimePayload)
		a.metrics.observeWorker(*worker)
		if events, err := a.db.ListWorkerEvents(workerID, 20); err == nil {
			a.metrics.observePlatformEvent(*worker, latestPlatformEvent(coalesceEventFeed(events)))
		}
	}

	w.WriteHeader(http.StatusAccepted)
}

func (a *API) handleVerification(w http.ResponseWriter, r *http.Request) {
	workerID := r.PathValue("id")
	var payload reporting.VerificationPayload
	rawPayload, err := decodeEvidenceReport(r.Body, &payload)
	if err != nil {
		respondError(w, r, http.StatusBadRequest, nil, "invalid payload")
		return
	}
	if a.manager != nil {
		unlockWorker, err := a.manager.lockWorker(r.Context(), workerID)
		if err != nil {
			respondError(w, r, http.StatusInternalServerError, err, "failed to lock worker")
			return
		}
		defer unlockWorker()
	}
	unlockReports := a.db.LockWorkerReports(workerID)
	defer unlockReports()
	payload.WorkerID = workerID
	if payload.Name == "" {
		payload.Name = workerID
	}
	observedAt := payload.CompletedAt
	if observedAt.IsZero() {
		observedAt = time.Now().UTC()
	}
	reportedRuntime := payload.RuntimePayload
	payload.RuntimePayload = payload.Normalize(observedAt)
	normalizeInconclusiveRestoreFailure(&payload)
	var vf verificationFailure
	aborted := verificationStatusAborted(payload.Status)
	pending := (model.Verification{Status: payload.Status}).Pending()
	failed := !payload.Passed && !aborted && !pending
	environmental := false
	if failed {
		computed := reporting.ClassifyVerificationFailureWithRuntime(payload.CheckType, payload.ErrorMessage, payload.ProfileName, &reportedRuntime, observedAt)
		reportedDiskClassification := payload.FailureClassification != nil &&
			(payload.FailureClassification.Stage == "disk_capacity" ||
				payload.FailureClassification.Signature == "disk_capacity_full" ||
				payload.FailureClassification.Signature == "soak_fixture_disk_exhausted")
		if computed.Stage == "disk_capacity" || reportedDiskClassification {
			if computed.Stage != "disk_capacity" {
				computed = reporting.FailureClassification{
					Stage:     "disk_capacity",
					Signature: "disk_capacity_full",
				}
			}
			payload.FailureClassification = &computed
		} else if payload.FailureClassification == nil {
			payload.FailureClassification = &computed
		}
		if payload.FailureClassification.RestoreMode == "" {
			payload.FailureClassification.RestoreMode = payload.RestoreMode
		}
		vf = verificationFailure{
			Stage:          payload.FailureClassification.Stage,
			Signature:      payload.FailureClassification.Signature,
			Classification: payload.FailureClassification,
		}
		environmental = a.environmentalWithoutEscalation(workerID, vf)
	}
	if payload.FailureDebug != nil && payload.FailureDebug.FailureClassification == nil && payload.FailureClassification != nil {
		classification := *payload.FailureClassification
		payload.FailureDebug.FailureClassification = &classification
	}

	attributed, quarantined, err := a.db.ReportAttribution(payload.WorkerIdentity)
	if err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to check report identity")
		return
	}
	if err := a.db.RecordRuntimeEvidence(payload.WorkerIdentity, rawPayload, attributed, "verification"); err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to preserve runtime evidence")
		return
	}
	if !quarantined {
		if err := a.db.UpsertReportedWorker(payload.WorkerIdentity); err != nil {
			respondError(w, r, http.StatusInternalServerError, err, "failed to record worker")
			return
		}
		if err := a.db.UpdateWorkerRuntimeSnapshot(workerID, payload.RuntimePayload); err != nil {
			respondError(w, r, http.StatusInternalServerError, err, "failed to record runtime snapshot")
			return
		}
	}
	workerBeforeUpdate, _ := a.db.GetWorker(workerID)

	completedAt := payload.CompletedAt
	verification := &model.Verification{
		WorkerID:              workerID,
		Run:                   payload.WorkerIdentity,
		Attributed:            attributed,
		StartedAt:             payload.StartedAt,
		Status:                payload.Status,
		CheckType:             payload.CheckType,
		Passed:                payload.Passed,
		DurationMS:            payload.DurationMS,
		ErrorMessage:          payload.ErrorMessage,
		FailureClassification: payload.FailureClassification,
		RestoreMode:           payload.RestoreMode,
		RestoreModeFallback:   payload.RestoreModeFallback,
	}
	if !completedAt.IsZero() {
		verification.CompletedAt = &completedAt
	}

	if err := a.db.RecordVerification(verification); err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to record verification")
		return
	}
	if attributed {
		a.db.RecordPerfVerification(payload)
	}
	if !quarantined && !aborted && !pending && !environmental {
		shouldUpdateState := true
		if payload.Passed {
			if otherFailing, err := a.db.HasActiveFailingCheckType(workerID, verification.CheckType); err != nil {
				respondError(w, r, http.StatusInternalServerError, err, "failed to inspect active verification check types")
				return
			} else if otherFailing {
				shouldUpdateState = false
			}
		}
		if shouldUpdateState {
			if err := a.db.UpdateWorkerVerificationState(workerID, payload.Passed, payload.Summary); err != nil {
				respondError(w, r, http.StatusInternalServerError, err, "failed to update worker state")
				return
			}
		}
	}

	details, err := json.Marshal(payload)
	if err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to encode event details")
		return
	}

	eventType := "verification_passed"
	message := payload.Summary
	switch {
	case pending:
		eventType = "verification_pending"
		if message == "" {
			message = "verification coverage pending"
		}
	case aborted:
		eventType = "verification_aborted"
		if message == "" {
			message = "verification aborted"
		}
	case failed && environmental:
		eventType = "verification_failed_environmental"
		if message == "" {
			message = "verification failed (environmental provider blip)"
		}
	case failed:
		eventType = "verification_failed"
		if message == "" {
			message = "verification failed"
		}
	case message == "":
		message = "verification passed"
	}

	if err := a.db.RecordEvent(workerID, eventType, message, string(details)); err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to record event")
		return
	}
	if quarantined {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	if failed && !environmental && workerBeforeUpdate != nil && workerBeforeUpdate.Status != model.WorkerDegraded && workerBeforeUpdate.Status != model.WorkerDormant {
		_ = a.db.RecordEvent(workerID, "first_failure", "Worker transitioned from healthy to failing", string(details))
	}

	if workerBeforeUpdate != nil && workerBeforeUpdate.Status == model.WorkerProbing {
		if payload.Passed && !aborted && !pending {
			_ = a.db.RecordEvent(workerID, "worker_probe_passed", "Worker probe verification passed", "")
		} else if failed && environmental {
			_ = a.db.RecordEvent(workerID, "worker_probe_environmental", "Worker probe hit a transient provider error; probe remains open", string(details))
		} else if failed && a.manager != nil {
			signature := vf.Signature
			reason := fmt.Sprintf("worker probe failed with %s; returning to dormant state", signature)
			if err := a.manager.dormantWorkerLocked(r.Context(), workerID, reason, signature, "probe_failed"); err != nil {
				respondError(w, r, http.StatusInternalServerError, err, "failed to update worker state")
				return
			}
			_ = a.db.RecordEvent(workerID, "worker_probe_failed", reason, string(details))
		}
	}

	if worker, err := a.db.GetWorker(workerID); err == nil {
		a.metrics.observeWorker(*worker)
		a.metrics.observeVerification(*worker, *verification)
		if events, err := a.db.ListWorkerEvents(workerID, 20); err == nil {
			a.metrics.observePlatformEvent(*worker, latestPlatformEvent(coalesceEventFeed(events)))
		}
		a.observeLatestDeploymentState(worker.Source)
		if a.alerts != nil && !environmental {
			a.alerts.NotifyVerificationFailure(*worker, *verification)
		}
	}

	w.WriteHeader(http.StatusAccepted)
}

func normalizeInconclusiveRestoreFailure(payload *reporting.VerificationPayload) {
	if payload.Passed || verificationStatusAborted(payload.Status) || (model.Verification{Status: payload.Status}).Pending() {
		return
	}
	var classification *reporting.FailureClassification
	switch {
	case reporting.RestoreOutputDiskFull(payload.ErrorMessage):
		classification = reporting.HarnessCapacityClassification(payload.RestoreMode)
	case reporting.RestoredComparisonLocked(payload.ErrorMessage):
		classification = reporting.RestoredComparisonLockedClassification(payload.RestoreMode)
	case reporting.PinnedRestoreTargetUnavailable(payload.RestoreMode, payload.ErrorMessage), reporting.RestoreRequestCanceled(payload.ErrorMessage):
	default:
		return
	}
	payload.Status = "aborted"
	payload.FailureClassification = classification
	payload.FailureDebug = nil
	if !strings.HasPrefix(payload.Summary, "verification inconclusive:") {
		payload.Summary = "verification inconclusive: " + firstNonEmpty(payload.Summary, payload.ErrorMessage)
	}
}

func verificationStatusAborted(status string) bool {
	return strings.EqualFold(strings.TrimSpace(status), "aborted")
}

func (a *API) handleWorkerEvent(w http.ResponseWriter, r *http.Request) {
	workerID := r.PathValue("id")
	var payload reporting.WorkerEventPayload
	rawPayload, err := decodeEvidenceReport(r.Body, &payload)
	if err != nil {
		respondError(w, r, http.StatusBadRequest, nil, "invalid payload")
		return
	}
	unlockReports := a.db.LockWorkerReports(workerID)
	defer unlockReports()
	payload.WorkerID = workerID
	if payload.Name == "" {
		payload.Name = workerID
	}
	if strings.TrimSpace(payload.EventType) == "" {
		respondError(w, r, http.StatusBadRequest, nil, "event_type is required")
		return
	}
	observedAt := payload.SentAt
	if observedAt.IsZero() {
		observedAt = time.Now().UTC()
	}
	payload.RuntimePayload = payload.Normalize(observedAt)

	attributed, quarantined, err := a.db.ReportAttribution(payload.WorkerIdentity)
	if err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to check report identity")
		return
	}
	if err := a.db.RecordRuntimeEvidence(payload.WorkerIdentity, rawPayload, attributed, "event"); err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to preserve runtime evidence")
		return
	}
	if quarantined {
		details, err := json.Marshal(payload)
		if err == nil {
			err = a.db.RecordEvent(workerID, "quarantined_report", "Report does not match the expected worker run", string(details))
		}
		if err != nil {
			respondError(w, r, http.StatusInternalServerError, err, "failed to preserve report")
			return
		}
		w.WriteHeader(http.StatusAccepted)
		return
	}
	var replay struct {
		EventID    string `json:"workload_event_id"`
		IncidentID string `json:"incident_event_id"`
	}
	_ = json.Unmarshal(rawPayload, &replay)
	if replay.EventID == "" && replay.IncidentID == "" {
		if err := a.upsertEventWorker(payload); err != nil {
			respondError(w, r, http.StatusInternalServerError, err, "failed to record worker")
			return
		}
		if err := a.db.UpdateWorkerRuntimeSnapshot(workerID, payload.RuntimePayload); err != nil {
			respondError(w, r, http.StatusInternalServerError, err, "failed to record runtime snapshot")
			return
		}

	}

	details, err := attributedReportJSON(rawPayload, workerID, attributed)
	if err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to encode event details")
		return
	}
	message := payload.Message
	if strings.TrimSpace(message) == "" {
		message = payload.EventType
	}
	var recordErr error
	switch strings.TrimSpace(payload.EventType) {
	case reporting.WorkerEventLitestreamMetricsScrapeFailed, reporting.WorkerEventLitestreamMetricsMissing:
		if payload.RunID != "" {
			recordErr = a.db.RecordEvent(workerID, payload.EventType, message, string(details))
		} else {
			_, recordErr = a.db.RecordWindowedEventAt(workerID, payload.EventType, message, string(details), observedAt, litestreamMetricsEventWindow)
		}
	default:
		recordErr = a.db.RecordEvent(workerID, payload.EventType, message, string(details))
	}
	if recordErr != nil {
		respondError(w, r, http.StatusInternalServerError, recordErr, "failed to record event")
		return
	}
	switch strings.TrimSpace(payload.EventType) {
	case reporting.WorkerEventDiskFullNoProgress, reporting.WorkerEventDiskFullRecoveryFailed:
		if err := a.db.UpdateWorkerVerificationState(workerID, false, message); err != nil {
			respondError(w, r, http.StatusInternalServerError, err, "failed to update worker state")
			return
		}
	}

	if worker, err := a.db.GetWorker(workerID); err == nil {
		a.metrics.observeWorker(*worker)
		if events, err := a.db.ListWorkerEvents(workerID, 20); err == nil {
			a.metrics.observePlatformEvent(*worker, latestPlatformEvent(coalesceEventFeed(events)))
		}
		a.observeLatestDeploymentState(worker.Source)
	}

	w.WriteHeader(http.StatusAccepted)
}
