package orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/corylanou/litestream-soak/internal/model"
	"github.com/corylanou/litestream-soak/internal/reporting"
	"github.com/corylanou/litestream-soak/internal/s3util"
)

const (
	eventFlyMachineMissing         = "fly_machine_missing"
	flyMachineMissingEventCooldown = 24 * time.Hour
)

// OrphanReplicaAudit is the read-only result of comparing top-level soak/ S3
// prefixes against known active, held, and pending-cleanup workers.
type OrphanReplicaAudit struct {
	Bucket         string    `json:"bucket"`
	Prefix         string    `json:"prefix"`
	CheckedAt      time.Time `json:"checked_at"`
	TotalPrefixes  int       `json:"total_prefixes"`
	KnownPrefixes  int       `json:"known_prefixes"`
	OrphanPrefixes []string  `json:"orphan_prefixes"`
}

// RunMissingFlyMachineMonitor periodically checks degraded non-held workers
// for missing Fly machines on its own cadence, decoupled from volume GC.
func (m *Manager) RunMissingFlyMachineMonitor(ctx context.Context, interval time.Duration) {
	if interval <= 0 || m.fly == nil || m.db == nil {
		return
	}
	m.CheckMissingFlyMachines(ctx)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.CheckMissingFlyMachines(ctx)
		}
	}
}

// CheckMissingFlyMachines inspects degraded non-held workers in this manager's
// Fly app whose Fly machine is absent from Fly's machine list (with no active
// provisioning attempt), updates soak_control_missing_fly_machine_workers, and
// records a deduplicated fly_machine_missing event (at most once per 24h) per
// worker. Workers in starting/probing states are intentionally excluded.
func (m *Manager) CheckMissingFlyMachines(ctx context.Context) int {
	if m.fly == nil || m.db == nil {
		return 0
	}
	machines, err := m.fly.ListMachines(ctx)
	if err != nil {
		slog.Warn("Failed to list Fly machines for missing-machine check", "app", m.appName, "error", err)
		return 0
	}
	liveMachines := make(map[string]struct{}, len(machines))
	for _, machine := range machines {
		if id := strings.TrimSpace(machine.ID); id != "" {
			liveMachines[id] = struct{}{}
		}
	}

	workers, err := m.db.ListWorkers(string(model.WorkerDegraded))
	if err != nil {
		slog.Warn("Failed to list degraded workers for missing-machine check", "error", err)
		return 0
	}

	now := time.Now().UTC()
	missingCount := 0
	for _, worker := range workers {
		if app := strings.TrimSpace(worker.AppName); app != "" && app != m.appName {
			continue
		}
		machineID := strings.TrimSpace(worker.FlyMachineID)
		if machineID == "" || worker.EvidenceHeld() {
			continue
		}
		if _, ok := liveMachines[machineID]; ok {
			continue
		}
		if attempt, err := m.db.ActiveProvisioning(worker.ID); err != nil || attempt != nil {
			continue
		}
		missingCount++
		if !m.hasRecentWorkerEvent(worker.ID, eventFlyMachineMissing, now.Add(-flyMachineMissingEventCooldown)) {
			msg := fmt.Sprintf("Degraded worker %s references Fly machine %s which is missing from Fly app %s", worker.Name, machineID, m.appName)
			if err := m.db.RecordEvent(worker.ID, eventFlyMachineMissing, msg, fmt.Sprintf("source=%s machine_id=%s", worker.Source, machineID)); err != nil {
				slog.Warn("Failed to record fly_machine_missing event", "worker_id", worker.ID, "error", err)
			}
		}
	}

	if m.metrics != nil {
		m.metrics.observeMissingFlyMachines(missingCount)
	}
	return missingCount
}

func (m *Manager) hasRecentWorkerEvent(workerID, eventType string, since time.Time) bool {
	events, err := m.db.ListWorkerEvents(workerID, 200)
	if err != nil {
		return false
	}
	for _, ev := range events {
		if ev.EventType == eventType && !ev.CreatedAt.Before(since) {
			return true
		}
	}
	return false
}

// AuditOrphanReplicaPrefixes performs a read-only delimiter LIST on soak/ in
// the configured S3 replica bucket and identifies top-level worker prefixes
// that do not correspond to any active, non-destroyed, evidence-held, or
// pending-cleanup worker.
func (m *Manager) AuditOrphanReplicaPrefixes(ctx context.Context) (OrphanReplicaAudit, error) {
	if strings.TrimSpace(m.replica.Bucket) == "" || strings.TrimSpace(m.replica.Endpoint) == "" {
		return OrphanReplicaAudit{}, fmt.Errorf("replica S3 bucket and endpoint are not configured")
	}
	if m.db == nil {
		return OrphanReplicaAudit{}, fmt.Errorf("control database is not configured")
	}

	auditCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	prefixes, err := s3util.ListCommonPrefixes(auditCtx, s3util.Config{
		Bucket:    m.replica.Bucket,
		Endpoint:  m.replica.Endpoint,
		AccessKey: m.replica.AccessKey,
		SecretKey: m.replica.SecretKey,
		Region:    m.replica.Region,
	}, "soak/", "/")
	if err != nil {
		return OrphanReplicaAudit{}, fmt.Errorf("list replica prefixes: %w", err)
	}

	knownWorkers := make(map[string]map[string]struct{})
	workers, err := m.db.ListWorkers("")
	if err != nil {
		return OrphanReplicaAudit{}, fmt.Errorf("list workers for orphan audit: %w", err)
	}
	for _, w := range workers {
		name := strings.TrimSpace(w.Name)
		if name == "" {
			continue
		}
		if w.Status != model.WorkerStopped || !w.ResourcesDestroyed() || w.EvidenceHeld() {
			key := "soak/" + name + "/"
			if knownWorkers[key] == nil {
				knownWorkers[key] = make(map[string]struct{})
			}
			if vol := strings.TrimSpace(w.FlyVolumeID); vol != "" {
				knownWorkers[key][key+vol+"/"] = struct{}{}
				knownWorkers[key][key+vol+reporting.PreservedChainPrefixSuffix+"/"] = struct{}{}
			} else {
				preservedKey := "soak/" + name + reporting.PreservedChainPrefixSuffix + "/"
				if knownWorkers[preservedKey] == nil {
					knownWorkers[preservedKey] = make(map[string]struct{})
				}
			}
		}
	}
	pending, err := m.db.ListAllPendingReplicaCleanups()
	if err != nil {
		return OrphanReplicaAudit{}, fmt.Errorf("list pending replica cleanups for orphan audit: %w", err)
	}
	for _, p := range pending {
		if name := strings.TrimSpace(p.WorkerName); name != "" {
			key := "soak/" + name + "/"
			if knownWorkers[key] == nil {
				knownWorkers[key] = make(map[string]struct{})
			}
			if vol := strings.TrimSpace(p.VolumeID); vol != "" {
				knownWorkers[key][key+vol+"/"] = struct{}{}
				knownWorkers[key][key+vol+reporting.PreservedChainPrefixSuffix+"/"] = struct{}{}
			} else {
				preservedKey := "soak/" + name + reporting.PreservedChainPrefixSuffix + "/"
				if knownWorkers[preservedKey] == nil {
					knownWorkers[preservedKey] = make(map[string]struct{})
				}
			}
		}
	}

	s3Cfg := s3util.Config{
		Bucket:    m.replica.Bucket,
		Endpoint:  m.replica.Endpoint,
		AccessKey: m.replica.AccessKey,
		SecretKey: m.replica.SecretKey,
		Region:    m.replica.Region,
	}
	orphans := make([]string, 0)
	totalCount := 0
	knownCount := 0
	for _, prefix := range prefixes {
		allowedVols, ok := knownWorkers[prefix]
		if !ok {
			totalCount++
			orphans = append(orphans, prefix)
			continue
		}
		if len(allowedVols) == 0 {
			totalCount++
			knownCount++
			continue
		}
		volPrefixes, err := s3util.ListCommonPrefixes(auditCtx, s3Cfg, prefix, "/")
		if err != nil {
			return OrphanReplicaAudit{}, fmt.Errorf("list volume sub-prefixes for %s: %w", prefix, err)
		}
		if len(volPrefixes) == 0 {
			totalCount++
			knownCount++
			continue
		}
		for _, vp := range volPrefixes {
			totalCount++
			if _, ok := allowedVols[vp]; ok {
				knownCount++
			} else {
				orphans = append(orphans, vp)
			}
		}
	}
	sort.Strings(orphans)

	if m.metrics != nil {
		m.metrics.observeS3OrphanPrefixes(len(orphans))
	}
	return OrphanReplicaAudit{
		Bucket:         m.replica.Bucket,
		Prefix:         "soak/",
		CheckedAt:      time.Now().UTC(),
		TotalPrefixes:  totalCount,
		KnownPrefixes:  knownCount,
		OrphanPrefixes: orphans,
	}, nil
}

func (a *API) handleAuditReplicaOrphans(w http.ResponseWriter, r *http.Request) {
	if a.manager == nil {
		respondError(w, r, http.StatusServiceUnavailable, nil, "orchestrator manager unavailable")
		return
	}
	audit, err := a.manager.AuditOrphanReplicaPrefixes(r.Context())
	if err != nil {
		respondError(w, r, http.StatusBadGateway, err, "failed to audit orphan replica prefixes")
		return
	}
	writeAPIJSON(w, audit)
}
