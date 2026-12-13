package worker

import (
	"strings"
	"sync"

	"github.com/corylanou/litestream-soak/internal/reporting"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	metricStateMu sync.RWMutex
	metricLabels  = []string{"unknown", "unknown", "unknown", "unknown"}
	lastDBState   string

	workerInfo = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_worker_info",
		Help: "Static info about the soak worker.",
	}, []string{"worker_id", "git_sha", "profile", "source", "region"})

	workerVersionInfo = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_worker_version_info",
		Help: "Static version info about the soak worker and the Litestream build under test.",
	}, []string{"worker_id", "git_sha", "litestream_sha", "profile", "source", "region"})

	workerUptime = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_worker_uptime_seconds",
		Help: "Time since worker started.",
	}, []string{"worker_id", "profile", "source", "region"})

	replicaLTXObjects = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_replica_ltx_objects",
		Help: "Number of LTX objects on the replica per compaction level (level is the four-digit prefix, e.g. 0000 for L0, 0009 for snapshots).",
	}, []string{"worker_id", "profile", "source", "region", "level"})

	replicaLTXBytes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_replica_ltx_bytes",
		Help: "Total bytes of LTX objects on the replica per compaction level.",
	}, []string{"worker_id", "profile", "source", "region", "level"})

	replicaLTXListingOK = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_replica_ltx_listing_ok",
		Help: "Whether the most recent replica level listing succeeded (1) or failed and left soak_replica_ltx_* stale (0).",
	}, []string{"worker_id", "profile", "source", "region"})

	vfsS3GetsTotal = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_vfs_s3_gets_total",
		Help: "Cumulative LTX S3 GET requests issued by the VFS reader sessions.",
	}, []string{"worker_id", "profile", "source", "region", "kind"})

	vfsS3GetsPerLTXAvg = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_vfs_s3_gets_per_ltx_avg",
		Help: "Average VFS S3 GET requests per distinct LTX file fetched.",
	}, []string{"worker_id", "profile", "source", "region"})

	vfsQueryLatencyMS = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_vfs_query_latency_ms",
		Help: "VFS reader query latency in milliseconds by quantile.",
	}, []string{"worker_id", "profile", "source", "region", "quantile"})

	vfsCatchUpLagMS = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_vfs_catchup_lag_ms",
		Help: "Latest VFS hydration catch-up lag in milliseconds.",
	}, []string{"worker_id", "profile", "source", "region"})

	vfsReaderRSSBytes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_vfs_reader_rss_bytes",
		Help: "Resident set size in bytes of the VFS reader sqlite3 process.",
	}, []string{"worker_id", "profile", "source", "region", "session"})

	vfsReaderFDs = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_vfs_reader_fds",
		Help: "Open file descriptor count of the VFS reader sqlite3 process.",
	}, []string{"worker_id", "profile", "source", "region", "session"})

	verificationTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "soak_verification_total",
		Help: "Total number of verification cycles by result.",
	}, []string{"worker_id", "profile", "source", "region", "result"})

	verificationDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "soak_verification_duration_seconds",
		Help:    "Duration of verification cycles.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 12),
	}, []string{"worker_id", "profile", "source", "region"})

	verificationLastResult = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_verification_last_result",
		Help: "Result of the last verification cycle (1=pass, 0=fail).",
	}, []string{"worker_id", "profile", "source", "region"})

	loadRunning = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_load_running",
		Help: "Whether the load generator is currently running (1=yes, 0=paused).",
	}, []string{"worker_id", "profile", "source", "region"})

	loadRestarts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "soak_load_restarts_total",
		Help: "Total number of load generator restarts by kind.",
	}, []string{"worker_id", "profile", "source", "region", "kind"})

	dbSize = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_db_size_bytes",
		Help: "Current database file size in bytes.",
	}, []string{"worker_id", "profile", "source", "region"})

	walSize = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_wal_size_bytes",
		Help: "Current WAL file size in bytes.",
	}, []string{"worker_id", "profile", "source", "region"})

	dbCount = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_db_count",
		Help: "Number of databases tracked by this worker.",
	}, []string{"worker_id", "profile", "source", "region"})

	dbTotalSize = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_db_total_size_bytes",
		Help: "Total database file size in bytes across this worker.",
	}, []string{"worker_id", "profile", "source", "region"})

	walTotalSize = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_wal_total_size_bytes",
		Help: "Total WAL file size in bytes across this worker.",
	}, []string{"worker_id", "profile", "source", "region"})

	dataDiskTotalSize = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_data_disk_total_bytes",
		Help: "Total size of the worker data filesystem in bytes.",
	}, []string{"worker_id", "profile", "source", "region"})

	dataDiskUsedSize = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_data_disk_used_bytes",
		Help: "Used size of the worker data filesystem in bytes.",
	}, []string{"worker_id", "profile", "source", "region"})

	dataDiskFreeSize = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_data_disk_free_bytes",
		Help: "Free size of the worker data filesystem in bytes.",
	}, []string{"worker_id", "profile", "source", "region"})

	dataDiskUsedPercent = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_data_disk_used_percent",
		Help: "Used percentage of the worker data filesystem.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamDirSize = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_local_state_bytes",
		Help: "Recursive size of the local Litestream state directory in bytes.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamLTXSize = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_local_ltx_bytes",
		Help: "Recursive size of the local Litestream LTX directory in bytes.",
	}, []string{"worker_id", "profile", "source", "region"})

	replicaLevelObjects = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_replica_level_objects",
		Help: "Number of replica LTX objects by Litestream compaction level from the latest reported verification.",
	}, []string{"worker_id", "profile", "source", "region", "level"})

	replicaLevelBytes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_replica_level_bytes",
		Help: "Total replica LTX bytes by Litestream compaction level from the latest reported verification.",
	}, []string{"worker_id", "profile", "source", "region", "level"})

	replicaLevelMaxTXID = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_replica_level_max_txid",
		Help: "Maximum TXID present by Litestream compaction level from the latest reported verification.",
	}, []string{"worker_id", "profile", "source", "region", "level"})

	dbTXID = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_db_txid",
		Help: "Current transaction ID from litestream.",
	}, []string{"worker_id", "profile", "source", "region"})

	replicatedTXID = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_replicated_txid",
		Help: "Last replicated transaction ID.",
	}, []string{"worker_id", "profile", "source", "region"})

	replicationLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_replication_lag_txids",
		Help: "Replication lag in transaction IDs (db_txid - replicated_txid).",
	}, []string{"worker_id", "profile", "source", "region"})

	lastSyncAge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_last_sync_age_seconds",
		Help: "Seconds since last successful replica sync.",
	}, []string{"worker_id", "profile", "source", "region"})

	lastSyncAgeP50 = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_last_sync_age_p50_seconds",
		Help: "p50 seconds since last successful replica sync across this worker.",
	}, []string{"worker_id", "profile", "source", "region"})

	lastSyncAgeP95 = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_last_sync_age_p95_seconds",
		Help: "p95 seconds since last successful replica sync across this worker.",
	}, []string{"worker_id", "profile", "source", "region"})

	lastSyncAgeMax = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_last_sync_age_max_seconds",
		Help: "Maximum seconds since last successful replica sync across this worker.",
	}, []string{"worker_id", "profile", "source", "region"})

	replicationLagP95 = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_replication_lag_p95_txids",
		Help: "p95 replication lag in transaction IDs across this worker.",
	}, []string{"worker_id", "profile", "source", "region"})

	replicationLagMax = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_replication_lag_max_txids",
		Help: "Maximum replication lag in transaction IDs across this worker.",
	}, []string{"worker_id", "profile", "source", "region"})

	replicationLagOverThreshold = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_replication_lag_over_threshold",
		Help: "Databases with replication lag above the configured threshold.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamRSSBytes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_rss_bytes",
		Help: "Litestream process resident memory in bytes.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamCPUSeconds = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_cpu_seconds_total",
		Help: "Litestream process CPU seconds.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamGoroutines = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_goroutines",
		Help: "Litestream goroutine count from the IPC pprof endpoint.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamFDs = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_fds",
		Help: "Open file descriptor count for the Litestream process.",
	}, []string{"worker_id", "profile", "source", "region"})

	workerRSSBytes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_worker_rss_bytes",
		Help: "Soak worker process resident memory in bytes.",
	}, []string{"worker_id", "profile", "source", "region"})

	workerFDs = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_worker_fds",
		Help: "Open file descriptor count for the soak worker process.",
	}, []string{"worker_id", "profile", "source", "region"})

	s3ListRequestsTotal = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_s3_list_requests_total",
		Help: "Litestream-originated S3 LIST requests observed through the S3 fault proxy; monotonic per worker process.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamHeapInuseBytes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_heap_inuse_bytes",
		Help: "Litestream Go heap in-use bytes from its Prometheus metrics endpoint.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamStackInuseBytes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_stack_inuse_bytes",
		Help: "Litestream Go stack in-use bytes from its Prometheus metrics endpoint.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamAllocBytesTotal = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_alloc_bytes_total",
		Help: "Cumulative Litestream Go heap bytes allocated from its Prometheus metrics endpoint.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamAllocRateBytesPerSecond = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_alloc_rate_bytes_per_second",
		Help: "Litestream Go heap allocation rate derived from consecutive alloc_bytes_total samples.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamUptime = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_uptime_seconds",
		Help: "Litestream process uptime.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamSnapshotHealthy = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_snapshot_healthy",
		Help: "Whether the worker could refresh Litestream runtime stats on the last poll (1=yes, 0=no).",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamMetricsScrapeHealthy = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_metrics_scrape_healthy",
		Help: "Whether the last Litestream Prometheus metrics scrape succeeded (1=yes, 0=no).",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamDiskFullMetricPresent = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_disk_full_metric_present",
		Help: "Whether the last successful Litestream metrics scrape contained litestream_disk_full.",
	}, []string{"worker_id", "profile", "source", "region"})

	litestreamMemStatsMetricsPresent = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_litestream_memstats_metrics_present",
		Help: "Whether the last successful Litestream metrics scrape contained all required Go memory series.",
	}, []string{"worker_id", "profile", "source", "region"})

	dbStatus = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "soak_db_status",
		Help: "Database status (1=active, 0=inactive).",
	}, []string{"worker_id", "profile", "source", "region", "status"})
)

func SetWorkerInfo(cfg Config) {
	region := metricRegion(cfg.Region)
	labels := []string{cfg.WorkerID, cfg.ProfileName, cfg.Source, region}

	metricStateMu.Lock()
	metricLabels = labels
	lastDBState = ""
	metricStateMu.Unlock()

	workerInfo.WithLabelValues(cfg.WorkerID, cfg.GitSHA, cfg.ProfileName, cfg.Source, region).Set(1)
	workerVersionInfo.WithLabelValues(cfg.WorkerID, cfg.GitSHA, cfg.LitestreamSHA, cfg.ProfileName, cfg.Source, region).Set(1)
}

func SetUptime(seconds float64) {
	workerUptime.WithLabelValues(currentMetricLabels()...).Set(seconds)
}

func RecordVerificationOutcome(status string, durationSec float64) {
	labels := currentMetricLabels()
	verificationTotal.WithLabelValues(append(labels, status)...).Inc()
	switch status {
	case "passed":
		verificationLastResult.WithLabelValues(labels...).Set(1)
	case "failed":
		verificationLastResult.WithLabelValues(labels...).Set(0)
	}
	verificationDuration.WithLabelValues(labels...).Observe(durationSec)
}

func SetLoadRunning(running bool) {
	value := 0.0
	if running {
		value = 1
	}
	loadRunning.WithLabelValues(currentMetricLabels()...).Set(value)
}

func IncLoadRestart(kind string) {
	loadRestarts.WithLabelValues(append(currentMetricLabels(), kind)...).Inc()
}

func SetDBSize(bytes int64) {
	dbSize.WithLabelValues(currentMetricLabels()...).Set(float64(bytes))
}

func SetWALSize(bytes int64) {
	walSize.WithLabelValues(currentMetricLabels()...).Set(float64(bytes))
}

func SetDBAggregateStats(count int, dbBytes, walBytes int64) {
	labels := currentMetricLabels()
	dbCount.WithLabelValues(labels...).Set(float64(count))
	dbTotalSize.WithLabelValues(labels...).Set(float64(dbBytes))
	walTotalSize.WithLabelValues(labels...).Set(float64(walBytes))
}

func SetDataDiskStats(total, used, free uint64, usedPercent float64) {
	labels := currentMetricLabels()
	dataDiskTotalSize.WithLabelValues(labels...).Set(float64(total))
	dataDiskUsedSize.WithLabelValues(labels...).Set(float64(used))
	dataDiskFreeSize.WithLabelValues(labels...).Set(float64(free))
	dataDiskUsedPercent.WithLabelValues(labels...).Set(usedPercent)
}

func SetLitestreamLocalStateSize(dirBytes, ltxBytes int64) {
	labels := currentMetricLabels()
	litestreamDirSize.WithLabelValues(labels...).Set(float64(dirBytes))
	litestreamLTXSize.WithLabelValues(labels...).Set(float64(ltxBytes))
}

func SetReplicaLevelSummaries(summaries []reporting.ReplicaLevelSummary) {
	labels := currentMetricLabels()
	for _, summary := range summaries {
		levelLabels := append(labels, summary.LevelName)
		replicaLevelObjects.WithLabelValues(levelLabels...).Set(float64(summary.ObjectCount))
		replicaLevelBytes.WithLabelValues(levelLabels...).Set(float64(summary.TotalBytes))
		replicaLevelMaxTXID.WithLabelValues(levelLabels...).Set(float64(summary.MaxTXIDDecimal))
	}
}

func SetDBTXID(txid float64) {
	dbTXID.WithLabelValues(currentMetricLabels()...).Set(txid)
}

func SetReplicatedTXID(txid float64) {
	replicatedTXID.WithLabelValues(currentMetricLabels()...).Set(txid)
}

func SetReplicationLag(lag float64) {
	replicationLag.WithLabelValues(currentMetricLabels()...).Set(lag)
}

func SetLastSyncAge(seconds float64) {
	lastSyncAge.WithLabelValues(currentMetricLabels()...).Set(seconds)
}

func SetLastSyncAgeAggregates(p50, p95, max float64) {
	labels := currentMetricLabels()
	lastSyncAgeP50.WithLabelValues(labels...).Set(p50)
	lastSyncAgeP95.WithLabelValues(labels...).Set(p95)
	lastSyncAgeMax.WithLabelValues(labels...).Set(max)
}

func SetReplicationLagAggregates(p95, max uint64, overThreshold int) {
	labels := currentMetricLabels()
	replicationLagP95.WithLabelValues(labels...).Set(float64(p95))
	replicationLagMax.WithLabelValues(labels...).Set(float64(max))
	replicationLagOverThreshold.WithLabelValues(labels...).Set(float64(overThreshold))
}

func SetProcessStats(snapshot processStatsSnapshot) {
	labels := currentMetricLabels()
	litestreamRSSBytes.WithLabelValues(labels...).Set(float64(snapshot.LitestreamRSSBytes))
	litestreamCPUSeconds.WithLabelValues(labels...).Set(snapshot.LitestreamCPUSecondsTotal)
	litestreamGoroutines.WithLabelValues(labels...).Set(float64(snapshot.LitestreamGoroutines))
	litestreamFDs.WithLabelValues(labels...).Set(float64(snapshot.LitestreamFDs))
	workerRSSBytes.WithLabelValues(labels...).Set(float64(snapshot.WorkerRSSBytes))
	workerFDs.WithLabelValues(labels...).Set(float64(snapshot.WorkerFDs))
}

func SetS3ListRequests(total uint64) {
	s3ListRequestsTotal.WithLabelValues(currentMetricLabels()...).Set(float64(total))
}

func SetLitestreamMemStats(heapInuse, stackInuse, allocTotal, allocRate float64) {
	labels := currentMetricLabels()
	litestreamHeapInuseBytes.WithLabelValues(labels...).Set(heapInuse)
	litestreamStackInuseBytes.WithLabelValues(labels...).Set(stackInuse)
	litestreamAllocBytesTotal.WithLabelValues(labels...).Set(allocTotal)
	litestreamAllocRateBytesPerSecond.WithLabelValues(labels...).Set(allocRate)
}

func SetLitestreamUptime(seconds float64) {
	litestreamUptime.WithLabelValues(currentMetricLabels()...).Set(seconds)
}

func SetLitestreamSnapshotHealthy(healthy bool) {
	value := 0.0
	if healthy {
		value = 1
	}
	litestreamSnapshotHealthy.WithLabelValues(currentMetricLabels()...).Set(value)
}

func SetLitestreamMetricsState(status string, diskFullPresent, memStatsPresent bool) {
	labels := currentMetricLabels()
	scrapeHealthy := strings.TrimSpace(status) == reporting.LitestreamMetricsScrapeStatusHealthy
	litestreamMetricsScrapeHealthy.WithLabelValues(labels...).Set(boolFloat(scrapeHealthy))
	litestreamDiskFullMetricPresent.WithLabelValues(labels...).Set(boolFloat(scrapeHealthy && diskFullPresent))
	litestreamMemStatsMetricsPresent.WithLabelValues(labels...).Set(boolFloat(scrapeHealthy && memStatsPresent))
}

func boolFloat(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

func SetDBStatus(status string) {
	metricStateMu.Lock()
	labels := append([]string(nil), metricLabels...)
	previous := lastDBState
	lastDBState = status
	metricStateMu.Unlock()

	if previous != "" && previous != status {
		dbStatus.WithLabelValues(append(labels, previous)...).Set(0)
	}
	dbStatus.WithLabelValues(append(labels, status)...).Set(1)
}

func currentMetricLabels() []string {
	metricStateMu.RLock()
	defer metricStateMu.RUnlock()
	return append([]string(nil), metricLabels...)
}

func metricRegion(region string) string {
	region = strings.TrimSpace(region)
	if region == "" {
		return "unknown"
	}
	return region
}

// SetReplicaLevelStats publishes the per-level LTX object counts and sizes
// observed on the replica.
func SetReplicaLevelStats(levels []replicaLevel) {
	labels := currentMetricLabels()
	for _, level := range levels {
		replicaLTXObjects.WithLabelValues(append(labels, level.Level)...).Set(float64(level.Objects))
		replicaLTXBytes.WithLabelValues(append(labels, level.Level)...).Set(float64(level.Bytes))
	}
}

// SetReplicaLevelListingOK records whether the latest replica level listing
// succeeded; when it did not, the soak_replica_ltx_* series keep their last
// good values and this gauge flags them as stale.
func SetReplicaLevelListingOK(ok bool) {
	replicaLTXListingOK.WithLabelValues(currentMetricLabels()...).Set(boolFloat(ok))
}

// RecordVFSTelemetry publishes VFS hydration S3 GET counts, query latency
// quantiles, catch-up lag, and reader process RSS/FD gauges.
func RecordVFSTelemetry(session string, s3Stats s3ProxyLTXGetStats, p50MS, p95MS, p99MS, catchUpLagMS float64, rssBytes int64, openFDs int) {
	labels := currentMetricLabels()
	if s3Stats.TotalGETs > 0 {
		vfsS3GetsTotal.WithLabelValues(append(append([]string(nil), labels...), "total")...).Set(float64(s3Stats.TotalGETs))
		vfsS3GetsTotal.WithLabelValues(append(append([]string(nil), labels...), "whole")...).Set(float64(s3Stats.WholeFileGETs))
		vfsS3GetsTotal.WithLabelValues(append(append([]string(nil), labels...), "ranged")...).Set(float64(s3Stats.RangedGETs))
		vfsS3GetsPerLTXAvg.WithLabelValues(labels...).Set(s3Stats.AvgGETsPerLTX())
	}
	if p50MS > 0 || p95MS > 0 || p99MS > 0 {
		vfsQueryLatencyMS.WithLabelValues(append(append([]string(nil), labels...), "p50")...).Set(p50MS)
		vfsQueryLatencyMS.WithLabelValues(append(append([]string(nil), labels...), "p95")...).Set(p95MS)
		vfsQueryLatencyMS.WithLabelValues(append(append([]string(nil), labels...), "p99")...).Set(p99MS)
	}
	if catchUpLagMS >= 0 {
		vfsCatchUpLagMS.WithLabelValues(labels...).Set(catchUpLagMS)
	}
	if rssBytes > 0 {
		vfsReaderRSSBytes.WithLabelValues(append(append([]string(nil), labels...), session)...).Set(float64(rssBytes))
	}
	if openFDs > 0 {
		vfsReaderFDs.WithLabelValues(append(append([]string(nil), labels...), session)...).Set(float64(openFDs))
	}
}
