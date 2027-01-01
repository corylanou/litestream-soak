package model

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

var migrationSQL = `
CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY,
    app_name TEXT NOT NULL DEFAULT '',
    region TEXT NOT NULL DEFAULT '',
    fly_machine_id TEXT UNIQUE,
    fly_volume_id TEXT,
    name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    source TEXT NOT NULL DEFAULT 'main',
    git_sha TEXT NOT NULL,
    litestream_sha TEXT NOT NULL DEFAULT '',
    pr_number INTEGER,
    profile_name TEXT NOT NULL,
    profile_config TEXT NOT NULL DEFAULT '{}',
    expires_at DATETIME,
    created_at DATETIME NOT NULL DEFAULT (datetime('now')),
    updated_at DATETIME NOT NULL DEFAULT (datetime('now')),
    last_heartbeat_at DATETIME,
    error_message TEXT,
    last_runtime_json TEXT NOT NULL DEFAULT '',
    last_runtime_at DATETIME,
    dormant_at DATETIME,
    dormant_reason TEXT NOT NULL DEFAULT '',
    dormant_signature TEXT NOT NULL DEFAULT '',
    resume_trigger TEXT NOT NULL DEFAULT '',
    last_probe_at DATETIME,
    evidence_hold_at DATETIME,
    evidence_hold_reason TEXT NOT NULL DEFAULT '',
    resources_destroyed_at DATETIME
);

CREATE TABLE IF NOT EXISTS expected_worker_runs (
    worker_id TEXT PRIMARY KEY,
    identity_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS verifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    worker_id TEXT NOT NULL REFERENCES workers(id),
    started_at DATETIME NOT NULL,
    completed_at DATETIME,
    status TEXT NOT NULL DEFAULT 'running',
    check_type TEXT NOT NULL,
    source_checksum TEXT,
    restored_checksum TEXT,
    passed BOOLEAN,
    duration_ms INTEGER,
    error_message TEXT,
    failure_classification_json TEXT NOT NULL DEFAULT '',
    restore_mode TEXT NOT NULL DEFAULT '',
    restore_mode_fallback TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS deployments (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    git_sha TEXT NOT NULL,
    litestream_sha TEXT NOT NULL DEFAULT '',
    image_ref TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'main',
    repository TEXT NOT NULL DEFAULT '',
    pr_number INTEGER,
    status TEXT NOT NULL DEFAULT 'building',
    started_at DATETIME NOT NULL DEFAULT (datetime('now')),
    completed_at DATETIME,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    worker_id TEXT REFERENCES workers(id),
    event_type TEXT NOT NULL,
    message TEXT NOT NULL,
    details TEXT,
    created_at DATETIME NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    worker_id TEXT REFERENCES workers(id),
    verification_id INTEGER REFERENCES verifications(id),
    source TEXT NOT NULL DEFAULT '',
    alert_type TEXT NOT NULL,
    fingerprint TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'pending',
    condition_status TEXT NOT NULL DEFAULT '',
    condition_started_at DATETIME,
    condition_resolved_at DATETIME,
    failure_stage TEXT,
    failure_signature TEXT,
    message TEXT,
    payload TEXT,
    error_message TEXT,
    created_at DATETIME NOT NULL DEFAULT (datetime('now')),
    sent_at DATETIME
);

CREATE TABLE IF NOT EXISTS run_archives (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    deployment_id INTEGER NOT NULL DEFAULT 0,
    source TEXT NOT NULL DEFAULT '',
    worker_id TEXT NOT NULL DEFAULT '',
    archive_type TEXT NOT NULL,
    git_sha TEXT NOT NULL DEFAULT '',
    litestream_sha TEXT NOT NULL DEFAULT '',
    image_ref TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL DEFAULT '',
    payload TEXT NOT NULL DEFAULT '{}',
    archived_at DATETIME NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS comparison_snapshots (
    cache_key TEXT PRIMARY KEY,
    computed_at DATETIME NOT NULL,
    body TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS volume_gc_attempts (
    volume_id TEXT PRIMARY KEY,
    app_name TEXT NOT NULL DEFAULT '',
    volume_name TEXT NOT NULL DEFAULT '',
    region TEXT NOT NULL DEFAULT '',
    size_gb INTEGER NOT NULL DEFAULT 0,
    volume_created_at DATETIME NOT NULL,
    first_attempt_at DATETIME NOT NULL,
    last_attempt_at DATETIME NOT NULL,
    next_retry_at DATETIME NOT NULL,
    request_count INTEGER NOT NULL DEFAULT 0,
    request_accepted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS perf_bench_results (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    deployment_id INTEGER NOT NULL,
    scenario TEXT NOT NULL,
    metric TEXT NOT NULL,
    value REAL NOT NULL,
    variant TEXT NOT NULL DEFAULT '',
    provenance TEXT NOT NULL DEFAULT '',
    recorded_at DATETIME NOT NULL DEFAULT (datetime('now')),
    UNIQUE(deployment_id, scenario, metric, variant)
);
CREATE INDEX IF NOT EXISTS idx_perf_bench_deployment ON perf_bench_results(deployment_id);

CREATE TABLE IF NOT EXISTS perf_buckets (
    deployment_id INTEGER NOT NULL,
    profile TEXT NOT NULL,
    bucket_unix INTEGER NOT NULL,
    cpu_sum REAL NOT NULL DEFAULT 0,
    cpu_count INTEGER NOT NULL DEFAULT 0,
    rss_max_mb REAL NOT NULL DEFAULT 0,
    heap_max_mb REAL NOT NULL DEFAULT 0,
    sync_p50_sum_ms REAL NOT NULL DEFAULT 0,
    sync_p50_count INTEGER NOT NULL DEFAULT 0,
    sync_p95_sum_ms REAL NOT NULL DEFAULT 0,
    sync_p95_count INTEGER NOT NULL DEFAULT 0,
    restore_sum_ms REAL NOT NULL DEFAULT 0,
    restore_max_ms REAL NOT NULL DEFAULT 0,
    restore_count INTEGER NOT NULL DEFAULT 0,
    restore_step_kind TEXT NOT NULL DEFAULT '',
    integrity_sum_ms REAL NOT NULL DEFAULT 0,
    integrity_count INTEGER NOT NULL DEFAULT 0,
    compare_sum_ms REAL NOT NULL DEFAULT 0,
    compare_count INTEGER NOT NULL DEFAULT 0,
    verify_total_sum_ms REAL NOT NULL DEFAULT 0,
    verify_total_count INTEGER NOT NULL DEFAULT 0,
    db_size_max_mb REAL NOT NULL DEFAULT 0,
    checks_passed INTEGER NOT NULL DEFAULT 0,
    checks_failed INTEGER NOT NULL DEFAULT 0,
    checks_aborted INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (deployment_id, profile, bucket_unix)
);
CREATE INDEX IF NOT EXISTS idx_perf_buckets_dep ON perf_buckets(deployment_id, profile);

CREATE TABLE IF NOT EXISTS perf_backfill_state (
    deployment_id INTEGER PRIMARY KEY,
    complete BOOLEAN NOT NULL DEFAULT 0,
    updated_at DATETIME NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS litestream_release_tags (
    sha TEXT PRIMARY KEY,
    tag TEXT NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT (datetime('now'))
);

DROP INDEX IF EXISTS idx_verifications_worker;
CREATE INDEX IF NOT EXISTS idx_verifications_worker_started ON verifications(worker_id, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_verifications_worker_failed_started ON verifications(worker_id, passed, status, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_verifications_passed_status_started ON verifications(passed, status, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_verifications_started ON verifications(started_at DESC);
DROP INDEX IF EXISTS idx_events_worker;
CREATE INDEX IF NOT EXISTS idx_events_created ON events(created_at);
CREATE INDEX IF NOT EXISTS idx_events_worker_created ON events(worker_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_workers_status ON workers(status);
CREATE INDEX IF NOT EXISTS idx_workers_source_created ON workers(source, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_workers_source_status_created ON workers(source, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_worker ON alerts(worker_id);
CREATE INDEX IF NOT EXISTS idx_alerts_created ON alerts(created_at);
CREATE INDEX IF NOT EXISTS idx_deployments_source_started ON deployments(source, started_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_deployments_source_status_started ON deployments(source, status, started_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_deployments_source_version_started ON deployments(source, git_sha, litestream_sha, started_at DESC, id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_run_archives_unique ON run_archives(deployment_id, archive_type, worker_id);
CREATE INDEX IF NOT EXISTS idx_run_archives_source_type_archived ON run_archives(source, archive_type, archived_at DESC);
CREATE INDEX IF NOT EXISTS idx_run_archives_archived ON run_archives(archived_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_volume_gc_attempts_app_retry ON volume_gc_attempts(app_name, next_retry_at);
`

type DB struct {
	readContext    context.Context
	workerReports  sync.Map
	perfCPUState   sync.Map
	perfBackfillMu sync.Map
	perfBackfilled sync.Map
	// writer serializes all mutations through a single SQLite connection
	// (SQLite allows only one writer at a time). reader is a separate WAL
	// connection pool sized for concurrency so dashboard/list reads are not
	// head-of-line blocked behind the worker-heartbeat write stream.
	writer *sql.DB
	reader *sql.DB
	blobs  *profileBlobCache
}

const dsnParams = "?_pragma=busy_timeout(30000)&_pragma=journal_mode(WAL)&_time_format=sqlite&_timezone=UTC"

func Open(path string) (*DB, error) {
	writer, err := sql.Open("sqlite", path+dsnParams)
	if err != nil {
		return nil, fmt.Errorf("open writer db: %w", err)
	}
	writer.SetMaxOpenConns(1)
	writer.SetMaxIdleConns(1)
	var existingTables int
	if err := writer.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'`).Scan(&existingTables); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("check existing schema: %w", err)
	}
	if existingTables == 0 {
		if _, err := writer.Exec(`PRAGMA auto_vacuum=INCREMENTAL; VACUUM`); err != nil {
			_ = writer.Close()
			return nil, fmt.Errorf("configure incremental vacuum: %w", err)
		}
	}

	if _, err := writer.Exec(migrationSQL); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("run migrations: %w", err)
	}
	if err := ensureVerificationColumns(writer); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure verification columns: %w", err)
	}
	if err := ensureWorkerColumns(writer); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure worker columns: %w", err)
	}
	if err := ensureDeploymentColumns(writer); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure deployment columns: %w", err)
	}
	if err := ensureAlertColumns(writer); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure alert columns: %w", err)
	}
	if err := ensureEventColumns(writer); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure event columns: %w", err)
	}
	if _, err := writer.Exec(provisioningSchema); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure provisioning journal: %w", err)
	}
	if _, err := writer.Exec(costMeterSchema); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure cost meter: %w", err)
	}
	if _, err := writer.Exec(meteringWindowSchema); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure metering windows: %w", err)
	}
	if _, err := writer.Exec(rcGatesSchema); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure rc gate ledger: %w", err)
	}
	if err := ensureRCGateColumns(writer); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure rc gate columns: %w", err)
	}
	if _, err := writer.Exec(pendingReplicaCleanupSchema); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure pending replica cleanups: %w", err)
	}
	if _, err := writer.Exec(`UPDATE verifications SET status = lower(trim(status)) WHERE status != lower(trim(status))`); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("normalize verification statuses: %w", err)
	}
	if err := ensureEvidenceJournal(writer); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ensure evidence journal: %w", err)
	}
	if err := normalizeLegacyExpiry(writer); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("normalize legacy expires_at: %w", err)
	}

	reader, err := sql.Open("sqlite", path+dsnParams)
	if err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("open reader db: %w", err)
	}
	readerConns := maxReaderConns()
	reader.SetMaxOpenConns(readerConns)
	reader.SetMaxIdleConns(readerConns)

	return &DB{writer: writer, reader: reader, blobs: newProfileBlobCache()}, nil
}

// maxReaderConns sizes the read pool for concurrency while staying bounded on
// small control-plane VMs. WAL permits many concurrent readers alongside the
// single writer.
func maxReaderConns() int {
	if n := runtime.NumCPU() * 2; n > 4 {
		return n
	}
	return 4
}

func (d *DB) WithReadContext(ctx context.Context) *DB {
	return &DB{reader: d.reader, readContext: ctx, blobs: d.blobs}
}

func (d *DB) queryContext() context.Context {
	if d.readContext != nil {
		return d.readContext
	}
	return context.Background()
}

// query runs a read on the concurrent reader pool.
func (d *DB) query(query string, args ...any) (*sql.Rows, error) {
	return d.reader.QueryContext(d.queryContext(), query, args...)
}

// queryRow runs a single-row read on the concurrent reader pool.
func (d *DB) queryRow(query string, args ...any) *sql.Row {
	return d.reader.QueryRowContext(d.queryContext(), query, args...)
}

// exec runs a mutation on the serialized writer connection.
func (d *DB) exec(query string, args ...any) (sql.Result, error) {
	return d.writer.Exec(query, args...)
}

// HealthCheck runs a trivial read against the reader pool so callers can detect
// a wedged or saturated control database. It deliberately uses the reader pool:
// that is the path the dashboard and read APIs depend on, and the one whose
// starvation manifests as user-facing 502s.
func (d *DB) HealthCheck(ctx context.Context) error {
	var one int
	if err := d.reader.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
		return fmt.Errorf("control db health check: %w", err)
	}
	return nil
}

func normalizeLegacyExpiry(db *sql.DB) error {
	rows, err := db.Query(`SELECT id, CAST(expires_at AS TEXT) FROM workers WHERE expires_at IS NOT NULL`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()

	type rewrite struct {
		id string
		at time.Time
	}
	var rewrites []rewrite
	for rows.Next() {
		var id, raw string
		if err := rows.Scan(&id, &raw); err != nil {
			return err
		}
		at, ok := parseLegacyTimestamp(raw)
		if !ok {
			continue
		}
		rewrites = append(rewrites, rewrite{id: id, at: at.UTC()})
	}
	if err := rows.Err(); err != nil {
		return err
	}

	for _, r := range rewrites {
		if _, err := db.Exec(`UPDATE workers SET expires_at = ? WHERE id = ?`, r.at, r.id); err != nil {
			return fmt.Errorf("rewrite expires_at for worker %s: %w", r.id, err)
		}
	}
	return nil
}

func parseLegacyTimestamp(raw string) (time.Time, bool) {
	if i := strings.Index(raw, "m="); i > 0 {
		raw = strings.TrimSpace(raw[:i])
	}
	if at, err := time.Parse("2006-01-02 15:04:05.999999999 -0700 MST", raw); err == nil {
		return at, true
	}
	if i := strings.LastIndexByte(raw, ' '); i > 0 {
		if at, err := time.Parse("2006-01-02 15:04:05.999999999 -0700", raw[:i]); err == nil {
			return at, true
		}
	}
	return time.Time{}, false
}

func ensureWorkerColumns(db *sql.DB) error {
	statements := []string{
		`ALTER TABLE workers ADD COLUMN app_name TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE workers ADD COLUMN region TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE workers ADD COLUMN last_runtime_json TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE workers ADD COLUMN last_runtime_at DATETIME`,
		`ALTER TABLE workers ADD COLUMN litestream_sha TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE workers ADD COLUMN dormant_at DATETIME`,
		`ALTER TABLE workers ADD COLUMN dormant_reason TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE workers ADD COLUMN dormant_signature TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE workers ADD COLUMN resume_trigger TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE workers ADD COLUMN last_probe_at DATETIME`,
		`ALTER TABLE workers ADD COLUMN evidence_hold_at DATETIME`,
		`ALTER TABLE workers ADD COLUMN evidence_hold_reason TEXT NOT NULL DEFAULT ''`,
	}

	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
			return err
		}
	}

	// Add resources_destroyed_at separately so we can run a one-time backfill
	// for pre-existing stopped workers on the exact upgrade that introduces it.
	if _, err := db.Exec(`ALTER TABLE workers ADD COLUMN resources_destroyed_at DATETIME`); err == nil {
		if _, err := db.Exec(`
			UPDATE workers
			SET resources_destroyed_at = updated_at
			WHERE status = 'stopped'
			  AND evidence_hold_at IS NULL
			  AND resources_destroyed_at IS NULL
			  AND (
				EXISTS (SELECT 1 FROM events e WHERE e.worker_id = workers.id AND e.event_type = 'worker_destroyed')
				OR updated_at < datetime('now', '-30 days')
			  )`); err != nil {
			return err
		}
	} else if !strings.Contains(err.Error(), "duplicate column name") {
		return err
	}

	return nil
}

func ensureVerificationColumns(db *sql.DB) error {
	statements := []string{
		`ALTER TABLE verifications ADD COLUMN run_identity_json TEXT NOT NULL DEFAULT '{}'`,
		`ALTER TABLE verifications ADD COLUMN attributed BOOLEAN NOT NULL DEFAULT 0`,
		`ALTER TABLE verifications ADD COLUMN failure_classification_json TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE verifications ADD COLUMN restore_mode TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE verifications ADD COLUMN restore_mode_fallback TEXT NOT NULL DEFAULT ''`,
	}

	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
			return err
		}
	}

	return nil
}

func ensureDeploymentColumns(db *sql.DB) error {
	statements := []string{
		`ALTER TABLE deployments ADD COLUMN workload_sha TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE deployments ADD COLUMN litestream_sha TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE deployments ADD COLUMN repository TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE deployments ADD COLUMN rollout_pending INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE deployments ADD COLUMN pending_generation INTEGER NOT NULL DEFAULT 0`,
	}

	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
			return err
		}
	}

	return nil
}

func ensureEventColumns(db *sql.DB) error {
	statements := []string{
		`ALTER TABLE events ADD COLUMN occurrences INTEGER NOT NULL DEFAULT 1`,
		`ALTER TABLE events ADD COLUMN occurrence_keys TEXT NOT NULL DEFAULT ''`,
	}
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
			return err
		}
	}
	return nil
}

func ensureAlertColumns(db *sql.DB) error {
	statements := []string{
		`ALTER TABLE alerts ADD COLUMN source TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE alerts ADD COLUMN condition_status TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE alerts ADD COLUMN condition_started_at DATETIME`,
		`ALTER TABLE alerts ADD COLUMN condition_resolved_at DATETIME`,
	}

	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
			return err
		}
	}

	_, err := db.Exec(`
		CREATE UNIQUE INDEX IF NOT EXISTS idx_alerts_active_condition
		ON alerts(alert_type, source)
		WHERE condition_status = 'active'`)
	return err
}

func (d *DB) Close() error {
	var errs []error
	if d.reader != nil {
		errs = append(errs, d.reader.Close())
	}
	if d.writer != nil {
		errs = append(errs, d.writer.Close())
	}
	return errors.Join(errs...)
}

func nullInt(value int) any {
	if value == 0 {
		return nil
	}
	return value
}

func nullIntString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func utcTimePtr(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC()
}
