package model

import (
	"fmt"
	"strings"
	"time"
)

type PendingReplicaCleanup struct {
	WorkerID      string
	WorkerName    string
	VolumeID      string
	ProfileConfig string
	Attempts      int
	LastError     string
	CreatedAt     time.Time
	NextRetryAt   time.Time
}

const pendingReplicaCleanupSchema = `
CREATE TABLE IF NOT EXISTS pending_replica_cleanups (
	worker_name TEXT NOT NULL,
	volume_id TEXT NOT NULL,
	worker_id TEXT NOT NULL DEFAULT '',
	profile_config TEXT NOT NULL DEFAULT '',
	attempts INTEGER NOT NULL DEFAULT 1,
	last_error TEXT NOT NULL DEFAULT '',
	created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
	next_retry_at DATETIME NOT NULL,
	PRIMARY KEY (worker_name, volume_id)
);
CREATE INDEX IF NOT EXISTS idx_pending_replica_cleanups_retry ON pending_replica_cleanups(next_retry_at);
`

func (d *DB) UpsertPendingReplicaCleanup(entry PendingReplicaCleanup) error {
	name := strings.TrimSpace(entry.WorkerName)
	vol := strings.TrimSpace(entry.VolumeID)
	if name == "" || vol == "" {
		return fmt.Errorf("pending replica cleanup requires worker_name and volume_id")
	}
	nextRetry := entry.NextRetryAt.UTC()
	if nextRetry.IsZero() {
		nextRetry = time.Now().UTC().Add(10 * time.Minute)
	}
	attempts := entry.Attempts
	if attempts < 1 {
		attempts = 1
	}
	_, err := d.exec(`
		INSERT INTO pending_replica_cleanups (
			worker_name, volume_id, worker_id, profile_config, attempts, last_error, next_retry_at
		) VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(worker_name, volume_id) DO UPDATE SET
			worker_id = excluded.worker_id,
			profile_config = excluded.profile_config,
			attempts = pending_replica_cleanups.attempts + 1,
			last_error = excluded.last_error,
			next_retry_at = excluded.next_retry_at`,
		name, vol, strings.TrimSpace(entry.WorkerID), entry.ProfileConfig, attempts, strings.TrimSpace(entry.LastError), nextRetry,
	)
	return err
}

func (d *DB) ListDuePendingReplicaCleanups(now time.Time, limit int) ([]PendingReplicaCleanup, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := d.query(`
		SELECT worker_name, volume_id, worker_id, profile_config, attempts, last_error, created_at, next_retry_at
		FROM pending_replica_cleanups
		WHERE next_retry_at <= ?
		ORDER BY next_retry_at ASC
		LIMIT ?`,
		now.UTC(), limit,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	out := make([]PendingReplicaCleanup, 0)
	for rows.Next() {
		var e PendingReplicaCleanup
		if err := rows.Scan(&e.WorkerName, &e.VolumeID, &e.WorkerID, &e.ProfileConfig, &e.Attempts, &e.LastError, &e.CreatedAt, &e.NextRetryAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (d *DB) DeletePendingReplicaCleanup(workerName, volumeID string) error {
	_, err := d.exec(`DELETE FROM pending_replica_cleanups WHERE worker_name = ? AND volume_id = ?`, strings.TrimSpace(workerName), strings.TrimSpace(volumeID))
	return err
}

func (d *DB) CountPendingReplicaCleanups() (int, error) {
	var count int
	if err := d.queryRow(`SELECT COUNT(1) FROM pending_replica_cleanups`).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func (d *DB) ListAllPendingReplicaCleanups() ([]PendingReplicaCleanup, error) {
	rows, err := d.query(`
		SELECT worker_name, volume_id, worker_id, profile_config, attempts, last_error, created_at, next_retry_at
		FROM pending_replica_cleanups
		ORDER BY worker_name ASC, volume_id ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	out := make([]PendingReplicaCleanup, 0)
	for rows.Next() {
		var e PendingReplicaCleanup
		if err := rows.Scan(&e.WorkerName, &e.VolumeID, &e.WorkerID, &e.ProfileConfig, &e.Attempts, &e.LastError, &e.CreatedAt, &e.NextRetryAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
