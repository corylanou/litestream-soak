package model

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/corylanou/litestream-soak/internal/reporting"
)

type VerificationTick struct {
	WorkerID   string    `json:"worker_id"`
	StartedAt  time.Time `json:"started_at"`
	Status     string    `json:"status"`
	Passed     bool      `json:"passed"`
	DurationMS int       `json:"duration_ms"`
}

type VerificationStat struct {
	ID                    int                              `json:"id"`
	WorkerID              string                           `json:"worker_id"`
	Source                string                           `json:"source"`
	WorkerCreatedAt       time.Time                        `json:"worker_created_at"`
	StartedAt             time.Time                        `json:"started_at"`
	Status                string                           `json:"status"`
	CheckType             string                           `json:"check_type"`
	Passed                bool                             `json:"passed"`
	DurationMS            int                              `json:"duration_ms"`
	ErrorMessage          string                           `json:"error_message,omitempty"`
	HasPriorPass          bool                             `json:"has_prior_pass"`
	FailureClassification *reporting.FailureClassification `json:"failure_classification,omitempty"`
}

func (d *DB) ListVerificationTicks(perWorker int, since time.Time) (map[string][]VerificationTick, error) {
	rows, err := d.query(`
		SELECT worker_id, started_at, status, passed, duration_ms FROM (
			SELECT worker_id, started_at, status, passed, duration_ms,
				ROW_NUMBER() OVER (PARTITION BY worker_id ORDER BY started_at DESC) AS rank
			FROM verifications
			WHERE started_at >= ?
		) WHERE rank <= ? ORDER BY worker_id, started_at ASC`,
		since, perWorker,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	ticks := make(map[string][]VerificationTick)
	for rows.Next() {
		var tick VerificationTick
		if err := rows.Scan(&tick.WorkerID, &tick.StartedAt, &tick.Status, &tick.Passed, &tick.DurationMS); err != nil {
			return nil, err
		}
		ticks[tick.WorkerID] = append(ticks[tick.WorkerID], tick)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ticks, nil
}

func (d *DB) ListVerificationStatsSince(source string, since time.Time) ([]VerificationStat, error) {
	// has_prior_pass is true when the worker had a qualifying pass strictly
	// before this verification. Computing each worker's earliest qualifying
	// pass once (qualifying_first_pass) replaces a per-row correlated
	// subquery that scanned the whole verifications table for every row in
	// the window — an O(N^2) pattern that made the dashboard render take tens
	// of seconds. A worker has a prior pass exactly when its earliest
	// qualifying pass predates the row, which is equivalent to the old EXISTS.
	rows, err := d.query(`
		WITH qualifying_first_pass AS (
			SELECT worker_id, MIN(started_at) AS first_pass_at
			FROM verifications
			WHERE passed = 1
				AND lower(trim(status)) <> 'failed'
				AND lower(trim(status)) NOT IN ('aborted', 'pending')
			GROUP BY worker_id
		)
		SELECT
			v.id,
			v.worker_id,
			w.source,
			w.created_at,
			v.started_at,
			v.status,
			v.check_type,
			v.passed,
			v.duration_ms,
			COALESCE(v.error_message, ''),
			COALESCE(v.failure_classification_json, ''),
			(fp.first_pass_at IS NOT NULL AND fp.first_pass_at < v.started_at)
		FROM verifications v
		JOIN workers w ON w.id = v.worker_id
		LEFT JOIN qualifying_first_pass fp ON fp.worker_id = v.worker_id
		WHERE (? = '' OR w.source = ?) AND v.started_at >= ?
		ORDER BY v.started_at ASC`,
		source, source, since,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	stats := make([]VerificationStat, 0)
	for rows.Next() {
		var stat VerificationStat
		var hasPriorPass int
		var failureClassificationJSON string
		if err := rows.Scan(
			&stat.ID,
			&stat.WorkerID,
			&stat.Source,
			&stat.WorkerCreatedAt,
			&stat.StartedAt,
			&stat.Status,
			&stat.CheckType,
			&stat.Passed,
			&stat.DurationMS,
			&stat.ErrorMessage,
			&failureClassificationJSON,
			&hasPriorPass,
		); err != nil {
			return nil, err
		}
		stat.FailureClassification, err = decodeFailureClassification(failureClassificationJSON)
		if err != nil {
			return nil, err
		}
		stat.HasPriorPass = hasPriorPass != 0
		stats = append(stats, stat)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return stats, nil
}

func (d *DB) RecordVerification(v *Verification) error {
	v.Status = strings.ToLower(strings.TrimSpace(v.Status))
	runJSON, err := json.Marshal(v.Run)
	if err != nil {
		return err
	}
	failureClassificationJSON, err := encodeFailureClassification(v.FailureClassification)
	if err != nil {
		return err
	}
	result, err := d.exec(`
		INSERT INTO verifications (worker_id, started_at, completed_at, status, check_type, source_checksum, restored_checksum, passed, duration_ms, error_message, failure_classification_json, run_identity_json, attributed, restore_mode, restore_mode_fallback)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		v.WorkerID, v.StartedAt, v.CompletedAt, v.Status, v.CheckType, v.SourceChecksum, v.RestoredChecksum, v.Passed, v.DurationMS, v.ErrorMessage, failureClassificationJSON, string(runJSON), v.Attributed, v.RestoreMode, v.RestoreModeFallback,
	)
	if err != nil {
		return err
	}

	id, err := result.LastInsertId()
	if err != nil {
		return err
	}
	v.ID = int(id)
	return nil
}

const nonMeteringRunClause = `CASE WHEN json_valid(run_identity_json) THEN
	CASE WHEN json_valid(json_extract(run_identity_json, '$.profile_config')) THEN
		COALESCE(json_type(json_extract(run_identity_json, '$.profile_config'), '$.metering_window'), '') = 'true'
	ELSE 0 END
ELSE 0 END = 0`

func (d *DB) ListVerifications(workerID string, limit int) ([]Verification, error) {
	return d.listVerifications(workerID, limit, "")
}

func (d *DB) ListVerificationsExcludingMeteringRuns(workerID string, limit int) ([]Verification, error) {
	return d.listVerifications(workerID, limit, " AND "+nonMeteringRunClause)
}

func (d *DB) CountMeteringRunVerifications(workerID string, deploymentID int) (int, error) {
	var count int
	err := d.queryRow(`
		SELECT COUNT(*) FROM verifications
		WHERE worker_id = ? AND CASE WHEN json_valid(run_identity_json) THEN json_extract(run_identity_json, '$.deployment_id') END = ? AND NOT (`+nonMeteringRunClause+`)`,
		workerID, deploymentID,
	).Scan(&count)
	return count, err
}

func (d *DB) listVerifications(workerID string, limit int, filter string) ([]Verification, error) {
	rows, err := d.query(`
		SELECT id, worker_id, started_at, completed_at, status, check_type, source_checksum, restored_checksum, passed, duration_ms, error_message, failure_classification_json, run_identity_json, attributed, restore_mode, restore_mode_fallback
		FROM verifications WHERE worker_id = ?`+filter+` ORDER BY started_at DESC LIMIT ?`,
		workerID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	verifications := make([]Verification, 0)
	for rows.Next() {
		var v Verification
		var completedAt sql.NullTime
		var failureClassificationJSON string
		var runJSON string
		if err := rows.Scan(&v.ID, &v.WorkerID, &v.StartedAt, &completedAt, &v.Status, &v.CheckType, &v.SourceChecksum, &v.RestoredChecksum, &v.Passed, &v.DurationMS, &v.ErrorMessage, &failureClassificationJSON, &runJSON, &v.Attributed, &v.RestoreMode, &v.RestoreModeFallback); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(runJSON), &v.Run); err != nil {
			return nil, err
		}
		v.FailureClassification, err = decodeFailureClassification(failureClassificationJSON)
		if err != nil {
			return nil, err
		}
		if completedAt.Valid {
			v.CompletedAt = &completedAt.Time
		}
		verifications = append(verifications, v)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return verifications, nil
}

func (d *DB) GetLatestFailedVerification(workerID string) (*Verification, error) {
	var verification Verification
	var completedAt sql.NullTime

	row := d.queryRow(`
		SELECT id, worker_id, started_at, completed_at, status, check_type, source_checksum, restored_checksum, passed, duration_ms, error_message, failure_classification_json, run_identity_json, attributed
		FROM verifications
		WHERE worker_id = ? AND (passed = 0 OR status = 'failed') AND status NOT IN ('aborted', 'pending')
		ORDER BY started_at DESC
		LIMIT 1`,
		workerID,
	)
	var failureClassificationJSON string
	var runJSON string
	err := row.Scan(
		&verification.ID,
		&verification.WorkerID,
		&verification.StartedAt,
		&completedAt,
		&verification.Status,
		&verification.CheckType,
		&verification.SourceChecksum,
		&verification.RestoredChecksum,
		&verification.Passed,
		&verification.DurationMS,
		&verification.ErrorMessage,
		&failureClassificationJSON,
		&runJSON,
		&verification.Attributed,
	)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	if completedAt.Valid {
		verification.CompletedAt = &completedAt.Time
	}
	if err := json.Unmarshal([]byte(runJSON), &verification.Run); err != nil {
		return nil, err
	}
	verification.FailureClassification, err = decodeFailureClassification(failureClassificationJSON)
	if err != nil {
		return nil, err
	}
	return &verification, nil
}

func (d *DB) ListRecentFailedVerifications(limit int) ([]Verification, error) {
	rows, err := d.query(`
		SELECT id, worker_id, started_at, completed_at, status, check_type, source_checksum, restored_checksum, passed, duration_ms, error_message, failure_classification_json, run_identity_json, attributed
		FROM verifications
		WHERE (passed = 0 OR status = 'failed') AND status NOT IN ('aborted', 'pending')
		ORDER BY started_at DESC
		LIMIT ?`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	verifications := make([]Verification, 0)
	for rows.Next() {
		var v Verification
		var completedAt sql.NullTime
		var failureClassificationJSON string
		var runJSON string
		if err := rows.Scan(&v.ID, &v.WorkerID, &v.StartedAt, &completedAt, &v.Status, &v.CheckType, &v.SourceChecksum, &v.RestoredChecksum, &v.Passed, &v.DurationMS, &v.ErrorMessage, &failureClassificationJSON, &runJSON, &v.Attributed); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(runJSON), &v.Run); err != nil {
			return nil, err
		}
		v.FailureClassification, err = decodeFailureClassification(failureClassificationJSON)
		if err != nil {
			return nil, err
		}
		if completedAt.Valid {
			v.CompletedAt = &completedAt.Time
		}
		verifications = append(verifications, v)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return verifications, nil
}

// HasActiveFailingCheckType reports whether any check_type other than
// excludeCheckType for workerID currently has a failing latest non-aborted,
// non-pending verification.
func (d *DB) HasActiveFailingCheckType(workerID, excludeCheckType string) (bool, error) {
	var count int
	err := d.queryRow(`
		SELECT COUNT(1) FROM (
			SELECT check_type, passed, status,
				ROW_NUMBER() OVER (PARTITION BY check_type ORDER BY started_at DESC, id DESC) AS rn
			FROM verifications
			WHERE worker_id = ? AND status NOT IN ('aborted', 'pending')
		)
		WHERE rn = 1 AND check_type != ? AND (passed = 0 OR status = 'failed')`,
		workerID, excludeCheckType,
	).Scan(&count)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

func encodeFailureClassification(classification *reporting.FailureClassification) (string, error) {
	if classification == nil {
		return "", nil
	}
	body, err := json.Marshal(classification)
	if err != nil {
		return "", fmt.Errorf("encode failure classification: %w", err)
	}
	return string(body), nil
}

func decodeFailureClassification(raw string) (*reporting.FailureClassification, error) {
	if raw == "" {
		return nil, nil
	}
	var classification reporting.FailureClassification
	if err := json.Unmarshal([]byte(raw), &classification); err != nil {
		return nil, fmt.Errorf("decode failure classification: %w", err)
	}
	if !classification.Valid() {
		return nil, nil
	}
	return &classification, nil
}
