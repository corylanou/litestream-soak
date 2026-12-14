package worker

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net/url"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

const (
	vfsSeqTable          = "vfs_seq"
	vfsShrinkTable       = "vfs_shrink"
	vfsDenseRows         = 512
	vfsDensePayloadBytes = 3500
	vfsShrinkGrowRows    = 1024
	vfsShrinkKeepRows    = 16
	vfsMutatorInterval   = 15 * time.Second
	vfsMutatorBusyMS     = 30000

	// vfsSeqQuery returns count, min(seq), max(seq), and sum(seq) so the VFS
	// reader can verify monotonic sequence/row-count visibility across cycles.
	vfsSeqQuery = "SELECT count(*), coalesce(min(seq), 0), coalesce(max(seq), 0), coalesce(sum(seq), 0) FROM " + vfsSeqTable
)

// vfsMutator drives the writer-side mutation mix needed to thoroughly soak
// Litestream's hydrated VFS:
//   - sparse writes (1 row per tx -> few pages per LTX file -> ranged page GETs)
//   - dense bursts (512 rows x 3500B in one tx -> >=50% of LTX file -> whole-file batched streaming)
//   - periodic DELETE + VACUUM shrink-then-regrow cycles (tests FileSize consistency
//     and ensures no resurrected tail pages after shrink)
//
// It implements loadPauser so the verifier can quiesce it cleanly at every
// verification boundary.
type vfsMutator struct {
	dbPath   string
	interval time.Duration

	mu     sync.Mutex
	pauses int
	step   int
	stop   context.CancelFunc
	done   chan struct{}
}

func newVFSMutator(dbPath string, interval time.Duration) *vfsMutator {
	if interval <= 0 {
		interval = vfsMutatorInterval
	}
	return &vfsMutator{dbPath: dbPath, interval: interval}
}

func openVFSMutatorDB(path, mode string) (*sql.DB, error) {
	uri := url.URL{
		Scheme:   "file",
		Path:     path,
		RawQuery: fmt.Sprintf("mode=%s&_pragma=busy_timeout(%d)", mode, vfsMutatorBusyMS),
	}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

// ensureVFSMutatorTables creates the vfs_seq and vfs_shrink tables if missing.
func ensureVFSMutatorTables(ctx context.Context, path string) error {
	db, err := openVFSMutatorDB(path, "rwc")
	if err != nil {
		return fmt.Errorf("open vfs mutator db: %w", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS `+vfsSeqTable+` (
			id INTEGER PRIMARY KEY,
			seq INTEGER NOT NULL,
			kind TEXT NOT NULL,
			payload BLOB NOT NULL
		);
		CREATE TABLE IF NOT EXISTS `+vfsShrinkTable+` (
			id INTEGER PRIMARY KEY,
			generation INTEGER NOT NULL,
			payload BLOB NOT NULL
		);
	`); err != nil {
		return fmt.Errorf("create vfs mutator tables: %w", err)
	}

	var count int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM "+vfsSeqTable).Scan(&count); err != nil {
		return fmt.Errorf("count %s: %w", vfsSeqTable, err)
	}
	if count == 0 {
		fill := fmt.Sprintf(
			"WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s WHERE n < %d) INSERT OR IGNORE INTO %s(id, seq, kind, payload) SELECT n, n, 'init', zeroblob(%d) FROM s",
			vfsDenseRows, vfsSeqTable, vfsDensePayloadBytes,
		)
		if _, err := db.ExecContext(ctx, fill); err != nil {
			return fmt.Errorf("seed %s: %w", vfsSeqTable, err)
		}
	}
	return nil
}

func (m *vfsMutator) Start(ctx context.Context) {
	runCtx, cancel := context.WithCancel(ctx)
	m.mu.Lock()
	m.stop = cancel
	m.done = make(chan struct{})
	m.mu.Unlock()
	go m.run(runCtx)
}

func (m *vfsMutator) Stop() {
	m.mu.Lock()
	stop, done := m.stop, m.done
	m.mu.Unlock()
	if stop != nil {
		stop()
	}
	if done != nil {
		<-done
	}
}

func (m *vfsMutator) Pause(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pauses++
	return nil
}

func (m *vfsMutator) Resume() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pauses = max(m.pauses-1, 0)
}

func (m *vfsMutator) run(ctx context.Context) {
	defer close(m.done)
	if err := ensureVFSMutatorTables(ctx, m.dbPath); err != nil && ctx.Err() == nil {
		slog.Warn("VFS mutator table init failed", "error", err)
	}
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		m.stepOnce(ctx)
	}
}

// stepOnce executes one mutation cycle under m.mu so Pause waits for any
// in-flight write or VACUUM to complete.
//
// Cycle pattern (repeats every 12 steps):
//   - steps 0, 1, 2, 4, 5, 7, 8, 10: sparse write (1 row updated -> few pages -> ranged GETs)
//   - steps 3, 9: dense burst (all 512 rows updated -> ~1.8 MiB -> >=50% whole-file GET)
//   - step 6: grow vfs_shrink (+1024 rows ~3.6 MiB)
//   - step 11: shrink vfs_shrink (DELETE + VACUUM)
func (m *vfsMutator) stepOnce(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pauses > 0 {
		return
	}
	step := m.step
	m.step++

	var err error
	phase := step % 12
	switch phase {
	case 3, 9:
		err = vfsDenseBurstWrite(ctx, m.dbPath, step)
	case 6:
		err = vfsShrinkGrow(ctx, m.dbPath, step)
	case 11:
		err = vfsShrinkVacuum(ctx, m.dbPath)
	default:
		err = vfsSparseWrite(ctx, m.dbPath, step)
	}
	if err != nil && ctx.Err() == nil {
		slog.Warn("VFS mutator step failed", "step", step, "phase", phase, "error", err)
	}
}

func vfsSparseWrite(ctx context.Context, path string, step int) error {
	defer harnessWriters.begin("vfs_sparse", path)()
	db, err := openVFSMutatorDB(path, "rw")
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	targetID := (step % vfsDenseRows) + 1
	_, err = db.ExecContext(ctx,
		`UPDATE `+vfsSeqTable+` SET seq = (SELECT coalesce(max(seq), 0) + 1 FROM `+vfsSeqTable+`), kind = 'sparse', payload = randomblob(?) WHERE id = ?`,
		vfsDensePayloadBytes, targetID,
	)
	return err
}

func vfsDenseBurstWrite(ctx context.Context, path string, step int) error {
	defer harnessWriters.begin("vfs_dense", path)()
	db, err := openVFSMutatorDB(path, "rw")
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var maxSeq int64
	if err := tx.QueryRowContext(ctx, "SELECT coalesce(max(seq), 0) FROM "+vfsSeqTable).Scan(&maxSeq); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE `+vfsSeqTable+` SET seq = ? + id, kind = 'dense', payload = randomblob(?)`,
		maxSeq, vfsDensePayloadBytes,
	); err != nil {
		return err
	}
	return tx.Commit()
}

func vfsShrinkGrow(ctx context.Context, path string, step int) error {
	defer harnessWriters.begin("vfs_shrink_grow", path)()
	db, err := openVFSMutatorDB(path, "rw")
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	fill := fmt.Sprintf(
		"WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s WHERE n < %d) INSERT OR REPLACE INTO %s(id, generation, payload) SELECT n, %d, randomblob(%d) FROM s",
		vfsShrinkGrowRows, vfsShrinkTable, step, vfsDensePayloadBytes,
	)
	_, err = db.ExecContext(ctx, fill)
	return err
}

func vfsShrinkVacuum(ctx context.Context, path string) error {
	defer harnessWriters.begin("vfs_shrink_vacuum", path)()
	db, err := openVFSMutatorDB(path, "rw")
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(ctx, "DELETE FROM "+vfsShrinkTable+" WHERE id > ?", vfsShrinkKeepRows); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, "VACUUM"); err != nil {
		return err
	}
	return nil
}
