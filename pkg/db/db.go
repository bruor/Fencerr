package db

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// DB encapsulates the SQLite connection pool and persistence methods.
type DB struct {
	conn *sql.DB
}

type sqlExecer interface {
	Exec(query string, args ...any) (sql.Result, error)
	Query(query string, args ...any) (*sql.Rows, error)
	QueryRow(query string, args ...any) *sql.Row
}

// StageTx exposes batched catalog-staging reads and writes executed inside one SQLite transaction.
// Callers must NOT call methods directly on *DB inside WithStageTx because SQLite runs with SetMaxOpenConns(1).
type StageTx struct {
	db *DB
	tx *sql.Tx
}

// WithStageTx runs fn inside a single SQLite transaction, committing when fn returns nil.
func (d *DB) WithStageTx(fn func(*StageTx) error) error {
	tx, err := d.conn.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(&StageTx{db: d, tx: tx}); err != nil {
		return err
	}
	return tx.Commit()
}

// MigrateLegacyDBFile checks if targetPath ends with "fencerr.db" and does not yet exist,
// and if a sibling "dp2strm.db" exists, checkpoints its WAL cleanly and renames it to targetPath.
func MigrateLegacyDBFile(targetPath string) error {
	if filepath.Base(targetPath) != "fencerr.db" {
		return nil
	}
	if _, err := os.Stat(targetPath); err == nil {
		return nil // Target fencerr.db already exists
	}

	legacyPath := filepath.Join(filepath.Dir(targetPath), "dp2strm.db")
	if _, err := os.Stat(legacyPath); os.IsNotExist(err) {
		return nil // No legacy database to migrate
	}

	log.Printf("[DB] Migrating legacy database %q -> %q...", legacyPath, targetPath)

	// Flush any pending WAL frames into dp2strm.db before renaming
	legacyConn, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		return fmt.Errorf("failed to open legacy db %s for checkpoint: %w", legacyPath, err)
	}
	var busy, logPages, checkpointed int
	if cpErr := legacyConn.QueryRow("PRAGMA wal_checkpoint(TRUNCATE);").Scan(&busy, &logPages, &checkpointed); cpErr != nil {
		_ = legacyConn.Close()
		return fmt.Errorf("failed to checkpoint legacy db %s: %w", legacyPath, cpErr)
	}
	if busy != 0 || (logPages > 0 && checkpointed < logPages) {
		_ = legacyConn.Close()
		return fmt.Errorf("incomplete WAL checkpoint on legacy db %s (busy=%d, log=%d, checkpointed=%d)", legacyPath, busy, logPages, checkpointed)
	}
	if closeErr := legacyConn.Close(); closeErr != nil {
		return fmt.Errorf("failed to close legacy db %s after checkpoint: %w", legacyPath, closeErr)
	}

	if err := os.Rename(legacyPath, targetPath); err != nil {
		return fmt.Errorf("failed to rename %s -> %s: %w", legacyPath, targetPath, err)
	}
	_ = os.Remove(legacyPath + "-wal")
	_ = os.Remove(legacyPath + "-shm")

	log.Printf("[DB] Legacy database renamed to %s successfully.", targetPath)
	return nil
}

// Open initializes the SQLite database at dbPath, automatically migrating dp2strm.db -> fencerr.db
// and upgrading v1 schemas in place if needed.
func Open(dbPath string) (*DB, error) {
	dir := filepath.Dir(dbPath)
	if err := os.MkdirAll(dir, 0777); err != nil {
		return nil, fmt.Errorf("failed to create db directory %s: %w", dir, err)
	}

	if err := MigrateLegacyDBFile(dbPath); err != nil {
		return nil, err
	}

	conn, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open sqlite database at %s: %w", dbPath, err)
	}

	// Single connection serializes writers cleanly and eliminates SQLITE_BUSY contention.
	conn.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA busy_timeout=10000;",
		"PRAGMA synchronous=NORMAL;",
	}
	for _, p := range pragmas {
		if _, err := conn.Exec(p); err != nil {
			log.Printf("[DB] Warning executing pragma %s: %v", p, err)
		}
	}

	d := &DB{conn: conn}
	if err := d.initAndMigrateSchema(); err != nil {
		conn.Close()
		return nil, fmt.Errorf("failed to initialize schema: %w", err)
	}

	return d, nil
}

// PingContext verifies that the underlying SQLite connection is reachable.
func (d *DB) PingContext(ctx context.Context) error {
	if d == nil || d.conn == nil {
		return fmt.Errorf("database closed")
	}
	return d.conn.PingContext(ctx)
}

// Close closes the underlying SQLite database connection.
func (d *DB) Close() error {
	if d == nil || d.conn == nil {
		return nil
	}
	return d.conn.Close()
}

// GetSchemaMeta fetches a persistent key-value metadata string from schema_meta.
func (d *DB) GetSchemaMeta(key string) (string, bool, error) {
	if d == nil || d.conn == nil {
		return "", false, nil
	}
	var val string
	err := d.conn.QueryRow(`SELECT value FROM schema_meta WHERE key = ?`, key).Scan(&val)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return val, true, nil
}

// SetSchemaMeta stores or updates a key-value metadata string in schema_meta.
func (d *DB) SetSchemaMeta(key, value string) error {
	if d == nil || d.conn == nil {
		return nil
	}
	_, err := d.conn.Exec(`INSERT OR REPLACE INTO schema_meta (key, value) VALUES (?, ?);`, key, value)
	return err
}

const dbTimeFormat = "2006-01-02 15:04:05.000000000-07:00"

func formatDBTime(t time.Time) string {
	return t.UTC().Format(dbTimeFormat)
}

func formatNullableDBTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return formatDBTime(t)
}

var legacyParseFormats = []string{
	dbTimeFormat,
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02T15:04:05.999999999-07:00",
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02 15:04:05.999999999 -0700 MST",
	"2006-01-02 15:04:05 -0700 MST",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05",
}

func parseDBTimeString(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	if idx := strings.Index(s, " m="); idx > 0 {
		s = strings.TrimSpace(s[:idx])
	}
	for _, layout := range legacyParseFormats {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}
