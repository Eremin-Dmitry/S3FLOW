package sqlite

/*
#cgo LDFLAGS: -lsqlite3
#include <stdlib.h>
#include <sqlite3.h>

static inline int bind_text_transient(sqlite3_stmt *stmt, int idx, const char *value, int n) {
	return sqlite3_bind_text(stmt, idx, value, n, SQLITE_TRANSIENT);
}
*/
import "C"

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"unsafe"
)

// Store is a small SQLite-backed persistence layer for local s3flow state.
// It intentionally exposes repository methods instead of raw SQL primitives.
type Store struct {
	mu   sync.Mutex
	db   *C.sqlite3
	path string
}

// Open opens or creates a SQLite database file.
func Open(path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("sqlite path cannot be empty")
	}
	cleanPath := filepath.Clean(path)
	if err := os.MkdirAll(filepath.Dir(cleanPath), 0o700); err != nil {
		return nil, fmt.Errorf("create sqlite directory: %w", err)
	}

	cPath := C.CString(cleanPath)
	defer C.free(unsafe.Pointer(cPath))

	var db *C.sqlite3
	flags := C.SQLITE_OPEN_READWRITE | C.SQLITE_OPEN_CREATE | C.SQLITE_OPEN_FULLMUTEX
	if rc := C.sqlite3_open_v2(cPath, &db, C.int(flags), nil); rc != C.SQLITE_OK {
		message := sqliteOpenError(db, rc)
		if db != nil {
			C.sqlite3_close(db)
		}
		return nil, fmt.Errorf("open sqlite database: %s", message)
	}

	return &Store{db: db, path: cleanPath}, nil
}

func (s *Store) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.db == nil {
		return nil
	}
	if rc := C.sqlite3_close(s.db); rc != C.SQLITE_OK {
		return fmt.Errorf("close sqlite database: %s", s.sqliteError(rc))
	}
	s.db = nil
	return nil
}

// Init applies local schema migrations. It is safe to call repeatedly.
func (s *Store) Init(ctx context.Context) error {
	if err := s.exec(ctx, `PRAGMA foreign_keys = ON`); err != nil {
		return err
	}
	if err := s.exec(ctx, `PRAGMA busy_timeout = 5000`); err != nil {
		return err
	}
	if err := s.exec(ctx, `PRAGMA journal_mode = WAL`); err != nil {
		return err
	}
	if err := s.exec(ctx, createSchemaMigrationsTableSQL); err != nil {
		return fmt.Errorf("create schema migrations table: %w", err)
	}

	currentVersion, err := s.currentSchemaVersion(ctx)
	if err != nil {
		return err
	}
	if currentVersion > schemaVersion {
		return fmt.Errorf(
			"sqlite schema version %d is newer than supported version %d",
			currentVersion,
			schemaVersion,
		)
	}

	expectedVersion := currentVersion + 1
	for _, nextMigration := range migrations {
		if nextMigration.Version <= currentVersion {
			continue
		}
		if nextMigration.Version != expectedVersion {
			return fmt.Errorf(
				"sqlite migration sequence is incomplete: expected version %d, got %d",
				expectedVersion,
				nextMigration.Version,
			)
		}
		if err := s.applyMigration(ctx, nextMigration); err != nil {
			return err
		}
		expectedVersion++
	}

	if expectedVersion-1 != schemaVersion {
		return fmt.Errorf(
			"sqlite migrations only reach version %d, expected %d",
			expectedVersion-1,
			schemaVersion,
		)
	}
	return nil
}

func (s *Store) exec(ctx context.Context, query string, args ...any) error {
	if ctx == nil {
		return errors.New("sqlite context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	return s.execLocked(ctx, query, args...)
}

func (s *Store) execLocked(ctx context.Context, query string, args ...any) error {
	stmt, err := s.prepare(query)
	if err != nil {
		return err
	}
	defer C.sqlite3_finalize(stmt)

	if err := bindArgs(stmt, args); err != nil {
		return err
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rc := C.sqlite3_step(stmt)
		switch rc {
		case C.SQLITE_DONE:
			return ctx.Err()
		case C.SQLITE_ROW:
			// Some statements that are operationally used as exec calls, such as
			// PRAGMA journal_mode = WAL, return one informational row before DONE.
			continue
		default:
			return fmt.Errorf("execute sqlite statement: %s", s.sqliteError(rc))
		}
	}
}

func (s *Store) execChangesLocked(ctx context.Context, query string, args ...any) (int64, error) {
	if err := s.execLocked(ctx, query, args...); err != nil {
		return 0, err
	}
	return int64(C.sqlite3_changes(s.db)), nil
}

func (s *Store) rollbackLocked(cause error) error {
	rollbackErr := s.execLocked(context.Background(), `ROLLBACK`)
	if rollbackErr != nil {
		return errors.Join(cause, fmt.Errorf("rollback sqlite transaction: %w", rollbackErr))
	}
	return cause
}

func (s *Store) currentSchemaVersion(ctx context.Context) (int, error) {
	if ctx == nil {
		return 0, errors.New("sqlite context is nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	stmt, err := s.prepare(`SELECT COUNT(*), COALESCE(MAX(version), 0) FROM schema_migrations`)
	if err != nil {
		return 0, err
	}
	defer C.sqlite3_finalize(stmt)

	if err := ctx.Err(); err != nil {
		return 0, err
	}
	rc := C.sqlite3_step(stmt)
	switch rc {
	case C.SQLITE_ROW:
		appliedCount := int(C.sqlite3_column_int64(stmt, 0))
		currentVersion := int(C.sqlite3_column_int64(stmt, 1))
		if appliedCount != currentVersion {
			return 0, fmt.Errorf(
				"sqlite migration history is not contiguous: %d records, highest version %d",
				appliedCount,
				currentVersion,
			)
		}
		return currentVersion, nil
	case C.SQLITE_DONE:
		return 0, errors.New("schema version query returned no row")
	default:
		return 0, fmt.Errorf("read sqlite schema version: %s", s.sqliteError(rc))
	}
}

func (s *Store) applyMigration(ctx context.Context, next migration) error {
	if next.Version <= 0 {
		return fmt.Errorf("sqlite migration version must be positive, got %d", next.Version)
	}
	if len(next.Statements) == 0 {
		return fmt.Errorf("sqlite migration %d has no statements", next.Version)
	}
	if ctx == nil {
		return errors.New("sqlite context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.execLocked(ctx, `BEGIN IMMEDIATE`); err != nil {
		return fmt.Errorf("begin sqlite migration %d: %w", next.Version, err)
	}
	rollback := func(migrationErr error) error {
		rollbackErr := s.execLocked(context.Background(), `ROLLBACK`)
		if rollbackErr != nil {
			return errors.Join(migrationErr, fmt.Errorf("rollback sqlite migration %d: %w", next.Version, rollbackErr))
		}
		return migrationErr
	}

	for index, statement := range next.Statements {
		if err := s.execLocked(ctx, statement); err != nil {
			return rollback(fmt.Errorf(
				"apply sqlite migration %d statement %d: %w",
				next.Version,
				index+1,
				err,
			))
		}
	}
	if err := s.execLocked(
		ctx,
		`INSERT INTO schema_migrations(version, applied_at) VALUES(?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))`,
		next.Version,
	); err != nil {
		return rollback(fmt.Errorf("record sqlite migration %d: %w", next.Version, err))
	}
	if err := s.execLocked(ctx, `COMMIT`); err != nil {
		return rollback(fmt.Errorf("commit sqlite migration %d: %w", next.Version, err))
	}
	return nil
}

func (s *Store) prepare(query string) (*C.sqlite3_stmt, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("sqlite store is closed")
	}
	cQuery := C.CString(query)
	defer C.free(unsafe.Pointer(cQuery))

	var stmt *C.sqlite3_stmt
	if rc := C.sqlite3_prepare_v2(s.db, cQuery, -1, &stmt, nil); rc != C.SQLITE_OK {
		return nil, fmt.Errorf("prepare sqlite statement: %s", s.sqliteError(rc))
	}
	return stmt, nil
}

func bindArgs(stmt *C.sqlite3_stmt, args []any) error {
	for index, arg := range args {
		position := C.int(index + 1)
		var rc C.int

		switch value := arg.(type) {
		case nil:
			rc = C.sqlite3_bind_null(stmt, position)
		case string:
			cValue := C.CString(value)
			rc = C.bind_text_transient(stmt, position, cValue, C.int(len(value)))
			C.free(unsafe.Pointer(cValue))
		case int:
			rc = C.sqlite3_bind_int64(stmt, position, C.sqlite3_int64(value))
		case int64:
			rc = C.sqlite3_bind_int64(stmt, position, C.sqlite3_int64(value))
		default:
			return fmt.Errorf("unsupported sqlite bind argument type %T", arg)
		}

		if rc != C.SQLITE_OK {
			return fmt.Errorf("bind sqlite argument %d: code %d", index+1, int(rc))
		}
	}
	return nil
}

func (s *Store) sqliteError(rc C.int) string {
	if s == nil || s.db == nil {
		return fmt.Sprintf("sqlite error code %d", int(rc))
	}
	return C.GoString(C.sqlite3_errmsg(s.db))
}

func sqliteOpenError(db *C.sqlite3, rc C.int) string {
	if db == nil {
		return fmt.Sprintf("sqlite error code %d", int(rc))
	}
	return C.GoString(C.sqlite3_errmsg(db))
}
