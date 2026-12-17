package ivm

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver "sqlite"
)

// Store persists what an engine needs to rebuild itself: the current row for each source
// key, the stream offset and the module registry. Views aren't stored. They're rebuilt from
// the rows on start. An engine only calls its Store from the engine goroutine.
type Store interface {
	// Open prepares the store for these sources.
	Open(ctx context.Context, sources []string) error
	// Offset returns the last committed offset, or "" if none.
	Offset(ctx context.Context) (string, error)
	// Rows calls fn for every stored row of a source; key is the key's string form.
	Rows(ctx context.Context, source string, fn func(key string, row []byte) error) error
	// Commit durably applies one batch: the row changes and the new offset, atomically.
	Commit(ctx context.Context, offset string, changes []StoredChange) error
	// Modules returns the module registry in registration order.
	Modules(ctx context.Context) ([]ModuleRecord, error)
	// PutModule adds or replaces a module record.
	PutModule(ctx context.Context, rec ModuleRecord) error
	// DeleteModule removes a module record.
	DeleteModule(ctx context.Context, id string) error
	Close() error
}

// StoredChange is a source change as a [Store] persists it. Row is nil for deletes.
type StoredChange struct {
	Source string
	Key    string
	Row    []byte
}

// ModuleRecord is a registered module as a [Store] persists it. It includes every file the
// module loaded, so a restart rebuilds exactly the code that was registered.
type ModuleRecord struct {
	ID         string            `json:"id"`
	Entry      string            `json:"entry"`
	TypeScript bool              `json:"typescript,omitempty"`
	Files      map[string]string `json:"files"`
}

// SQLiteStore returns a [Store] backed by the SQLite database at path, using the pure-Go
// modernc.org/sqlite driver. It runs in WAL mode with synchronous=NORMAL, so a committed
// batch survives a process crash and an OS crash can only lose the last few batches.
//
// It creates a table per source (source_<name>), sync_state for the offset and modules for
// the registry.
func SQLiteStore(path string) Store { return &sqliteStore{path: path} }

type sqliteStore struct {
	path string
	db   *sql.DB
	mu   sync.Mutex
}

const syncStream = "ivm"

func (s *sqliteStore) Open(ctx context.Context, sources []string) error {
	q := url.Values{}
	for _, p := range []string{"journal_mode(WAL)", "synchronous(NORMAL)", "busy_timeout(5000)", "foreign_keys(ON)"} {
		q.Add("_pragma", p)
	}
	db, err := sql.Open("sqlite", "file:"+s.path+"?"+q.Encode())
	if err != nil {
		return err
	}
	// Writes are serialized anyway, and a single connection keeps things simple.
	db.SetMaxOpenConns(1)
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS sync_state (stream TEXT PRIMARY KEY, "offset" TEXT NOT NULL) WITHOUT ROWID`,
		`CREATE TABLE IF NOT EXISTS modules (id TEXT PRIMARY KEY, seq INTEGER NOT NULL, entry TEXT NOT NULL,
			typescript INTEGER NOT NULL, files TEXT NOT NULL, updated_at TEXT NOT NULL)`,
	}
	for _, src := range sources {
		stmts = append(stmts, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (key TEXT PRIMARY KEY, row TEXT NOT NULL) WITHOUT ROWID`, sourceTable(src)))
	}
	for _, st := range stmts {
		if _, err := db.ExecContext(ctx, st); err != nil {
			db.Close()
			return fmt.Errorf("ivm: sqlite store: %w", err)
		}
	}
	s.db = db
	return nil
}

// sourceTable quotes the table of a source; names are validated by New.
func sourceTable(src string) string { return `"source_` + src + `"` }

func (s *sqliteStore) Offset(ctx context.Context) (string, error) {
	var off string
	err := s.db.QueryRowContext(ctx, `SELECT "offset" FROM sync_state WHERE stream = ?`, syncStream).Scan(&off)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return off, err
}

func (s *sqliteStore) Rows(ctx context.Context, source string, fn func(key string, row []byte) error) error {
	rows, err := s.db.QueryContext(ctx, `SELECT key, row FROM `+sourceTable(source))
	if err != nil {
		return err
	}
	defer rows.Close()
	var key string
	var row []byte
	for rows.Next() {
		if err := rows.Scan(&key, &row); err != nil {
			return err
		}
		if err := fn(key, row); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *sqliteStore) Commit(ctx context.Context, offset string, changes []StoredChange) (err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			tx.Rollback()
		}
	}()
	type pair struct{ up, del *sql.Stmt }
	stmts := map[string]pair{}
	defer func() {
		for _, p := range stmts {
			p.up.Close()
			p.del.Close()
		}
	}()
	for _, c := range changes {
		p, ok := stmts[c.Source]
		if !ok {
			t := sourceTable(c.Source)
			if p.up, err = tx.PrepareContext(ctx, `INSERT INTO `+t+` (key, row) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET row = excluded.row`); err != nil {
				return err
			}
			if p.del, err = tx.PrepareContext(ctx, `DELETE FROM `+t+` WHERE key = ?`); err != nil {
				p.up.Close()
				return err
			}
			stmts[c.Source] = p
		}
		if c.Row == nil {
			_, err = p.del.ExecContext(ctx, c.Key)
		} else {
			_, err = p.up.ExecContext(ctx, c.Key, string(c.Row))
		}
		if err != nil {
			return err
		}
	}
	if offset != "" {
		if _, err = tx.ExecContext(ctx, `INSERT INTO sync_state (stream, "offset") VALUES (?, ?) ON CONFLICT (stream) DO UPDATE SET "offset" = excluded."offset"`, syncStream, offset); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *sqliteStore) Modules(ctx context.Context) ([]ModuleRecord, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, entry, typescript, files FROM modules ORDER BY seq`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ModuleRecord
	for rows.Next() {
		var rec ModuleRecord
		var files string
		if err := rows.Scan(&rec.ID, &rec.Entry, &rec.TypeScript, &files); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(files), &rec.Files); err != nil {
			return nil, fmt.Errorf("ivm: module %s: stored files: %w", rec.ID, err)
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// PutModule keeps a replaced module in its original position in the registration order.
func (s *sqliteStore) PutModule(ctx context.Context, rec ModuleRecord) error {
	files, err := json.Marshal(rec.Files)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO modules (id, seq, entry, typescript, files, updated_at)
		VALUES (?, (SELECT COALESCE(MAX(seq), 0) + 1 FROM modules), ?, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET entry = excluded.entry, typescript = excluded.typescript,
			files = excluded.files, updated_at = excluded.updated_at`,
		rec.ID, rec.Entry, rec.TypeScript, string(files), time.Now().UTC().Format(time.RFC3339Nano))
	return err
}

func (s *sqliteStore) DeleteModule(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM modules WHERE id = ?`, id)
	return err
}

func (s *sqliteStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}
