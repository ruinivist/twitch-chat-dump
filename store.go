package main

import (
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

func openDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	var mode string
	if err := db.QueryRow("PRAGMA journal_mode = WAL").Scan(&mode); err != nil {
		db.Close()
		return nil, err
	}
	if mode != "wal" {
		db.Close()
		return nil, fmt.Errorf("expected a SQLite file with WAL, got journal mode %q", mode)
	}
	_, err = db.Exec(`
		PRAGMA synchronous = NORMAL;
		PRAGMA busy_timeout = 5000;
		CREATE TABLE IF NOT EXISTS messages (
			msg_id TEXT PRIMARY KEY,
			ts_ms INTEGER NOT NULL,
			channel TEXT NOT NULL,
			user_id TEXT NOT NULL,
			username TEXT NOT NULL,
			text TEXT NOT NULL,
			reply_parent_msg_id TEXT,
			flags INTEGER NOT NULL DEFAULT 0
		) WITHOUT ROWID;
		CREATE INDEX IF NOT EXISTS idx_messages_channel_ts ON messages (channel, ts_ms);
	`)
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func writeMessages(db *sql.DB, in <-chan message, size int, interval time.Duration, stats *counters) error {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	batch := make([]message, 0, min(size, 10000))
	for {
		select {
		case m, ok := <-in:
			if !ok {
				if err := flush(db, batch, stats); err != nil {
					return err
				}
				var busy, pages, written int
				if err := db.QueryRow("PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &pages, &written); err != nil {
					return err
				}
				if busy != 0 {
					return fmt.Errorf("WAL checkpoint busy: wrote %d of %d pages", written, pages)
				}
				return nil
			}
			batch = append(batch, m)
			if len(batch) < size {
				continue
			}
		case <-tick.C:
		}
		if err := flush(db, batch, stats); err != nil {
			return err
		}
		clear(batch)
		batch = batch[:0]
	}
}

func flush(db *sql.DB, batch []message, stats *counters) error {
	if len(batch) == 0 {
		return nil
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare(`INSERT OR IGNORE INTO messages
		(msg_id, ts_ms, channel, user_id, username, text, reply_parent_msg_id, flags)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	var saved int64
	for _, m := range batch {
		result, err := stmt.Exec(m.id, m.ts, m.channel, m.userID, m.username, m.text, m.parent, m.flags)
		if err != nil {
			return fmt.Errorf("insert message: %w", err)
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		saved += n
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	stats.saved.Add(saved)
	return nil
}
