package main

import (
	"path/filepath"
	"testing"
	"time"
)

func TestRejectNonPersistentDatabase(t *testing.T) {
	if db, err := openDB(":memory:"); err == nil {
		db.Close()
		t.Fatal("accepted in-memory database")
	}
}

func TestWriteMessages(t *testing.T) {
	for _, mode := range []string{"size", "timer"} {
		t.Run(mode, func(t *testing.T) {
			db, err := openDB(filepath.Join(t.TempDir(), "chat.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			size, interval := 2, time.Hour
			if mode == "timer" {
				size, interval = 500, 10*time.Millisecond
			}
			in := make(chan message, 3)
			var stats counters
			done := make(chan error, 1)
			go func() { done <- writeMessages(db, in, size, interval, &stats) }()
			in <- message{id: "a", text: "original"}
			in <- message{id: "a", text: "duplicate"}
			deadline := time.Now().Add(3 * time.Second)
			for stats.saved.Load() == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if stats.saved.Load() != 1 {
				t.Error("expected one committed row before shutdown")
			}
			parent := "a"
			in <- message{id: "b", parent: &parent, flags: action}
			close(in)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			var count int
			err = db.QueryRow(`SELECT count(*) FROM messages WHERE
				(msg_id='a' AND text='original' AND reply_parent_msg_id IS NULL) OR
				(msg_id='b' AND reply_parent_msg_id='a' AND flags=32)`).Scan(&count)
			if err != nil || count != 2 || stats.saved.Load() != 2 {
				t.Fatal(count, stats.saved.Load(), err)
			}
		})
	}
}

func TestFailedBatchRollsBack(t *testing.T) {
	db, err := openDB(filepath.Join(t.TempDir(), "chat.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TRIGGER fail BEFORE INSERT ON messages WHEN NEW.msg_id='b'
		BEGIN SELECT RAISE(ABORT, 'failed'); END`); err != nil {
		t.Fatal(err)
	}
	var stats counters
	if err := flush(db, []message{{id: "a"}, {id: "b"}}, &stats); err == nil {
		t.Fatal("expected failure")
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM messages").Scan(&count); err != nil || count != 0 || stats.saved.Load() != 0 {
		t.Fatal(count, stats.saved.Load(), err)
	}
}
