package storage

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func newTransactionFixture(t *testing.T) *FilesystemStorage {
	t.Helper()
	fs, err := NewFilesystemStorage(&StorageConfig{BaseDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	return fs
}

func TestFilesystemTransactionReadsPendingChangesWithoutExposingThem(t *testing.T) {
	fs := newTransactionFixture(t)
	ctx := t.Context()
	if err := fs.Put(ctx, "event", []byte("previous")); err != nil {
		t.Fatal(err)
	}
	tx, err := fs.BeginTransaction(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if data, err := tx.Get("event"); err != nil || string(data) != "previous" {
		t.Fatalf("initial read: %q, %v", data, err)
	}
	if err := tx.Delete("event"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Get("event"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete not visible inside transaction: %v", err)
	}
	pending := []byte("updated")
	if err := tx.Put("event", pending); err != nil {
		t.Fatal(err)
	}
	pending[0] = 'X'
	got, err := tx.Get("event")
	if err != nil || string(got) != "updated" {
		t.Fatalf("latest pending value: %q, %v", got, err)
	}
	got[0] = 'X'
	if data, err := fs.Get(ctx, "event"); err != nil || string(data) != "previous" {
		t.Fatalf("uncommitted write escaped transaction: %q, %v", data, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if data, err := fs.Get(ctx, "event"); err != nil || string(data) != "updated" {
		t.Fatalf("commit lost the pending value: %q, %v", data, err)
	}
	assertClosedFilesystemTransaction(t, tx)
}

func assertClosedFilesystemTransaction(t *testing.T, tx Transaction) {
	t.Helper()
	_, readErr := tx.Get("event")
	for op, err := range map[string]error{
		"get": readErr, "put": tx.Put("event", nil), "delete": tx.Delete("event"),
		"commit": tx.Commit(), "rollback": tx.Rollback(),
	} {
		if err == nil || err.Error() != "transaction closed" {
			t.Errorf("%s on closed transaction: %v", op, err)
		}
	}
}

func TestFilesystemTransactionRejectsOverlappingRecordsBeforeCommit(t *testing.T) {
	fs := newTransactionFixture(t)
	tx, err := fs.BeginTransaction(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"tree", "tree.json/child"} {
		if err := tx.Put(key, []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err == nil || err.Error() != "transaction record overlaps a directory" {
		t.Fatalf("overlapping transaction: %v", err)
	}
	if _, err := os.Stat(filepath.Join(fs.baseDir, ".transaction.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid transaction published its journal: %v", err)
	}
	if _, err := fs.Get(t.Context(), "tree"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("invalid transaction published a key: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rejected transaction cannot be rolled back: %v", err)
	}
	assertClosedFilesystemTransaction(t, tx)
}

func TestFilesystemReopenReplaysDurableJournal(t *testing.T) {
	fs := newTransactionFixture(t)
	if err := fs.Put(t.Context(), "remove", []byte("old value")); err != nil {
		t.Fatal(err)
	}
	journal, err := json.Marshal([]operation{
		{Op: "put", Key: "add", Data: []byte("new value")},
		{Op: "delete", Key: "remove"},
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(fs.baseDir, ".transaction.json")
	if err := os.WriteFile(path, journal, 0600); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewFilesystemStorage(&StorageConfig{BaseDir: fs.baseDir})
	if err != nil {
		t.Fatal(err)
	}
	if data, err := reopened.Get(t.Context(), "add"); err != nil || string(data) != "new value" {
		t.Fatalf("journal put not replayed: %q, %v", data, err)
	}
	if _, err := reopened.Get(t.Context(), "remove"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("journal delete not replayed: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("replayed journal still exists: %v", err)
	}
}
