package storage

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestHistoryPageRejectsMalformedIndexAndMismatchedCanonicalRecord(t *testing.T) {
	for _, tt := range []struct{ key, canonical, reason string }{
		{historyPrefix + "unexpected!", "", "invalid history key"},
		{historyKey("scheduled"), `{"id":"different","complete":true}`, "history canonical job id mismatch"},
	} {
		t.Run(tt.reason, func(t *testing.T) {
			ctx := t.Context()
			store := historyStore(t)
			if err := store.Put(ctx, tt.key, []byte("{}")); err != nil {
				t.Fatal(err)
			}
			if tt.canonical != "" {
				if err := store.Put(ctx, "jobs:scheduled", []byte(tt.canonical)); err != nil {
					t.Fatal(err)
				}
			}
			rows, next, err := HistoryPage(ctx, store, "", 10)
			if err == nil || !strings.Contains(err.Error(), tt.reason) || len(rows) != 0 || next != "" {
				t.Fatalf("inconsistent history returned %+v, cursor %q, %v", rows, next, err)
			}
			if raw, err := store.Get(ctx, tt.key); err != nil || string(raw) != "{}" {
				t.Fatalf("failed history read destroyed its index entry: %q, %v", raw, err)
			}
		})
	}
}

var errHistoryBoundary = errors.New("history metadata unavailable")

type historyBoundaryStore struct {
	*FilesystemStorage
	inventoryUnavailable bool
	readsUntilFailure    int
}

func (s *historyBoundaryStore) ListKeysPrefix(ctx context.Context, prefix string) ([]string, error) {
	if s.inventoryUnavailable {
		return nil, errHistoryBoundary
	}
	return s.FilesystemStorage.ListKeysPrefix(ctx, prefix)
}

func (s *historyBoundaryStore) Exists(ctx context.Context, key string) (bool, error) {
	if key == "deleted_jobs:scheduled" && s.readsUntilFailure > 0 {
		s.readsUntilFailure--
		if s.readsUntilFailure == 0 {
			return false, errHistoryBoundary
		}
	}
	return s.FilesystemStorage.Exists(ctx, key)
}

func TestHistoryUpsertRechecksDeletionAndRetriesAfterInterruptedMetadataRead(t *testing.T) {
	ctx := t.Context()
	underlying := historyStore(t)
	job := &types.Job{ID: "scheduled", Complete: true}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := underlying.Put(ctx, "jobs:scheduled", raw); err != nil {
		t.Fatal(err)
	}
	for _, at := range []int{1, 2} {
		s := &historyBoundaryStore{FilesystemStorage: underlying, readsUntilFailure: at}
		if err := HistoryUpsert(ctx, s, job); !errors.Is(err, errHistoryBoundary) {
			t.Fatalf("deletion check %d: %v", at, err)
		}
		if got, err := underlying.Get(ctx, "jobs:scheduled"); err != nil || string(got) != string(raw) {
			t.Fatalf("failed metadata read changed the canonical job: %q, %v", got, err)
		}
	}
	if err := HistoryUpsert(ctx, underlying, job); err != nil {
		t.Fatal(err)
	}
	if history, err := HistoryJobs(ctx, underlying); err != nil || len(history) != 1 || history[0].ID != job.ID {
		t.Fatalf("update retry did not yield one record: %+v, %v", history, err)
	}
	s := &historyBoundaryStore{FilesystemStorage: underlying, readsUntilFailure: 1}
	if data, _, err := HistoryPage(ctx, s, "", 1); !errors.Is(err, errHistoryBoundary) || len(data) != 0 {
		t.Fatalf("history exposed record behind unreadable deletion marker: %+v, %v", data, err)
	}
}

func TestHistoryMigrationPreservesLegacyIndexOnInventoryOrDecodeFailure(t *testing.T) {
	store := historyStore(t)
	ctx := t.Context()
	invalid := `["unreadable legacy completion"]`
	if err := store.Put(ctx, "logs/completed", []byte(invalid)); err != nil {
		t.Fatal(err)
	}
	s := &historyBoundaryStore{FilesystemStorage: store, inventoryUnavailable: true}
	if err := HistoryMigrate(ctx, s); !errors.Is(err, errHistoryBoundary) {
		t.Fatalf("migration hid inventory failure: %v", err)
	}
	if rows, err := HistoryJobs(ctx, s); !errors.Is(err, errHistoryBoundary) || len(rows) != 0 {
		t.Fatalf("unreadable inventory returned history: %+v, %v", rows, err)
	}
	if err := HistoryMigrate(ctx, store); err == nil || !strings.Contains(err.Error(), "cannot unmarshal string") {
		t.Fatalf("migration accepted malformed completion index: %v", err)
	}
	if got, err := store.Get(ctx, "logs/completed"); err != nil || string(got) != invalid {
		t.Fatalf("failed migration removed its source index: %q, %v", got, err)
	}
}

func TestFilesystemTransactionRejectsInvalidKeysWithoutLosingOtherOperations(t *testing.T) {
	ctx := t.Context()
	store := newTransactionFixture(t)
	tx, err := store.BeginTransaction(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const invalid = "records//unknown"
	if err := tx.Put(invalid, []byte("discard")); err == nil || !strings.Contains(err.Error(), "invalid storage key") {
		t.Fatalf("invalid key accepted for write: %v", err)
	}
	if err := tx.Delete(invalid); err == nil || !strings.Contains(err.Error(), "invalid storage key") {
		t.Fatalf("invalid key accepted for deletion: %v", err)
	}
	if err := tx.Put("records/known", []byte("accepted")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got, err := store.Get(ctx, "records/known"); err != nil || string(got) != "accepted" {
		t.Fatalf("valid input could not commit after earlier rejection: %q, %v", got, err)
	}
}

func TestFilesystemReopenKeepsAnUnreadableRecoveryJournalForDiagnosis(t *testing.T) {
	for _, tt := range []struct {
		name, data, reason string
		directory          bool
	}{
		{"invalid journal", "{", "invalid transaction journal", false},
		{"unknown operation", `[{"op":"unknown","key":"record"}]`, "invalid transaction operation", false},
		{"directory at journal path", "", "", true},
		{"blocked record directory", `[{"op":"put","key":"record","data":"YWJj"}]`, "storage record path is a directory", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			journal := filepath.Join(root, ".transaction.json")
			if tt.directory {
				if err := os.Mkdir(journal, 0700); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(journal, []byte(tt.data), 0600); err != nil {
				t.Fatal(err)
			}
			if tt.name == "blocked record directory" {
				if err := os.Mkdir(filepath.Join(root, "record.json"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := NewFilesystemStorage(&StorageConfig{BaseDir: root}); err == nil || !strings.Contains(err.Error(), tt.reason) {
				t.Fatalf("unrecoverable journal reported %v", err)
			}
			assertRetainedTransactionJournal(t, journal, tt.directory, tt.data)
		})
	}
}

func assertRetainedTransactionJournal(t *testing.T, journal string, directory bool, expected string) {
	t.Helper()
	if directory {
		if info, err := os.Stat(journal); err != nil || !info.IsDir() {
			t.Fatalf("failed replay removed the occupied journal path: %v, %v", info, err)
		}
		return
	}
	if got, err := os.ReadFile(journal); err != nil || string(got) != expected {
		t.Fatalf("failed replay changed diagnostic journal: %q, %v", got, err)
	}
}
