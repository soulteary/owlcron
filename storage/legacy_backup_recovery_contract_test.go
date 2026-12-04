package storage

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

type legacyImportTestStore struct {
	*FilesystemStorage
	mode        string
	writes      []string
	expirations []string
	rolledBack  bool
}

func (s *legacyImportTestStore) BeginTransaction(ctx context.Context) (Transaction, error) {
	switch s.mode {
	case "remote", "remote write", "remote expiry":
		return nil, ErrUnsupported
	case "begin failure":
		return nil, errSplitArchiveIO
	}
	tx, err := s.FilesystemStorage.BeginTransaction(ctx)
	if err != nil {
		return nil, err
	}
	return legacyImportTestTransaction{Transaction: tx, owner: s}, nil
}

func (s *legacyImportTestStore) Put(ctx context.Context, key string, data []byte) error {
	s.writes = append(s.writes, key)
	if s.mode == "remote write" && key == "jobs:one" {
		return errSplitArchiveIO
	}
	return s.FilesystemStorage.Put(ctx, key, data)
}

func (s *legacyImportTestStore) Expire(ctx context.Context, key string, expiry int64) error {
	s.expirations = append(s.expirations, key)
	if s.mode == "remote expiry" {
		return errSplitArchiveIO
	}
	return s.FilesystemStorage.Expire(ctx, key, expiry)
}

type legacyImportTestTransaction struct {
	Transaction
	owner *legacyImportTestStore
}

func (tx legacyImportTestTransaction) Put(key string, data []byte) error {
	if tx.owner.mode == "transaction write" && key == "jobs" {
		return errSplitArchiveIO
	}
	return tx.Transaction.Put(key, data)
}

func (tx legacyImportTestTransaction) Commit() error {
	if tx.owner.mode == "commit failure" {
		return errSplitArchiveIO
	}
	return tx.Transaction.Commit()
}

func (tx legacyImportTestTransaction) Rollback() error {
	tx.owner.rolledBack = true
	return tx.Transaction.Rollback()
}

func newLegacyRestoreFixture() *Backup {
	return &Backup{Format: "owlcron-storage-v1", Records: map[string]BackupEntry{
		"jobs":     {Data: []byte(`[{"id":"one"}]`)},
		"jobs:one": {Data: []byte(`{"id":"one","complete":true}`), Expires: time.Now().Add(time.Hour).Unix()},
	}}
}

func TestLegacyBackupImportOrdersRemoteWritesBeforeExpiration(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		mode    string
		writes  []string
		expires []string
		want    error
	}{
		{"remote", []string{"jobs:one", "jobs"}, []string{"jobs:one"}, nil},
		{"remote write", []string{"jobs:one"}, nil, errSplitArchiveIO},
		{"remote expiry", []string{"jobs:one", "jobs"}, []string{"jobs:one"}, errSplitArchiveIO},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			store := &legacyImportTestStore{FilesystemStorage: newTransactionFixture(t), mode: tc.mode}
			err := Import(ctx, store, newLegacyRestoreFixture())
			if !errors.Is(err, tc.want) || !reflect.DeepEqual(store.writes, tc.writes) || !reflect.DeepEqual(store.expirations, tc.expires) {
				t.Fatalf("restore writes=%v expires=%v err=%v", store.writes, store.expirations, err)
			}
			if tc.mode == "remote write" {
				if _, err := store.Get(ctx, "jobs"); !errors.Is(err, ErrNotFound) {
					t.Fatalf("failed canonical write published its index: %v", err)
				}
			}
		})
	}
}

func TestLegacyBackupImportDoesNotExposeFailedTransactionWrites(t *testing.T) {
	for _, mode := range []string{"begin failure", "transaction write", "commit failure"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			store := &legacyImportTestStore{FilesystemStorage: newTransactionFixture(t), mode: mode}
			if err := Import(ctx, store, newLegacyRestoreFixture()); !errors.Is(err, errSplitArchiveIO) {
				t.Fatalf("failed transaction was accepted: %v", err)
			}
			if store.rolledBack != (mode == "transaction write") || len(store.expirations) > 0 {
				t.Fatalf("transaction failed incorrectly: rollback=%v, expirations=%v", store.rolledBack, store.expirations)
			}
			for _, key := range []string{"jobs", "jobs:one"} {
				if _, err := store.Get(ctx, key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("failed transaction published %s: %v", key, err)
				}
			}
		})
	}
}

type legacyBackupOutputFault struct {
	output bytes.Buffer
	match  func(string) bool
}

func (w *legacyBackupOutputFault) Write(data []byte) (int, error) {
	if w.match(string(data)) {
		return 0, errSplitArchiveIO
	}
	return w.output.Write(data)
}

func TestLegacyBackupStreamStopsAtFailedOutputAndReportsCount(t *testing.T) {
	source := newTransactionFixture(t)
	for _, key := range []string{"jobs:one", "jobs:two"} {
		if err := source.Put(t.Context(), key, []byte("archived job")); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name  string
		match func(string) bool
		count int
	}{
		{"header", func(s string) bool { return strings.HasPrefix(s, `{"format"`) }, 0},
		{"record name", func(s string) bool { return s == `"jobs:one":` }, 0},
		{"separator", func(s string) bool { return s == "," }, 1},
		{"trailer", func(s string) bool { return s == "}}\n" }, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writer := &legacyBackupOutputFault{match: tc.match}
			count, err := ExportTo(t.Context(), source, writer)
			if !errors.Is(err, errSplitArchiveIO) || count != tc.count || strings.HasSuffix(writer.output.String(), "}}\n") {
				t.Fatalf("incomplete stream = %q, count=%d, err=%v", writer.output.String(), count, err)
			}
		})
	}
}

func TestLegacyBackupRefusesUnreadableSourceAndInvalidRestore(t *testing.T) {
	ctx := t.Context()
	if err := Import(ctx, newTransactionFixture(t), &Backup{Format: "unknown"}); err == nil {
		t.Fatal("unsupported format accepted")
	}
	source := newTransactionFixture(t)
	withoutKeyLister := struct{ Storage }{source}
	if _, err := Export(ctx, withoutKeyLister); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("without an inventory returned a usable archive: %v", err)
	}
	if err := source.Put(ctx, "global/state", []byte("{")); err != nil {
		t.Fatal(err)
	}
	if archive, err := Export(ctx, source); err == nil || archive != nil || !strings.Contains(err.Error(), "decode backup state") {
		t.Fatalf("unreadable source state returned a usable archive: %+v, %v", archive, err)
	}
	archive := newLegacyRestoreFixture()
	archive.Records["global/state"] = BackupEntry{Data: []byte("{")}
	target := newTransactionFixture(t)
	if err := Import(ctx, target, archive); err == nil || !strings.Contains(err.Error(), "decode backup state") {
		t.Fatalf("malformed record accepted: %v", err)
	}
	if _, err := target.Get(ctx, "jobs"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("restore wrote before validating the archive: %v", err)
	}
}
