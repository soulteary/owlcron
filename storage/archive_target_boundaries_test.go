package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type archiveBoundaryStorage struct {
	*FilesystemStorage
	failedGet string
	failedPut string
}

var errArchiveTarget = errors.New("archive metadata unavailable")

func (s archiveBoundaryStorage) Get(ctx context.Context, key string) ([]byte, error) {
	if key == s.failedGet {
		return nil, errArchiveTarget
	}
	return s.FilesystemStorage.Get(ctx, key)
}

func (s archiveBoundaryStorage) Put(ctx context.Context, key string, data []byte) error {
	if key == s.failedPut {
		return errArchiveTarget
	}
	return s.FilesystemStorage.Put(ctx, key, data)
}

func TestArchiveRestoreCannotPublishWhenTargetInventoryIsUnverifiable(t *testing.T) {
	ctx := t.Context()
	source := newSplitBackupFixture(t, true)
	archive := exportSplitFixture(t, source)
	target := newSplitBackupFixture(t, false)
	if err := target.meta.Put(ctx, "external", []byte("retained")); err != nil {
		t.Fatal(err)
	}
	adapter := archiveBoundaryStorage{FilesystemStorage: target.meta, failedGet: "external"}
	if _, err := ImportSplitFrom(ctx, adapter, target.registry, bytes.NewReader(archive), SplitBackupOptions{Offline: true}); !errors.Is(err, errArchiveTarget) {
		t.Fatalf("unreadable target inventory reported %v", err)
	}
	if _, err := target.meta.Get(ctx, StorageLayoutKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unverifiable target allocated a restore namespace: %v", err)
	}
	if data, err := target.meta.Get(ctx, "external"); err != nil || string(data) != "retained" {
		t.Fatalf("failed target preflight changed existing data: %q, %v", data, err)
	}
}

func TestArchiveRestoreKeepsLayoutInactiveWhenVerifiedMetadataCannotBeWritten(t *testing.T) {
	ctx := t.Context()
	source := newSplitBackupFixture(t, true)
	if err := source.meta.Put(ctx, "settings", []byte("archive metadata")); err != nil {
		t.Fatal(err)
	}
	archive := exportSplitFixture(t, source)
	target := newSplitBackupFixture(t, false)
	adapter := archiveBoundaryStorage{FilesystemStorage: target.meta, failedPut: "settings"}
	stage := t.TempDir()
	if _, err := ImportSplitFrom(ctx, adapter, target.registry, bytes.NewReader(archive), SplitBackupOptions{Offline: true, TempDir: stage}); !errors.Is(err, errArchiveTarget) {
		t.Fatalf("rejected target write reported %v", err)
	}
	if layout, err := LoadStorageLayout(ctx, target.meta); err != nil || layout.Phase != "restoring" {
		t.Fatalf("failed metadata write published layout %+v, %v", layout, err)
	}
	if _, err := target.meta.Get(ctx, "settings"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed metadata write became visible: %v", err)
	}
	if files, err := os.ReadDir(stage); err != nil || len(files) != 0 {
		t.Fatalf("staging files leaked after failed restore: %v, %v", files, err)
	}
}

func TestArchiveWalkRejectsInvalidFilesystemInventoryWithoutVisitingIt(t *testing.T) {
	for _, tt := range []struct {
		name string
		add  func(*testing.T, string)
		want string
	}{
		{"invalid key", writeInvalidArchiveRecord, "invalid storage key"},
		{"excessive depth", createDeepArchiveInventory, "metadata directory nesting exceeds limit"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := newTransactionFixture(t)
			tt.add(t, store.baseDir)
			err := walkBackupKeys(t.Context(), store, func(key string) error {
				t.Errorf("archive visited unsupported record %q", key)
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("unsupported backup inventory returned %v", err)
			}
		})
	}
}

func writeInvalidArchiveRecord(t *testing.T, root string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(root, `invalid\key.json`), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
}

func createDeepArchiveInventory(t *testing.T, root string) {
	t.Helper()
	path := filepath.Join(root, strings.Repeat("x/", 65))
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
}

func TestArchiveVerificationConfirmsLiveV1ContentAndDetectsMissingChunk(t *testing.T) {
	ctx := t.Context()
	f := newSplitBackupFixture(t, true)
	const id = "old"
	raw := []byte("legacy v1 archive")
	if _, err := JobLogAppend(ctx, f.meta, id, 0, raw, true, JobLogAbsoluteMax); err != nil {
		t.Fatal(err)
	}
	result, err := VerifySplitStorage(ctx, f.meta, f.registry)
	if err != nil || result.Logs != 1 || result.Bytes != int64(len(raw)) {
		t.Fatalf("verified v1 log = %+v, %v", result, err)
	}
	chunks, err := f.meta.ListKeysPrefix(ctx, "job_log_chunks/")
	if err != nil || len(chunks) != 1 {
		t.Fatalf("v1 log chunk inventory = %v, %v", chunks, err)
	}
	if err := f.meta.Delete(ctx, chunks[0]); err != nil {
		t.Fatal(err)
	}
	result, err = VerifySplitStorage(ctx, f.meta, f.registry)
	if err == nil || !strings.Contains(err.Error(), "invalid v1 log "+id) || result.Logs != 0 {
		t.Fatalf("incomplete v1 log = %+v, %v", result, err)
	}
}
