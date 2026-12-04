package storage

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestSplitMigrationRejectsSourceLayoutsAndExpiringV1References(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name string
		fill func(*testing.T, *splitBackupFixture)
		want string
	}{
		{"existing v2 layout", func(t *testing.T, f *splitBackupFixture) {
			if _, err := InitializeStorageLayout(t.Context(), f.meta, f.registry, "ready"); err != nil {
				t.Fatal(err)
			}
		}, "split-to-split moves"},
		{"manifest expires", func(t *testing.T, f *splitBackupFixture) {
			expiringMigrationV1Record(t, f, JobLogManifestKey("same"))
		}, "permanent log manifests"},
		{"chunk expires", func(t *testing.T, f *splitBackupFixture) {
			key := jobLogPrefix("same") + strings.Repeat("0", 20)
			expiringMigrationV1Record(t, f, key)
		}, "expiring v1 chunks permanent"},
		{"unsupported manifest", func(t *testing.T, f *splitBackupFixture) {
			if err := f.meta.Put(t.Context(), JobLogManifestKey("same"), []byte(`{"format":999}`)); err != nil {
				t.Fatal(err)
			}
		}, "split storage requires a complete split backup"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := newSplitBackupFixture(t, false)
			tc.fill(t, source)
			target := newSplitBackupFixture(t, false)
			_, err := MigrateLegacyToSplit(ctx, source.meta, target.meta, target.registry, SplitMigrationOptions{Offline: true})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("unsafe copy was accepted: %v, want %q", err, tc.want)
			}
			if _, err := LoadStorageLayout(ctx, target.meta); !errors.Is(err, ErrNotFound) {
				t.Fatalf("invalid source claimed target layout: %v", err)
			}
		})
	}
}

func expiringMigrationV1Record(t *testing.T, s *splitBackupFixture, key string) {
	t.Helper()
	ctx := t.Context()
	if _, err := JobLogAppend(ctx, s.meta, "same", 0, []byte("version one"), true, 100); err != nil {
		t.Fatal(err)
	}
	if err := s.meta.Expire(ctx, key, time.Now().Add(time.Hour).Unix()); err != nil {
		t.Fatal(err)
	}
}

type migrationSnapshotPublicationFault struct {
	*FilesystemStorage
	armed bool
}

func (s *migrationSnapshotPublicationFault) Update(ctx context.Context, key string, transform func([]byte) ([]byte, error)) error {
	return s.FilesystemStorage.Update(ctx, key, func(raw []byte) ([]byte, error) {
		next, err := transform(raw)
		if err != nil || key != splitMigrationKey || !s.armed {
			return next, err
		}
		var state splitMigrationState
		if err := json.Unmarshal(next, &state); err != nil {
			return nil, err
		}
		if state.SnapshotComplete && !state.Complete {
			s.armed = false
			return nil, errMigrationBackend
		}
		return next, nil
	})
}

func TestSplitMigrationReusesVerifiedSnapshotAfterCheckpointWriteFails(t *testing.T) {
	ctx := t.Context()
	source := newTransactionFixture(t)
	if err := source.Put(ctx, "jobs:one", []byte(`{"complete":true}`)); err != nil {
		t.Fatal(err)
	}
	target := newSplitBackupFixture(t, false)
	store := &migrationSnapshotPublicationFault{FilesystemStorage: target.meta, armed: true}
	if _, err := MigrateLegacyToSplit(ctx, source, store, target.registry, SplitMigrationOptions{Offline: true}); !errors.Is(err, errMigrationBackend) {
		t.Fatalf("checkpoint write outage was hidden: %v", err)
	}
	layout, err := LoadStorageLayout(ctx, store)
	if err != nil || layout.Phase != "migrating" {
		t.Fatalf("checkpoint write failure made it ready: %+v, %v", layout, err)
	}
	if _, err := store.Get(ctx, sourceSnapshotKey("jobs:one")); err != nil {
		t.Fatalf("completed snapshot was not preserved: %v", err)
	}
	result, err := MigrateLegacyToSplit(ctx, source, store, target.registry, SplitMigrationOptions{Offline: true, Resume: true})
	if err != nil || result.Namespace != layout.NamespaceID || result.Records != 1 {
		t.Fatalf("complete snapshot could not be resumed: %+v, %v", result, err)
	}
}

func TestSplitMigrationResumesPendingUploadAndSealsEmptyLog(t *testing.T) {
	ctx := t.Context()
	source := newTransactionFixture(t)
	for key, data := range map[string]string{
		"job_logs:sample": "must survive failed copy",
		"jobs:sample":     `{"complete":true}`,
		"job_logs:empty":  "",
		"jobs:empty":      `{"complete":true}`,
	} {
		if err := source.Put(ctx, key, []byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	target := newSplitBackupFixture(t, false)
	store := target.registry.stores["logs"]
	target.registry.stores["logs"] = splitRestoreBlobFault{store, "before upload"}
	defer func() { target.registry.stores["logs"] = store }()
	if _, err := MigrateLegacyToSplit(ctx, source, target.meta, target.registry, SplitMigrationOptions{Offline: true}); !errors.Is(err, errSplitArchiveIO) {
		t.Fatalf("pre-upload failure was not reported: %v", err)
	}
	layout, err := LoadStorageLayout(ctx, target.meta)
	if err != nil || layout.Phase != "migrating" {
		t.Fatalf("failed copy published layout: %+v, %v", layout, err)
	}
	manifest := v2Root(t, target.meta, "sample")
	if manifest.Pending == nil || manifest.Offset != 0 {
		t.Fatalf("failed copy advanced log: %+v", manifest)
	}
	target.registry.stores["logs"] = store
	result, err := MigrateLegacyToSplit(ctx, source, target.meta, target.registry, SplitMigrationOptions{Offline: true, Resume: true})
	if err != nil || result.Namespace != layout.NamespaceID || result.Logs != 2 {
		t.Fatalf("resumed migration lost logs: %+v, %v", result, err)
	}
	assertRestoredSample(t, target, []byte("must survive failed copy"))
	if root := v2Root(t, target.meta, "empty"); root.Offset != 0 || !root.Final {
		t.Fatalf("empty log did not seal: %+v", root)
	}
}
