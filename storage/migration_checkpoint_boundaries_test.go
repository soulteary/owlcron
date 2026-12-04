package storage

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type migrationMetadataUpdateFailure struct {
	*FilesystemStorage
	key string
}

func (s migrationMetadataUpdateFailure) Update(ctx context.Context, key string, transform func([]byte) ([]byte, error)) error {
	if key == s.key {
		return errMigrationBackend
	}
	return s.FilesystemStorage.Update(ctx, key, transform)
}

func TestMigrationInitialCheckpointFailureCanResumeWithoutCopiedData(t *testing.T) {
	const key = "reviewed/example"
	source := newTransactionFixture(t)
	if err := source.Put(t.Context(), key, []byte("durable source")); err != nil {
		t.Fatal(err)
	}
	for _, before := range []bool{false, true} {
		name := "fresh target"
		if before {
			name = "target initialized by earlier attempt"
		}
		t.Run(name, func(t *testing.T) {
			target := newSplitBackupFixture(t, false)
			if before {
				if _, err := InitializeStorageLayout(t.Context(), target.meta, target.registry, "migrating"); err != nil {
					t.Fatal(err)
				}
			}
			unavailable := migrationMetadataUpdateFailure{FilesystemStorage: target.meta, key: splitMigrationKey}
			_, err := MigrateLegacyToSplit(t.Context(), source, unavailable, target.registry, SplitMigrationOptions{Offline: true, Resume: before})
			if !errors.Is(err, errMigrationBackend) {
				t.Fatalf("initial checkpoint write error = %v", err)
			}
			assertNoMigrationData(t, target.meta, key)
			beforeRetry, err := LoadStorageLayout(t.Context(), target.meta)
			if err != nil || beforeRetry.Phase != "migrating" {
				t.Fatalf("failed checkpoint published a ready target: %+v, %v", beforeRetry, err)
			}
			result, err := MigrateLegacyToSplit(t.Context(), source, target.meta, target.registry, SplitMigrationOptions{Offline: true, Resume: true})
			if err != nil || result.Namespace != beforeRetry.NamespaceID || result.Records != 1 {
				t.Fatalf("failed checkpoint did not resume: %+v, %v", result, err)
			}
			if data, err := target.meta.Get(t.Context(), key); err != nil || string(data) != "durable source" {
				t.Fatalf("resumed migration lost source data: %q, %v", data, err)
			}
		})
	}
}

func TestMigrationReportsUnavailableCheckpointBeforeStartingResume(t *testing.T) {
	source := newTransactionFixture(t)
	target := newSplitBackupFixture(t, false)
	unavailable := migrationMetadataFault{FilesystemStorage: target.meta, readKey: splitMigrationKey}
	_, err := MigrateLegacyToSplit(t.Context(), source, unavailable, target.registry, SplitMigrationOptions{Offline: true, Resume: true})
	if !errors.Is(err, errMigrationBackend) || !strings.Contains(err.Error(), "no migration checkpoint") {
		t.Fatalf("checkpoint read failure = %v", err)
	}
	if _, err := LoadStorageLayout(t.Context(), target.meta); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unavailable checkpoint claimed the namespace: %v", err)
	}
}

func TestMigrationCannotInitializeTargetWhenLayoutWriteFails(t *testing.T) {
	const key = "reviewed/example"
	source := newTransactionFixture(t)
	if err := source.Put(t.Context(), key, []byte("durable source")); err != nil {
		t.Fatal(err)
	}
	target := newSplitBackupFixture(t, false)
	unavailable := migrationMetadataUpdateFailure{FilesystemStorage: target.meta, key: StorageLayoutKey}
	for _, resume := range []bool{false, true} {
		_, err := MigrateLegacyToSplit(t.Context(), source, unavailable, target.registry, SplitMigrationOptions{Offline: true, Resume: resume})
		if !errors.Is(err, errMigrationBackend) {
			t.Fatalf("layout write failed with %v (resume=%t)", err, resume)
		}
		if _, err := LoadStorageLayout(t.Context(), target.meta); !errors.Is(err, ErrNotFound) {
			t.Fatalf("failed layout write created a layout (resume=%t): %v", resume, err)
		}
		assertNoMigrationData(t, target.meta, key)
	}
}

func assertNoMigrationData(t *testing.T, target Storage, key string) {
	t.Helper()
	for _, absent := range []string{splitMigrationKey, key, sourceSnapshotKey(key)} {
		if _, err := target.Get(t.Context(), absent); !errors.Is(err, ErrNotFound) {
			t.Fatalf("failed migration advanced %s: %v", absent, err)
		}
	}
}

func TestResumeFromInitializedLayoutRejectsUnreadableSourceSnapshot(t *testing.T) {
	ctx := t.Context()
	source := newTransactionFixture(t)
	const corrupt = "{"
	if err := source.Put(ctx, "global/state", []byte(corrupt)); err != nil {
		t.Fatal(err)
	}
	target := newSplitBackupFixture(t, false)
	initial, err := InitializeStorageLayout(ctx, target.meta, target.registry, "migrating")
	if err != nil {
		t.Fatal(err)
	}
	_, err = MigrateLegacyToSplit(ctx, source, target.meta, target.registry, SplitMigrationOptions{Offline: true, Resume: true})
	if err == nil || !strings.Contains(err.Error(), "decode backup state") {
		t.Fatalf("resume accepted corrupted source state: %v", err)
	}
	got, err := LoadStorageLayout(ctx, target.meta)
	if err != nil || got.NamespaceID != initial.NamespaceID || got.Phase != "migrating" {
		t.Fatalf("failed snapshot changed the initialized target: %+v, %v", got, err)
	}
	assertNoMigrationData(t, target.meta, "global/state")
}

func TestMigrationPreservesCanonicalLogAndSuppressesSupersededLegacyBytes(t *testing.T) {
	ctx := t.Context()
	source := newTransactionFixture(t)
	if _, err := JobLogAppend(ctx, source, "sample", 0, []byte("canonical"), true, 100); err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string]string{
		"job_logs:sample":          "obsolete",
		"job_logs:retired":         "marked for cleanup",
		"deleted_job_logs:retired": "{}",
		"jobs:sample":              `{"id":"sample","complete":true}`,
	} {
		if err := source.Put(ctx, key, []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	target := newSplitBackupFixture(t, false)
	result, err := MigrateLegacyToSplit(ctx, source, target.meta, target.registry, SplitMigrationOptions{Offline: true})
	if err != nil || result.Logs != 2 || result.Bytes != int64(len("canonical")) {
		t.Fatalf("incorrect migration result: %+v, %v", result, err)
	}
	assertRestoredSample(t, target, []byte("canonical"))
	if root := v2Root(t, target.meta, "retired"); !root.Deleted || root.Offset != 0 {
		t.Fatalf("deleted legacy log was restored: %+v", root)
	}
	if raw, err := source.Get(ctx, "job_logs:retired"); err != nil || string(raw) != "marked for cleanup" {
		t.Fatalf("migration changed the source log: %q, %v", raw, err)
	}
}

func TestCompletedMigrationResumeValidatesOriginalObjectStoreBinding(t *testing.T) {
	ctx := t.Context()
	source := newTransactionFixture(t)
	target := newSplitBackupFixture(t, false)
	first, err := MigrateLegacyToSplit(ctx, source, target.meta, target.registry, SplitMigrationOptions{Offline: true})
	if err != nil {
		t.Fatal(err)
	}
	foreign := newSplitBackupFixture(t, false)
	if _, err := MigrateLegacyToSplit(ctx, source, target.meta, foreign.registry, SplitMigrationOptions{Offline: true, Resume: true}); err == nil {
		t.Fatal("resume with a foreign store returned a successful migration")
	}
	resumed, err := MigrateLegacyToSplit(ctx, source, target.meta, target.registry, SplitMigrationOptions{Offline: true, Resume: true})
	if err != nil || resumed != first {
		t.Fatalf("foreign resume changed the original migration: %+v, %v", resumed, err)
	}
}
