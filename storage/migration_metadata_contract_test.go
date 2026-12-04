package storage

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

type migrationMetadataFault struct {
	*FilesystemStorage
	readKey, writeKey, expiryKey string
}

func (s migrationMetadataFault) Get(ctx context.Context, key string) ([]byte, error) {
	if key == s.readKey {
		return nil, errMigrationBackend
	}
	return s.FilesystemStorage.Get(ctx, key)
}

func (s migrationMetadataFault) Put(ctx context.Context, key string, data []byte) error {
	if key == s.writeKey {
		return errMigrationBackend
	}
	return s.FilesystemStorage.Put(ctx, key, data)
}

func (s migrationMetadataFault) Expire(ctx context.Context, key string, at int64) error {
	if key == s.expiryKey {
		return errMigrationBackend
	}
	return s.FilesystemStorage.Expire(ctx, key, at)
}

func TestMigrationResumesWhenTargetMetadataOrRetentionCannotCommit(t *testing.T) {
	const key = "reviewed/session"
	const payload = "retained snapshot"
	source := newTransactionFixture(t)
	expires := time.Now().Add(time.Hour).Unix()
	if err := source.Put(t.Context(), key, []byte(payload)); err != nil {
		t.Fatal(err)
	}
	if err := source.Expire(t.Context(), key, expires); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, read, write, expiry string }{
		{"read before copying", key, "", ""},
		{"write the record", "", key, ""},
		{"preserve expiration", "", "", key},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := newSplitBackupFixture(t, false)
			store := migrationMetadataFault{target.meta, tc.read, tc.write, tc.expiry}
			_, err := MigrateLegacyToSplit(t.Context(), source, store, target.registry, SplitMigrationOptions{Offline: true})
			if !errors.Is(err, errMigrationBackend) {
				t.Fatalf("metadata fault = %v", err)
			}
			layout, err := LoadStorageLayout(t.Context(), target.meta)
			if err != nil || layout.Phase != "migrating" {
				t.Fatalf("failed copy activated target: %+v, %v", layout, err)
			}
			resumed, err := MigrateLegacyToSplit(t.Context(), source, target.meta, target.registry, SplitMigrationOptions{Offline: true, Resume: true})
			if err != nil || resumed.Namespace != layout.NamespaceID || resumed.Records != 1 {
				t.Fatalf("resume after metadata fault: %+v, %v", resumed, err)
			}
			for _, check := range []*FilesystemStorage{source, target.meta} {
				got, err := readBackupEntry(t.Context(), check, key)
				if err != nil || string(got.Data) != payload || got.Expires != expires {
					t.Fatalf("record after resume = %+v, %v", got, err)
				}
			}
		})
	}
}

func TestSplitRestoreDoesNotActivateAfterMetadataOrRetentionWriteFailure(t *testing.T) {
	const key = "reviewed/session"
	ctx := t.Context()
	source := newSplitBackupFixture(t, true)
	if err := source.meta.Put(ctx, key, []byte("saved session")); err != nil {
		t.Fatal(err)
	}
	if err := source.meta.Expire(ctx, key, time.Now().Add(time.Hour).Unix()); err != nil {
		t.Fatal(err)
	}
	archive := exportSplitFixture(t, source)
	for _, tc := range []struct{ name, write, expiry string }{{"write", key, ""}, {"expiry", "", key}} {
		t.Run(tc.name, func(t *testing.T) {
			target := newSplitBackupFixture(t, false)
			store := migrationMetadataFault{FilesystemStorage: target.meta, writeKey: tc.write, expiryKey: tc.expiry}
			_, err := ImportSplitFrom(ctx, store, target.registry, bytes.NewReader(archive), SplitBackupOptions{Offline: true})
			if !errors.Is(err, errMigrationBackend) {
				t.Fatalf("restore failed with unexpected error: %v", err)
			}
			if _, err := ValidateStorageLayout(ctx, target.meta, target.registry); !errors.Is(err, ErrStorageLayoutNotReady) {
				t.Fatalf("failed restore published metadata: %v", err)
			}
			if _, err := ValidateStorageLayout(ctx, source.meta, source.registry); err != nil {
				t.Fatalf("restore affected source: %v", err)
			}
		})
	}
}

func TestSplitMigrationChecksTargetQuiescenceBeforeWriting(t *testing.T) {
	source := newTransactionFixture(t)
	target := newSplitBackupFixture(t, false)
	if err := target.meta.Put(t.Context(), "active_jobs", []byte(`[{"id":"running"}]`)); err != nil {
		t.Fatal(err)
	}
	if _, err := MigrateLegacyToSplit(t.Context(), source, target.meta, target.registry, SplitMigrationOptions{Offline: true}); err == nil {
		t.Fatal("migration accepted a busy target")
	}
	if _, err := LoadStorageLayout(t.Context(), target.meta); !errors.Is(err, ErrNotFound) {
		t.Fatalf("blocked migration created a target layout: %v", err)
	}
}
