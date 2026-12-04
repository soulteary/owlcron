package storage

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

var errMigrationBackend = errors.New("migration metadata backend unavailable")

type migrationRecoveryTarget struct {
	*FilesystemStorage
	failPutPrefix string
	switchMode    string
}

func (s *migrationRecoveryTarget) Put(ctx context.Context, key string, data []byte) error {
	if s.failPutPrefix != "" && strings.HasPrefix(key, s.failPutPrefix) {
		s.failPutPrefix = ""
		return errMigrationBackend
	}
	return s.FilesystemStorage.Put(ctx, key, data)
}

func (s *migrationRecoveryTarget) Update(ctx context.Context, key string, transform func([]byte) ([]byte, error)) error {
	var promotion bool
	err := s.FilesystemStorage.Update(ctx, key, func(raw []byte) ([]byte, error) {
		next, err := transform(raw)
		if key == StorageLayoutKey && err == nil {
			layout, decodeErr := decodeStorageLayout(next)
			promotion = decodeErr == nil && layout.Phase == "ready"
			if promotion && s.switchMode == "before commit" {
				return nil, errMigrationBackend
			}
		}
		return next, err
	})
	if promotion && s.switchMode == "lost reply" && err == nil {
		return errMigrationBackend
	}
	return err
}

func TestSplitMigrationResumesAfterFinalPromotionFailure(t *testing.T) {
	ctx := t.Context()
	source, _ := makeLegacyMigrationSource(t)
	for _, mode := range []string{"before commit", "lost reply"} {
		t.Run(mode, func(t *testing.T) {
			f := newSplitBackupFixture(t, false)
			target := &migrationRecoveryTarget{FilesystemStorage: f.meta, switchMode: mode}
			result, err := MigrateLegacyToSplit(ctx, source, target, f.registry, SplitMigrationOptions{Offline: true})
			if mode == "before commit" {
				if !errors.Is(err, errMigrationBackend) {
					t.Fatalf("missing commit failure: %v", err)
				}
				if _, err := ValidateStorageLayout(ctx, target, f.registry); !errors.Is(err, ErrStorageLayoutNotReady) {
					t.Fatalf("uncommitted layout became ready: %v", err)
				}
			} else if err != nil {
				t.Fatalf("lost reply obscured committed layout: %v", err)
			}
			target.switchMode = ""
			resumed, err := MigrateLegacyToSplit(ctx, source, target, f.registry, SplitMigrationOptions{Offline: true, Resume: true})
			if err != nil || resumed != result || result.Logs != 3 {
				t.Fatalf("migration identity or result changed on recovery: %+v, %+v, %v", result, resumed, err)
			}
			layout, err := ValidateStorageLayout(ctx, target, f.registry)
			if err != nil || layout.NamespaceID != resumed.Namespace {
				t.Fatalf("resumed layout: %+v, %v", layout, err)
			}
		})
	}
}

func TestSplitMigrationDoesNotResumeIncompleteSnapshotWithChangedSource(t *testing.T) {
	ctx := t.Context()
	source := newTransactionFixture(t)
	if err := source.Put(ctx, "settings", []byte(`{"enabled":true}`)); err != nil {
		t.Fatal(err)
	}
	f := newSplitBackupFixture(t, false)
	target := &migrationRecoveryTarget{FilesystemStorage: f.meta, failPutPrefix: "split_migration/source/"}
	if _, err := MigrateLegacyToSplit(ctx, source, target, f.registry, SplitMigrationOptions{Offline: true}); !errors.Is(err, errMigrationBackend) {
		t.Fatalf("snapshot failure was lost: %v", err)
	}
	if err := source.Put(ctx, "settings", []byte(`{"enabled":false}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := MigrateLegacyToSplit(ctx, source, target, f.registry, SplitMigrationOptions{Offline: true, Resume: true}); err == nil || !strings.Contains(err.Error(), "source changed before its migration snapshot completed") {
		t.Fatalf("changed incomplete snapshot resumed: %v", err)
	}
	if _, err := target.Get(ctx, "settings"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("changed source data escaped to destination: %v", err)
	}
}

func TestSplitMigrationRejectsUnreadableCheckpointsAndPopulatedTargets(t *testing.T) {
	ctx := t.Context()
	source := newTransactionFixture(t)
	for _, tc := range []struct {
		name  string
		key   string
		value []byte
		want  string
	}{
		{"missing in populated target", "settings", []byte("already present"), "checkpoint is missing in a populated target"},
		{"malformed", splitMigrationKey, []byte("{"), "source no longer matches its checkpoint"},
		{"missing layout", splitMigrationKey, []byte(`{"version":1,"id":"migration","source_fingerprint":"known","target_namespace":"gone"}`), "target namespace does not match its checkpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSplitBackupFixture(t, false)
			if err := f.meta.Put(ctx, tc.key, tc.value); err != nil {
				t.Fatal(err)
			}
			if _, err := MigrateLegacyToSplit(ctx, source, f.meta, f.registry, SplitMigrationOptions{Offline: true, Resume: true}); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("bad checkpoint was resumed: %v", err)
			}
			data, err := f.meta.Get(ctx, tc.key)
			if err != nil || !reflect.DeepEqual(data, tc.value) {
				t.Fatalf("rejected migration modified target: %s, %v", data, err)
			}
		})
	}
}

func TestSaveMigrationStateRejectsUnrelatedOrStaleUpdates(t *testing.T) {
	ctx := t.Context()
	meta := newTransactionFixture(t)
	base, err := newMigrationState("source", "target")
	if err != nil {
		t.Fatal(err)
	}
	advance := base
	advance.SnapshotComplete, advance.Complete = true, true
	if err := saveMigrationState(ctx, meta, advance); err != nil {
		t.Fatal(err)
	}
	foreign := advance
	foreign.ID = "foreign"
	for _, state := range []splitMigrationState{base, foreign} {
		if err := saveMigrationState(ctx, meta, state); !errors.Is(err, ErrConflict) {
			t.Fatalf("stale update to completed checkpoint: %v", err)
		}
	}
	data, err := meta.Get(ctx, splitMigrationKey)
	var got splitMigrationState
	if err != nil || json.Unmarshal(data, &got) != nil || got != advance {
		t.Fatalf("rejected update changed checkpoint: %+v, %v", got, err)
	}
}

type changedLegacyRange struct {
	Storage
	data  []byte
	total int64
}

func (s changedLegacyRange) GetRange(context.Context, string, int64, int) ([]byte, int64, error) {
	return s.data, s.total, nil
}

func TestMigrateOneLogRejectsInconsistentSourceOrTargetBytes(t *testing.T) {
	source := newTransactionFixture(t)
	const id = "fixture-log"
	for _, tc := range []struct {
		name     string
		bytes    []byte
		total    int64
		prior    string
		want     string
		sentinel error
	}{
		{"size changed", []byte("old"), 4, "", "source log changed size", nil},
		{"short read", []byte("x"), 3, "", "", io.ErrUnexpectedEOF},
		{"different target prefix", []byte("new"), 3, "old", "target log prefix does not match", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pending := newSplitBackupFixture(t, true)
			if tc.prior != "" {
				v2Append(t, pending.repo, id, 0, []byte(tc.prior), false)
			}
			ranged := changedLegacyRange{source, tc.bytes, tc.total}
			err := migrateOneLog(t.Context(), ranged, pending.meta, pending.repo, id, 3, false, true, "migration")
			if err == nil || !strings.Contains(err.Error(), tc.want) || (tc.sentinel != nil && !errors.Is(err, tc.sentinel)) {
				t.Fatalf("inconsistent log was accepted: %v", err)
			}
			manifest, err := pending.repo.Info(t.Context(), id)
			if err != nil && !errors.Is(err, ErrNotFound) {
				t.Fatal(err)
			}
			if manifest.Final || manifest.Offset != int64(len(tc.prior)) {
				t.Fatalf("inconsistent source advanced target: %+v", manifest)
			}
		})
	}
}
