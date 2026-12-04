package cli

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestInvalidSplitMigrationArgumentsCannotChangeMetadata(t *testing.T) {
	source := &types.Config{StorageBaseDir: t.TempDir()}
	store, err := openStorage(source)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	if err := store.Put(t.Context(), "settings:kept", []byte("unchanged")); err != nil {
		t.Fatal(err)
	}
	malformed := writeRecoveryInput(t, "{")
	legacy := writeRecoveryInput(t, `{"storage_engine":"Filesystem"}`)
	missing := filepath.Join(t.TempDir(), "absent")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--offline", "--offline"}, "duplicate --offline"},
		{[]string{"--resume", "--resume"}, "duplicate --resume"},
		{[]string{"--target-config"}, "requires one path"},
		{[]string{"--offline", "--extra"}, "unknown storage-migrate argument"},
		{[]string{"--target-config", legacy}, "usage: storage-migrate"},
		{[]string{"--offline", "--target-config", malformed}, "decode target configuration"},
		{[]string{"--offline", "--target-config", legacy}, "target must configure blob_storage"},
		{[]string{"--offline", "--target-config", missing}, "no such file"},
	} {
		assertCLIRejected(t, source, append([]string{"storage-migrate"}, tc.args...), tc.want)
	}
	if got, err := store.Get(t.Context(), "settings:kept"); err != nil || string(got) != "unchanged" {
		t.Fatalf("source metadata changed: %q %v", got, err)
	}
}

func TestStorageCommandsStopWhenTheBackendCannotOpen(t *testing.T) {
	legacy := &types.Config{StorageBaseDir: t.TempDir(), StorageEngine: "not-a-storage-engine"}
	archive := writeRecoveryInput(t, `{"format":"owlcron-storage-v1","records":{}}`)
	target := filepath.Join(t.TempDir(), "migration")
	for _, args := range [][]string{
		{"setup"}, {"admin", "fixture", "a-valid-fixture-password"}, {"export"}, {"import", archive},
		{"maint"}, {"storage-cli", "get", "key"}, {"storage-migrate", target}, {"storage-repair"}, {"storage-preflight", "--offline"},
	} {
		assertCLIRejected(t, legacy, args, "unknown storage engine")
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unavailable source created a target: %v", err)
	}
}

func TestRestoreValidatesBackupFormatBeforeImportingAnyRecords(t *testing.T) {
	cfg := &types.Config{StorageBaseDir: t.TempDir()}
	for _, tc := range []struct{ data, want string }{
		{`{"format":"unknown"}`, "unsupported backup format"},
		{`{"format":"owlcron-storage-v1"}`, "backup has no records object"},
		{`{"users":[{"email":"someone@example.test"}]}`, "record has no identifier"},
		{`{"plugins":["wrong shape"]}`, "cannot unmarshal"},
	} {
		assertCLIRejected(t, cfg, []string{"import", writeRecoveryInput(t, tc.data)}, tc.want)
	}
	store, err := openStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	if _, err := store.Get(t.Context(), "users"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("invalid backup created a user index: %v", err)
	}
}

func TestSplitRecoveryRequiresAcknowledgementAndOneArchivePath(t *testing.T) {
	cfg := splitCLIConfig(t)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"export", "--offline", "--offline"}, "one optional archive path"},
		{[]string{"export", "--offline", "first", "second"}, "one optional archive path"},
		{[]string{"import", "--offline", "-"}, "backup file path is required"},
		{[]string{"storage-verify", "--typo"}, "usage: storage-verify"},
		{[]string{"storage-preflight"}, "usage: storage-preflight"},
	} {
		assertCLIRejected(t, cfg, tc.args, tc.want)
	}
	store, err := openStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	if _, err := storage.LoadStorageLayout(t.Context(), store); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("invalid recovery command initialized new storage: %v", err)
	}
}

func writeRecoveryInput(t *testing.T, data string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.json")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func assertCLIRejected(t *testing.T, cfg *types.Config, args []string, want string) {
	t.Helper()
	handled, err := Run(args, cfg, zap.NewNop())
	if !handled || err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("%v handled=%v, error=%v, want %q", args, handled, err, want)
	}
}
