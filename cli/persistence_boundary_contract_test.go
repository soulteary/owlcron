package cli

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestStorageCLILeavesRecordIntactWhenReplacementCannotBeRead(t *testing.T) {
	cfg := &types.Config{StorageBaseDir: t.TempDir()}
	store, err := openStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	value := []byte(`{"title":"original"}`)
	if err := store.Put(t.Context(), "fixture", value); err != nil {
		t.Fatal(err)
	}
	assertCLIRejected(t, cfg, []string{"storage-cli", "put", "fixture", filepath.Join(t.TempDir(), "missing")}, "read value")
	if actual, err := store.Get(t.Context(), "fixture"); err != nil || string(actual) != string(value) {
		t.Fatalf("stored fixture = %q, %v", actual, err)
	}
}

func TestSetupRejectsMalformedSeedIndex(t *testing.T) {
	cfg := &types.Config{StorageBaseDir: t.TempDir()}
	store, err := openStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	invalid := []byte(`{"title":"unexpected index shape"}`)
	if err := store.Put(t.Context(), "categories", invalid); err != nil {
		t.Fatal(err)
	}
	assertCLIRejected(t, cfg, []string{"setup"}, "setup categories index")
	if actual, err := store.Get(t.Context(), "categories"); err != nil || string(actual) != string(invalid) {
		t.Fatalf("malformed index was changed: %q, %v", actual, err)
	}
	if _, err := store.Get(t.Context(), "categories:general"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("setup created a category absent from the index: %v", err)
	}
}

func TestSplitBackupLeavesDestinationDirectoryAndRemovesUnpublishedFile(t *testing.T) {
	cfg := splitCLIConfig(t)
	if handled, err := Run([]string{"storage-init", "--offline"}, cfg, zap.NewNop()); !handled || err != nil {
		t.Fatalf("storage initialization: handled=%t, error=%v", handled, err)
	}
	parent := t.TempDir()
	target := filepath.Join(parent, "backup")
	if err := os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(target, "previous-contents")
	if err := os.WriteFile(marker, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	assertCLIRejected(t, cfg, []string{"export", "--offline", target}, "write complete split backup")
	if got, err := os.ReadFile(marker); err != nil || string(got) != "keep" {
		t.Fatalf("export changed existing contents: %q, %v", got, err)
	}
	entries, err := os.ReadDir(parent)
	if err != nil || len(entries) != 1 || entries[0].Name() != "backup" {
		t.Fatalf("export left an unpublished archive: %v, %v", entries, err)
	}
}

func TestSplitStorageCommandsRejectUnavailableBackends(t *testing.T) {
	cfg := splitCLIConfig(t)
	cfg.StorageEngine = "unsupported-metadata"
	backup := writeRecoveryInput(t, "{}")
	for _, args := range [][]string{
		{"storage-init", "--offline"},
		{"storage-verify"},
		{"export", "--offline", backup},
		{"import", "--offline", backup},
	} {
		assertCLIRejected(t, cfg, args, "requires Filesystem or Couchbase metadata")
	}

	cfg.StorageEngine = "Filesystem"
	cfg.BlobStorage.Stores["logs"] = types.BlobStoreConfig{Engine: "unsupported-blob"}
	for _, args := range [][]string{
		{"storage-init", "--offline"},
		{"storage-verify"},
		{"storage-preflight", "--offline"},
		{"export", "--offline", backup},
		{"import", "--offline", backup},
	} {
		assertCLIRejected(t, cfg, args, "unsupported blob engine")
	}
	store, err := openStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	if _, err := storage.LoadStorageLayout(t.Context(), store); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("failed commands published a split layout: %v", err)
	}
	if got, err := os.ReadFile(backup); err != nil || string(got) != "{}" {
		t.Fatalf("failed commands changed backup: %q, %v", got, err)
	}
}
