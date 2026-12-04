package cli

import (
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestStorageRepairKeepsHealthyListsAndReportsUnreadableData(t *testing.T) {
	cfg := &types.Config{StorageBaseDir: t.TempDir()}
	store, err := openStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	valid := []byte(`[{"id":"events-daily"},{"id":"events-weekly"}]`)
	if err := store.Put(t.Context(), "events", valid); err != nil {
		t.Fatal(err)
	}
	if handled, err := Run([]string{"storage-repair"}, cfg, zap.NewNop()); !handled || err != nil {
		t.Fatalf("repair healthy lists = %t, %v", handled, err)
	}
	invalid := []byte(`{"unexpected":"object"}`)
	if err := store.Put(t.Context(), "plugins", invalid); err != nil {
		t.Fatal(err)
	}
	assertCLIRejected(t, cfg, []string{"storage-repair"}, "inspect plugins")
	assertCLIRejected(t, cfg, []string{"storage-cli", "list", "plugins"}, "inspect list plugins")
	for key, expected := range map[string][]byte{"events": valid, "plugins": invalid} {
		got, err := store.Get(t.Context(), key)
		if err != nil || string(got) != string(expected) {
			t.Fatalf("inspection changed %s: %q, %v", key, got, err)
		}
	}
}

func TestLegacyStorageMigrationLeavesSourceIntactWhenTargetCannotOpen(t *testing.T) {
	cfg := &types.Config{StorageBaseDir: t.TempDir()}
	path := writeRecoveryInput(t, "the target is a file")
	store, err := openStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	const record = `{"title":"kept"}`
	if err := store.Put(t.Context(), "settings:retained", []byte(record)); err != nil {
		t.Fatal(err)
	}
	handled, err := Run([]string{"storage-migrate", path}, cfg, zap.NewNop())
	if !handled || err == nil || !strings.Contains(err.Error(), "open target storage") {
		t.Fatalf("migration to file = %t, %v", handled, err)
	}
	if got, err := store.Get(t.Context(), "settings:retained"); err != nil || string(got) != record {
		t.Fatalf("failed migration changed source: %q, %v", got, err)
	}
}
