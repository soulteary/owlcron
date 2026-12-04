package cli

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestStatusUsesTheConfiguredPortAndRejectsTruncatedResponses(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/app/ping" {
			t.Errorf("status requested %s", r.URL.Path)
		}
		w.Header().Set("Content-Length", "100")
		_, _ = w.Write([]byte(`{"code":0}`))
	}))
	defer server.Close()
	port := server.Listener.Addr().(*net.TCPAddr).Port
	assertCLIRejected(t, &types.Config{HTTPPort: port}, []string{"status"}, "status response")
}

func TestAdminStorageErrorsKeepPriorAccountAndIndex(t *testing.T) {
	cfg := &types.Config{StorageBaseDir: t.TempDir(), LogDir: t.TempDir(), QueueDir: t.TempDir(), SecretKey: "fixture-secret-0000000000000000000000000"}
	store, err := openStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	const password = "fixture-password"
	const record = `{"id":"other","username":"other","enabled":true}`
	if err := store.Put(t.Context(), "users:other", []byte(record)); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), "users", []byte("{")); err != nil {
		t.Fatal(err)
	}
	assertCLIRejected(t, cfg, []string{"admin", "fixture", password}, "read existing user")
	if err := store.Put(t.Context(), "users", []byte("[]")); err != nil {
		t.Fatal(err)
	}
	blocked := filepath.Join(cfg.StorageBaseDir, "users:fixture.json")
	if err := os.Mkdir(blocked, 0700); err != nil {
		t.Fatal(err)
	}
	assertCLIRejected(t, cfg, []string{"admin", "fixture", password}, "admin setup")
	if got, err := store.Get(t.Context(), "users:other"); err != nil || string(got) != record {
		t.Fatalf("failed admin command changed an unrelated account: %q, %v", got, err)
	}
	if records, err := store.Get(t.Context(), "users"); err != nil || string(records) != "[]" {
		t.Fatalf("failed admin command published an index entry: %q, %v", records, err)
	}
}

func TestStorageMaintenanceAndManifestGuardsPreserveMalformedRecords(t *testing.T) {
	cfg := &types.Config{StorageBaseDir: t.TempDir()}
	store, err := openStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	manifest := storage.JobLogManifestKey("job")
	for _, key := range []string{"logs/activity", manifest} {
		if err := store.Put(t.Context(), key, []byte("{")); err != nil {
			t.Fatal(err)
		}
	}
	assertCLIRejected(t, cfg, []string{"maint"}, "maintenance")
	assertCLIRejected(t, cfg, []string{"storage-cli", "delete", manifest}, "invalid log manifest")
	for _, key := range []string{"logs/activity", manifest} {
		if raw, err := store.Get(t.Context(), key); err != nil || string(raw) != "{" {
			t.Fatalf("failed maintenance removed %s: %q, %v", key, raw, err)
		}
	}
}

func TestSplitMigrationCLIStopsWhenTargetStorageOrRegistryCannotOpen(t *testing.T) {
	source := &types.Config{StorageBaseDir: t.TempDir()}
	store, err := openStorage(source)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	if err := store.Put(t.Context(), "retained", []byte("keep")); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"metadata", "blob registry"} {
		t.Run(mode, func(t *testing.T) {
			layoutDir := t.TempDir()
			target := &types.Config{
				StorageBaseDir: layoutDir,
				BlobStorage:    &types.BlobStorageConfig{WriteStore: "archive", Stores: map[string]types.BlobStoreConfig{}},
				JobLogStorage:  &types.JobLogStorageConfig{WriteFormat: 2},
			}
			message := "invalid blob configuration"
			if mode == "metadata" {
				target.StorageEngine = "unavailable-fixture"
				message = "requires Filesystem or Couchbase metadata"
			}
			raw, err := json.Marshal(target)
			if err != nil {
				t.Fatal(err)
			}
			config := writeRecoveryInput(t, string(raw))
			assertCLIRejected(t, source, []string{"storage-migrate", "--offline", "--target-config", config}, message)
		})
	}
	if raw, err := store.Get(t.Context(), "retained"); err != nil || string(raw) != "keep" {
		t.Fatalf("failed migration altered source records: %q, %v", raw, err)
	}
}

func TestCLIHelpDoesNotOpenStorage(t *testing.T) {
	cfg := &types.Config{StorageEngine: "unavailable-fixture"}
	if handled, err := Run([]string{"help"}, cfg, zap.NewNop()); !handled || err != nil {
		t.Fatalf("help depended on storage: handled=%t, %v", handled, err)
	}
}
