package engine

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestStateSavePreservesDurableCursorHighWaterMark(t *testing.T) {
	e := jobTestEngine(t)
	const key = "global/state"
	previous := []byte(`{"enabled":true,"cursors":{"continuing":200,"removed":201}}`)
	if err := e.storage.Put(t.Context(), key, previous); err != nil {
		t.Fatal(err)
	}
	e.state.Cursors["continuing"] = 100
	e.state.Cursors["new"] = 300
	if err := e.saveStateToStorage(); err != nil {
		t.Fatal(err)
	}
	raw, err := e.storage.Get(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	var saved types.State
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	if len(saved.Cursors) != 2 || saved.Cursors["continuing"] != 200 || saved.Cursors["new"] != 300 {
		t.Fatalf("state save missed the cursor high-water mark: %v", saved.Cursors)
	}
}

func TestStateSaveDoesNotOverwriteUnreadablePriorState(t *testing.T) {
	e := jobTestEngine(t)
	const key = "global/state"
	for _, prior := range []string{"{", `{"enabled":{"unexpected":true}}`} {
		if err := e.storage.Put(t.Context(), key, []byte(prior)); err != nil {
			t.Fatal(err)
		}
		if err := e.saveStateToStorage(); err == nil {
			t.Fatal("state save overwrote unreadable durable state")
		}
		assertStorageRecordUnchanged(t, e, key, prior)
	}
}

func TestStateSaveRejectsUnencodableNewStateWithoutChangingOldValue(t *testing.T) {
	e := jobTestEngine(t)
	const key = "global/state"
	const prior = `{"enabled":true,"stats":{"requests":2}}`
	if err := e.storage.Put(t.Context(), key, []byte(prior)); err != nil {
		t.Fatal(err)
	}
	e.state.Stats["requests"] = math.Inf(1)
	if err := e.saveStateToStorage(); err == nil || !strings.Contains(err.Error(), "unsupported value") {
		t.Fatalf("cannot represent current state in JSON: %v", err)
	}
	assertStorageRecordUnchanged(t, e, key, prior)
}

func assertStorageRecordUnchanged(t *testing.T, e *Engine, key, expected string) {
	t.Helper()
	got, err := e.storage.Get(t.Context(), key)
	if err != nil || string(got) != expected {
		t.Fatalf("rejected save changed retained %s: %q, %v", key, got, err)
	}
}

func TestEngineRefusesSplitStorageStartupAfterNamespaceConfigurationChanges(t *testing.T) {
	cfg := splitTestConfig(t)
	e := jobTestEngine(t)
	meta, err := storage.OpenConfiguredMetadata(&types.Config{StorageBaseDir: cfg.StorageBaseDir})
	if err != nil {
		t.Fatal(err)
	}
	e.storage = meta

	initializeSplitTestConfig(t, cfg)
	if err := e.Startup(); err == nil || !strings.Contains(err.Error(), "requires blob_storage configuration") {
		t.Fatalf("legacy engine claimed split namespace: %v", err)
	}
	if e.StartupReadiness() == nil || e.started {
		t.Fatal("rejected startup became ready")
	}
}

func TestEngineRejectsUnavailableBlobAdapterBeforeTakingNamespace(t *testing.T) {
	cfg := splitTestConfig(t)
	initializeSplitTestConfig(t, cfg)
	original := cfg.BlobStorage.Stores["logs"]
	cfg.BlobStorage.Stores["logs"] = types.BlobStoreConfig{Engine: "unavailable-fixture"}
	e, err := NewEngine(cfg, nil)
	if e != nil || err == nil || !strings.Contains(err.Error(), "unsupported blob engine") {
		t.Fatalf("invalid blob adapter returned %v", err)
	}
	cfg.BlobStorage.Stores["logs"] = original
	e, err = NewEngine(cfg, nil)
	if err != nil {
		t.Fatalf("rejected adapter changed the initialized namespace: %v", err)
	}
	t.Cleanup(func() { _ = e.Shutdown() })
}

func TestEngineDoesNotStartWithStaleSplitNamespaceIdentity(t *testing.T) {
	e := splitTestEngine(t)
	original := e.storageLayout.NamespaceID
	e.storageLayout.NamespaceID = "previous-namespace"
	if err := e.validateLogStorage(t.Context()); err == nil || !strings.Contains(err.Error(), "storage namespace changed") {
		t.Fatalf("previous namespace identity was accepted: %v", err)
	}
	e.storageLayout.NamespaceID = original
	if err := e.validateLogStorage(t.Context()); err != nil {
		t.Fatalf("validation changed the persisted namespace: %v", err)
	}
}

func TestEngineHonorsExplicitSplitSpoolCapacityAndResumeThreshold(t *testing.T) {
	cfg := splitTestConfig(t)
	cfg.JobLogStorage.SpoolResumePercent = 45
	cfg.JobLogStorage.GCGraceSeconds = 123
	initializeSplitTestConfig(t, cfg)
	e, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Shutdown() })
	_, limit, blocked := e.spoolBudget.snapshot()
	if limit != cfg.JobLogStorage.SpoolMaxBytes || blocked || e.spoolBudget.resumePercent != 45 {
		t.Fatalf("configured recovery capacity = %d, blocked=%t", limit, blocked)
	}
}

func TestEngineRejectsMultipleNodesWithLocalStorage(t *testing.T) {
	e := newStartupBoundaryEngine(t)
	for _, host := range []string{e.Hostname(), "other-fixture-node"} {
		if err := e.storage.ListPush(t.Context(), "servers", map[string]string{"hostname": host}); err != nil {
			t.Fatal(err)
		}
	}
	err := e.Startup()
	if err == nil || !strings.Contains(err.Error(), "multiple servers require shared_storage") || e.IsMaster() || e.StartupReadiness() == nil {
		t.Fatalf("local storage accepted by clustered startup: %v", err)
	}
}

func TestStartupCannotManageJobLogsWhenDirectoryIsBlocked(t *testing.T) {
	e := newStartupBoundaryEngine(t)
	if err := os.MkdirAll(e.config.LogDir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(e.config.LogDir, "jobs")
	writeLocalLog(t, path, "retained file")
	if err := e.Startup(); err == nil || e.started || e.StartupReadiness() == nil {
		t.Fatalf("blocked jobs directory was accepted: %v", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "retained file" {
		t.Fatalf("failed startup changed the path: %q, %v", data, err)
	}
}
