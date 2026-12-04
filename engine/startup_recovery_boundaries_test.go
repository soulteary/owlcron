package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestStartupRemainsUnreadyUntilMandatoryRecoverySucceeds(t *testing.T) {
	tests := []struct {
		name, key, raw, message string
	}{
		{"account index", "users", "{", "unexpected end"},
		{"history migration", "logs/completed", "{", "migrate history"},
		{"pending history deletion", historyCleanupKey("retained-job", true), "{", "recover history cleanup"},
		{"recover active jobs", "active_jobs", "{", "load active jobs for recovery"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newStartupBoundaryEngine(t)
			original, err := e.storage.Get(t.Context(), tt.key)
			if err != nil && tt.key == "users" {
				t.Fatal(err)
			}
			if err := e.storage.Put(t.Context(), tt.key, []byte(tt.raw)); err != nil {
				t.Fatal(err)
			}
			err = e.Startup()
			if err == nil || !strings.Contains(err.Error(), tt.message) {
				t.Fatalf("failed %s returned %v", tt.name, err)
			}
			if e.started || e.starting || !errors.Is(e.StartupReadiness(), errNotReady) {
				t.Fatal("failed recovery advertised readiness")
			}
			got, err := e.storage.Get(t.Context(), tt.key)
			if err != nil || string(got) != tt.raw {
				t.Fatalf("failed recovery overwrote metadata: %q, %v", got, err)
			}
			restoreStartupFixtureRecord(t, e, tt.key, original)
			if err := e.Startup(); err != nil {
				t.Fatalf("startup did not retry repaired metadata: %v", err)
			}
			if err := e.StartupReadiness(); err != nil {
				t.Fatalf("recovered engine is unready: %v", err)
			}
		})
	}
}

func restoreStartupFixtureRecord(t *testing.T, e *Engine, key string, original []byte) {
	t.Helper()
	var err error
	if key == "users" {
		err = e.storage.Put(t.Context(), key, original)
	} else {
		err = e.storage.Delete(t.Context(), key)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func newStartupBoundaryEngine(t *testing.T) *Engine {
	t.Helper()
	e := securityEngine(t)
	e.config.UDPBroadcastPort = -1
	e.config.SchedulerStartupGrace = 3600
	if err := e.SaveUserToStorage(&types.User{
		ID: "existing-admin", Username: "existing-admin", Enabled: true, Privileges: types.Privileges{"admin": true},
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Shutdown() })
	return e
}

func TestRepeatedStartupPreservesActiveEngineAndOriginalStartTimestamp(t *testing.T) {
	e := newStartupBoundaryEngine(t)
	if err := e.Startup(); err != nil {
		t.Fatal(err)
	}
	started := e.GetState().Stats["started"]
	if started <= 0 {
		t.Fatal("first startup did not record its timestamp")
	}
	if err := e.storage.Put(t.Context(), "logs/completed", []byte("{")); err != nil {
		t.Fatal(err)
	}
	if err := e.Startup(); err != nil || e.GetState().Stats["started"] != started || e.StartupReadiness() != nil {
		t.Fatalf("repeated startup reran initialization: %v", err)
	}
}

func TestStartupRejectsUninspectableSplitRecoverySpool(t *testing.T) {
	cfg := splitTestConfig(t)
	cfg.UDPBroadcastPort = -1
	initializeSplitTestConfig(t, cfg)
	e, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Shutdown() })
	if err := e.createDirectories(); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(cfg.LogDir, "jobs", "previous-spool")); err != nil {
		t.Fatal(err)
	}
	if err := e.Startup(); err == nil || !strings.Contains(err.Error(), "inspect local recovery spool") {
		t.Fatalf("unknown spool entry was accepted: %v", err)
	}
	if e.started || e.starting || !errors.Is(e.StartupReadiness(), errNotReady) {
		t.Fatal("spool inspection failure advertised readiness")
	}
}
