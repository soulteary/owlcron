package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestEngineRejectsInvalidSettingsBeforeStarting(t *testing.T) {
	if e, err := NewEngine(nil, nil); e != nil || err == nil {
		t.Fatalf("nil configuration = %v, %v", e, err)
	}
	for _, tc := range []struct {
		name string
		edit func(*types.Config)
		want string
	}{
		{"negative log cap", func(c *types.Config) { c.JobLogHardMaxSize = -1 }, "invalid log hard limit"},
		{"too many upload workers", func(c *types.Config) { c.LogUploadConcurrency = 65 }, "invalid log hard limit"},
		{"invalid SMTP port", func(c *types.Config) { c.SMTPPort = 65536 }, "invalid SMTP port"},
		{"unknown SMTP mode", func(c *types.Config) { c.SMTPTLSMode = "unknown" }, "invalid SMTP TLS mode"},
		{"unencrypted SMTP credentials", func(c *types.Config) { c.SMTPTLSMode = "none"; c.SMTPUsername = "fixture"; c.SMTPPassword = "fixture" }, "requires TLS"},
		{"incomplete SMTP credentials", func(c *types.Config) { c.SMTPUsername = "fixture" }, "must be configured together"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "metadata")
			conf := &types.Config{StorageBaseDir: path}
			tc.edit(conf)
			e, err := NewEngine(conf, nil)
			if e != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("configuration error = %v, want %q", err, tc.want)
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("invalid settings created metadata: %v", err)
			}
		})
	}
}

func TestEngineConstructionWithUnsetRuntimeSettings(t *testing.T) {
	t.Chdir(t.TempDir())
	conf := &types.Config{StorageBaseDir: t.TempDir()}
	e, err := NewEngine(conf, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.cancel)
	if got := e.GetConfig(); got.LogDir != "logs" || got.QueueDir != "queue" || got.HTTPPort != 3012 || got.MasterPingFreq != 20 || got.MasterPingTimeout != 80 {
		t.Fatalf("unexpected runtime defaults: %q %q %d %d %d", got.LogDir, got.QueueDir, got.HTTPPort, got.MasterPingFreq, got.MasterPingTimeout)
	}
}

func TestEngineStartupRejectsMalformedStateAndLeavesItUntouched(t *testing.T) {
	e := securityEngine(t)
	t.Cleanup(e.cancel)
	if err := e.storage.Put(t.Context(), "global/state", []byte("{")); err != nil {
		t.Fatal(err)
	}
	if err := e.Startup(); err == nil || !strings.Contains(err.Error(), "JSON") {
		t.Fatalf("startup with damaged state = %v", err)
	}
	got, err := e.storage.Get(t.Context(), "global/state")
	if err != nil || string(got) != "{" {
		t.Fatalf("damaged state overwritten by failed startup: %q %v", got, err)
	}
	if e.ready.Load() || e.started || e.starting {
		t.Fatal("failed startup marked the engine active")
	}
}

func TestEngineStartupRejectsInvalidDirectoriesAndCanceledLifecycle(t *testing.T) {
	e := securityEngine(t)
	t.Cleanup(e.cancel)
	broken := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(broken, nil, 0600); err != nil {
		t.Fatal(err)
	}
	e.config.LogDir = broken
	if err := e.Startup(); err == nil {
		t.Fatal("startup accepted a regular file as log directory")
	}
	e.cancel()
	if err := e.Startup(); err == nil || !strings.Contains(err.Error(), "engine has shut down") {
		t.Fatalf("canceled startup = %v", err)
	}
	if e.ready.Load() || e.started || e.starting {
		t.Fatal("failed startup marked the engine active")
	}
}
