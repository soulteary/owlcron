package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestMissingConfigurationCreatesPrivateDefaultsWithinWorkingDirectory(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	t.Chdir(t.TempDir())
	cfg, err := loadConfig("missing.json", zap.NewNop())
	if err != nil || cfg.HTTPPort != 3012 || len(cfg.SecretKey) != 64 {
		t.Fatalf("missing configuration = port/secret not initialized: %v", err)
	}
	info, err := os.Stat(filepath.Join("data", "cluster-secret"))
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("generated secret mode = %v, %v", info, err)
	}
	stored, err := os.ReadFile(filepath.Join("data", "cluster-secret"))
	if err != nil || string(stored) != cfg.SecretKey {
		t.Fatalf("generated config did not use its stored secret: %v", err)
	}
}

func TestClusterSecretRefusesInvalidExistingFiles(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	for _, tc := range []struct {
		name string
		size int
		mode os.FileMode
		want string
	}{
		{"public credentials", 64, 0644, "must be a private regular file"},
		{"truncated credentials", 15, 0600, "invalid persisted cluster secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			path := filepath.Join(base, "cluster-secret")
			contents := strings.Repeat("f", tc.size)
			if err := os.WriteFile(path, []byte(contents), tc.mode); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			cfg := &types.Config{HTTPPort: 3012, StorageBaseDir: base}
			if err := initializeSecret(cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("invalid secret = %v, want %q", err, tc.want)
			}
			got, err := os.ReadFile(path)
			if cfg.SecretKey != "" || err != nil || string(got) != contents {
				t.Fatalf("failed initialization changed the credential file: %v", err)
			}
		})
	}
}

func TestClusterSecretHonorsConfiguredEnvironmentAndPropagatesDirectoryFailures(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "fixture-environment-secret-at-least-32-bytes")
	base := t.TempDir()
	cfg := &types.Config{HTTPPort: 3012, StorageBaseDir: base, SecretKey: "another-local-fixture"}
	if err := initializeSecret(cfg); err != nil || cfg.SecretKey != "fixture-environment-secret-at-least-32-bytes" {
		t.Fatalf("environment override did not take effect: %v", err)
	}
	if _, err := os.Stat(filepath.Join(base, "cluster-secret")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("configured secret was rewritten to disk: %v", err)
	}
	t.Setenv("OWLCRON_SECRET_KEY", "")
	blocked := filepath.Join(base, "ordinary-file")
	if err := os.WriteFile(blocked, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := initializeSecret(&types.Config{HTTPPort: 3012, StorageBaseDir: blocked}); err == nil {
		t.Fatal("regular file accepted as storage directory")
	}
	if _, err := loadConfig(base, nil); err == nil {
		t.Fatal("directory accepted as configuration file")
	}
}

func TestConfigNullOptionalMapsRestoreDefaults(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	path := filepath.Join(t.TempDir(), "config.json")
	const settings = `{"secret_key":"fixture-secret-with-at-least-32-bytes","job_env":null,"web_hook_text_templates":null}`
	if err := os.WriteFile(path, []byte(settings), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfig(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.JobEnv == nil || len(cfg.JobEnv) != 0 {
		t.Fatalf("expected a writable, empty job environment map, got %v", cfg.JobEnv)
	}
	for _, key := range []string{"job_start", "job_complete", "job_failure", "job_launch_failure"} {
		if cfg.WebHookTextTemplates[key] == "" {
			t.Fatalf("missing default webhook template %s", key)
		}
	}
}
