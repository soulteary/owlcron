package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestSecretInitializationPreservesInvalidPersistedStateForRepair(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	for _, tc := range []struct {
		name, contents, reason string
		mode                   os.FileMode
	}{
		{"insecure permissions", strings.Repeat("a", 64), "private regular file", 0644},
		{"invalid secret", "truncated", "invalid persisted cluster secret", 0600},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cluster-secret")
			if err := os.WriteFile(path, []byte(tc.contents), tc.mode); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			config := &types.Config{HTTPPort: 8080, StorageBaseDir: dir}
			if err := initializeSecret(config); err == nil || !strings.Contains(err.Error(), tc.reason) || config.SecretKey != "" {
				t.Fatalf("unusable secret was published: %v", err)
			}
			if got, err := os.ReadFile(path); err != nil || string(got) != tc.contents {
				t.Fatalf("startup changed the original secret: %v", err)
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 1 || entries[0].Name() != "cluster-secret" {
				t.Fatalf("startup left temporary secret files: %d, %v", len(entries), err)
			}
		})
	}
}

func TestSecretInitializationReportsAnUnusableStorageDirectory(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	dir := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(dir, []byte("existing record"), 0600); err != nil {
		t.Fatal(err)
	}
	config := &types.Config{HTTPPort: 8080, StorageBaseDir: filepath.Join(dir, "child")}
	if err := initializeSecret(config); err == nil || config.SecretKey != "" {
		t.Fatalf("unavailable storage produced a secret: %v", err)
	}
	if data, err := os.ReadFile(dir); err != nil || string(data) != "existing record" {
		t.Fatalf("failed initialization replaced unrelated storage: %v", err)
	}
}
