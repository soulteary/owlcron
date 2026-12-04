package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
)

func TestBootstrapResumesAfterWritingThePrivateCredential(t *testing.T) {
	t.Setenv("OWLCRON_ADMIN_USERNAME", "")
	t.Setenv("OWLCRON_ADMIN_PASSWORD", "")
	e := securityEngine(t)
	t.Cleanup(e.cancel)
	path := filepath.Join(e.config.StorageBaseDir, "bootstrap-admin.json")
	const raw = `{"username":"bootstrap-fixture","password":"private-local-fixture"}`
	if err := os.WriteFile(path, []byte(raw), 0644); err != nil {
		t.Fatal(err)
	}
	if err := e.ensureDefaultAdmin(); err != nil {
		t.Fatal(err)
	}
	got, err := e.LoadUserByUsernameFromStorage("bootstrap-fixture")
	if err != nil || !got.Enabled || !got.Privileges["admin"] || !e.VerifyUserPassword(got, "private-local-fixture") {
		t.Fatal("stored bootstrap credential was not used")
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("bootstrap file did not become private: %v", err)
	}
	contents, err := os.ReadFile(path)
	if err != nil || string(contents) != raw {
		t.Fatal("bootstrap restart replaced the stored credential")
	}
}

func TestBootstrapUsesConfiguredCredentialWithoutWritingAFile(t *testing.T) {
	t.Setenv("OWLCRON_ADMIN_USERNAME", "configured-admin")
	t.Setenv("OWLCRON_ADMIN_PASSWORD", "configured-fixture-password")
	e := securityEngine(t)
	t.Cleanup(e.cancel)
	if err := e.ensureDefaultAdmin(); err != nil {
		t.Fatal(err)
	}
	admin, err := e.LoadUserByUsernameFromStorage("configured-admin")
	if err != nil || !admin.Enabled || !admin.Privileges["admin"] || !e.VerifyUserPassword(admin, "configured-fixture-password") {
		t.Fatal("configured bootstrap credential was not installed")
	}
	path := filepath.Join(e.config.StorageBaseDir, "bootstrap-admin.json")
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("environment-provided credential created a file: %v", err)
	}
	t.Setenv("OWLCRON_ADMIN_PASSWORD", "changed-fixture-password")
	if err := e.ensureDefaultAdmin(); err != nil {
		t.Fatal(err)
	}
	saved, err := e.LoadUserByUsernameFromStorage("configured-admin")
	if err != nil || saved.Password != admin.Password {
		t.Fatal("restart changed the installed administrator password")
	}
}

func TestBootstrapRejectsInvalidConfigurationWithoutCreatingAnAccount(t *testing.T) {
	for _, tc := range []struct{ name, username, password, file, want string }{
		{"invalid username", "two words", "long-fixture-password", "", "invalid bootstrap username"},
		{"short password", "valid-fixture", "short", "", "bootstrap password"},
		{"invalid stored username", "", "", `{"username":"two words","password":"long-fixture-password"}`, "invalid stored bootstrap username"},
		{"invalid stored JSON", "", "", "{", "unexpected end of JSON input"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("OWLCRON_ADMIN_USERNAME", tc.username)
			t.Setenv("OWLCRON_ADMIN_PASSWORD", tc.password)
			e := securityEngine(t)
			t.Cleanup(e.cancel)
			if tc.file != "" {
				path := filepath.Join(e.config.StorageBaseDir, "bootstrap-admin.json")
				if err := os.WriteFile(path, []byte(tc.file), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := e.ensureDefaultAdmin(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("bootstrap error = %v, want %q", err, tc.want)
			}
			if rows, err := e.ListUsersFromStorage(); err != nil && !errors.Is(err, storage.ErrNotFound) || len(rows) != 0 {
				t.Fatalf("failed bootstrap left %d accounts: %v", len(rows), err)
			}
		})
	}
}
