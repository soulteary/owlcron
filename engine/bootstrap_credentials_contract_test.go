package engine

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
)

const bootstrapFixturePassword = "test-operator-password"

func TestBootstrapReusesPrivateCredentialAfterAnInterruptedStart(t *testing.T) {
	t.Setenv("OWLCRON_ADMIN_USERNAME", "operator")
	t.Setenv("OWLCRON_ADMIN_PASSWORD", "")
	e := jobTestEngine(t)
	path := filepath.Join(e.config.StorageBaseDir, "bootstrap-admin.json")
	original := []byte(`{"username":"existing-operator","password":"test-operator-password"}`)
	if err := os.WriteFile(path, original, 0644); err != nil {
		t.Fatal(err)
	}
	if err := e.ensureDefaultAdmin(); err != nil {
		t.Fatal(err)
	}
	got, err := e.LoadUserFromStorage("existing-operator")
	if err != nil || !got.Enabled || !got.Privileges["admin"] || !e.VerifyUserPassword(got, bootstrapFixturePassword) || got.Password == bootstrapFixturePassword {
		t.Fatalf("existing bootstrap credential was not installed: %v", err)
	}
	if stat, err := os.Stat(path); err != nil || stat.Mode().Perm() != 0600 {
		t.Fatalf("bootstrap file was not restricted: %v, %v", stat, err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != string(original) {
		t.Fatalf("existing bootstrap file changed: %v", err)
	}
	if _, err := e.LoadUserFromStorage("operator"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("environment unexpectedly replaced saved account: %v", err)
	}
}

func TestBootstrapRejectsUnavailableOrMalformedCredentials(t *testing.T) {
	tests := []struct {
		name, username, password, file, want string
		directory                            bool
	}{
		{"invalid configured name", "two words", bootstrapFixturePassword, "", "invalid bootstrap username", false},
		{"short configured password", "operator", "short", "", "bootstrap password must contain", false},
		{"malformed saved file", "operator", "", "{", "unexpected end", false},
		{"invalid saved name", "operator", "", `{"username":"two words","password":"test-operator-password"}`, "invalid stored bootstrap username", false},
		{"unreadable credentials", "operator", "", "", "is a directory", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("OWLCRON_ADMIN_USERNAME", tt.username)
			t.Setenv("OWLCRON_ADMIN_PASSWORD", tt.password)
			e := jobTestEngine(t)
			path := filepath.Join(e.config.StorageBaseDir, "bootstrap-admin.json")
			switch {
			case tt.directory:
				if err := os.Mkdir(path, 0700); err != nil {
					t.Fatal(err)
				}
			case tt.file != "":
				if err := os.WriteFile(path, []byte(tt.file), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := e.ensureDefaultAdmin(); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("invalid bootstrap returned %v, want %q", err, tt.want)
			}
			users, err := e.ListUsersFromStorage()
			if err != nil || len(users) != 0 {
				t.Fatalf("rejected bootstrap added an account: %v, %v", len(users), err)
			}
		})
	}
}

func TestBootstrapDoesNotReplaceAnExistingAccountAfterIndexLoss(t *testing.T) {
	t.Setenv("OWLCRON_ADMIN_USERNAME", "operator")
	t.Setenv("OWLCRON_ADMIN_PASSWORD", "")
	e := jobTestEngine(t)
	const id = "operator"
	path := filepath.Join(e.config.StorageBaseDir, "bootstrap-admin.json")
	for _, admin := range []bool{false, true} {
		assertBootstrapDuplicatePreserved(t, e, path, admin)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale bootstrap credential was not removed: %v", err)
	}
	users, err := e.ListUsersFromStorage()
	if err != nil || len(users) != 1 || users[0].ID != id || !users[0].Privileges["admin"] {
		t.Fatalf("existing administrator not indexed: %d, %v", len(users), err)
	}
}

func assertBootstrapDuplicatePreserved(t *testing.T, e *Engine, path string, admin bool) {
	t.Helper()
	const id = "operator"
	hash, err := e.HashPassword("original-account-password")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(map[string]any{"id": id, "username": id, "password": hash, "enabled": true, "privileges": map[string]bool{"admin": admin}})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.storage.Put(t.Context(), "users:"+id, raw); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(`{"username":"operator","password":"test-operator-password"}`), 0600); err != nil {
		t.Fatal(err)
	}
	err = e.ensureDefaultAdmin()
	if admin && err != nil {
		t.Fatal(err)
	}
	if !admin && (err == nil || !strings.Contains(err.Error(), "without administrator access")) {
		t.Fatalf("non-admin collision = %v", err)
	}
	got, err := e.storage.Get(t.Context(), "users:"+id)
	if err != nil || string(got) != string(raw) {
		t.Fatalf("bootstrap exchanged a preexisting account: %v", err)
	}
}
