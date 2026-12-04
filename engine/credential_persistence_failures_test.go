package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestBootstrapRetriesIndexWriteWithoutResettingTheAdminPassword(t *testing.T) {
	t.Setenv("OWLCRON_ADMIN_USERNAME", "operator")
	t.Setenv("OWLCRON_ADMIN_PASSWORD", "first-fixture-password")
	e := jobTestEngine(t)
	base := e.storage
	e.storage = catalogBackendFailure{Storage: base, listKey: "users", err: storage.ErrUnsupported}
	if err := e.ensureDefaultAdmin(); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("unreadable index was ignored at bootstrap: %v", err)
	}
	if _, err := base.Get(t.Context(), "users:operator"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("bootstrap with unreadable index created an account: %v", err)
	}
	e.storage = &accountIndexFailureStorage{Storage: base, fail: true}
	if err := e.ensureDefaultAdmin(); err == nil || !strings.Contains(err.Error(), "injected user index failure") {
		t.Fatalf("interrupted index write was ignored: %v", err)
	}
	e.storage = base
	if users, err := e.ListUsersFromStorage(); err != nil || len(users) != 0 {
		t.Fatalf("interrupted bootstrap published an unindexed account: %d, %v", len(users), err)
	}
	t.Setenv("OWLCRON_ADMIN_PASSWORD", "second-fixture-password")
	if err := e.ensureDefaultAdmin(); err != nil {
		t.Fatal(err)
	}
	users, err := e.ListUsersFromStorage()
	if err != nil || len(users) != 1 || !users[0].Privileges["admin"] || !e.VerifyUserPassword(users[0], "first-fixture-password") {
		t.Fatalf("bootstrap retry did not recover the first administrator: %d, %v", len(users), err)
	}
}

func TestBootstrapRefusesToReplaceAnUnreadableCanonicalAccount(t *testing.T) {
	t.Setenv("OWLCRON_ADMIN_USERNAME", "operator")
	t.Setenv("OWLCRON_ADMIN_PASSWORD", "fixture-password")
	e := jobTestEngine(t)
	const raw = "{"
	if err := e.storage.Put(t.Context(), "users:operator", []byte(raw)); err != nil {
		t.Fatal(err)
	}
	if err := e.ensureDefaultAdmin(); err == nil || !strings.Contains(err.Error(), "unexpected end") {
		t.Fatalf("corrupt canonical account did not block bootstrap: %v", err)
	}
	if got, err := e.storage.Get(t.Context(), "users:operator"); err != nil || string(got) != raw {
		t.Fatalf("bootstrap replaced or removed the existing record: %v", err)
	}
	if _, err := os.Stat(filepath.Join(e.config.StorageBaseDir, "bootstrap-admin.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("configured credentials produced a new credential file: %v", err)
	}
}

func TestCredentialIndexesSkipStaleAliasesAndRejectUnreadableCanonicalUsers(t *testing.T) {
	ctx := t.Context()
	e := jobTestEngine(t)
	index := `["malformed",{"username":"operator"},{"id":"retired","username":"operator"},{"id":"current","username":"operator"},{"id":"current","username":"operator"}]`
	if err := e.storage.Put(ctx, "users", []byte(index)); err != nil {
		t.Fatal(err)
	}
	if err := e.storage.Put(ctx, "users:current", []byte(`{"id":"current","username":"operator","enabled":true}`)); err != nil {
		t.Fatal(err)
	}
	users, err := e.ListUsersFromStorage()
	if err != nil || len(users) != 1 || users[0].ID != "current" || !users[0].Enabled {
		t.Fatalf("user index did not select the canonical active account: %d, %v", len(users), err)
	}
	user, err := e.LoadUserByUsernameFromStorage("operator")
	if err != nil || user.ID != "current" {
		t.Fatalf("legacy aliases hid the active user: %v", err)
	}
	if err := e.storage.Put(ctx, "users:current", []byte("{")); err != nil {
		t.Fatal(err)
	}
	if user, err := e.LoadUserByUsernameFromStorage("operator"); err == nil || user != nil {
		t.Fatalf("lookup accepted an unreadable canonical user: %v", err)
	}
	if users, err := e.ListUsersFromStorage(); err == nil || users != nil {
		t.Fatalf("user inventory returned a partial result: %d, %v", len(users), err)
	}
}

func TestCredentialDeleteCannotRevealAStillIndexedKey(t *testing.T) {
	e := jobTestEngine(t)
	key := &types.APIKey{ID: "operator", Key: "fixture-key", Enabled: true}
	if err := e.SaveAPIKeyToStorage(key); err != nil {
		t.Fatal(err)
	}
	base := e.storage
	e.storage = &eventCreateFailureStorage{Storage: base, failKey: "api_keys"}
	if err := e.DeleteAPIKeyFromStorage(key.ID); err == nil {
		t.Fatal("interrupted index update was hidden")
	}
	e.storage = base
	rows, err := base.ListGet(t.Context(), "api_keys", 0, 0)
	if err != nil || len(rows) != 1 {
		t.Fatalf("test did not retain the stale key index: %d, %v", len(rows), err)
	}
	if _, err := e.LoadAPIKeyFromStorage(key.Key); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("deleted key remained usable via the old index: %v", err)
	}
	if items, err := e.ListAPIKeysFromStorage(); err != nil || len(items) != 0 {
		t.Fatalf("deleted key reappeared in inventory: %d, %v", len(items), err)
	}
}

func TestCredentialChangeRejectsAnIdentityReplacementAndAWriteFailure(t *testing.T) {
	e := jobTestEngine(t)
	user := &types.User{ID: "operator", Username: "operator", Enabled: true}
	if err := e.SaveUserToStorage(user); err != nil {
		t.Fatal(err)
	}
	replacement := *user
	replacement.Username = "renamed"
	if err := e.ChangeUserInStorage(user, &replacement); err == nil || !strings.Contains(err.Error(), "identity cannot change") {
		t.Fatalf("changing a persisted identity reported %v", err)
	}
	base := e.storage
	e.storage = &eventCreateFailureStorage{Storage: base, failKey: "users:operator"}
	replacement = *user
	replacement.Enabled = false
	if err := e.ChangeUserInStorage(user, &replacement); err == nil {
		t.Fatal("interrupted canonical account write was hidden")
	}
	e.storage = base
	got, err := e.LoadUserFromStorage("operator")
	if err != nil || got.Username != "operator" || !got.Enabled {
		t.Fatalf("rejected account change modified existing identity: %v", err)
	}
}
