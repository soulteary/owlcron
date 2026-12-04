package engine

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestAPIKeyIndexReturnsCurrentRecordsAndSkipsDeletedEntries(t *testing.T) {
	e := jobTestEngine(t)
	for _, key := range []*types.APIKey{
		{ID: "reader", Key: "reader-fixture-key", Title: "Current reader", Enabled: true},
		{ID: "disabled", Key: "disabled-fixture-key", Title: "Disabled", Enabled: false},
	} {
		if err := e.SaveAPIKeyToStorage(key); err != nil {
			t.Fatal(err)
		}
	}
	for _, entry := range []any{
		map[string]any{"id": "reader", "title": "Old reader title", "enabled": false},
		map[string]any{"id": "deleted", "key": "deleted-fixture-key", "enabled": true},
		map[string]any{"title": "Unnamed entry"},
		map[string]any{"id": "malformed", "enabled": "not a boolean"},
	} {
		if err := e.storage.ListPush(t.Context(), "api_keys", entry); err != nil {
			t.Fatal(err)
		}
	}
	assertCanonicalAPIKeyListing(t, e)
	if got, err := e.LoadAPIKeyFromStorage("reader-fixture-key"); err != nil || got.ID != "reader" {
		t.Fatalf("lookup by stored value: %+v, %v", got, err)
	}
	if _, err := e.LoadAPIKeyFromStorage("deleted-fixture-key"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("deleted credential remained available: %v", err)
	}
	if err := e.DeleteAPIKeyFromStorage("reader"); err != nil {
		t.Fatal(err)
	}
	keys, err := e.ListAPIKeysFromStorage()
	if err != nil || len(keys) != 1 || keys[0].ID != "disabled" || keys[0].Enabled {
		t.Fatalf("list after deletion = %+v, %v", keys, err)
	}
}

func assertCanonicalAPIKeyListing(t *testing.T, e *Engine) {
	t.Helper()
	keys, err := e.ListAPIKeysFromStorage()
	if len(keys) != 2 || err != nil {
		t.Fatalf("list API keys = %d, %v", len(keys), err)
	}
	i := slices.IndexFunc(keys, func(key *types.APIKey) bool { return key.ID == "reader" })
	if i < 0 || !keys[i].Enabled || keys[i].Title != "Current reader" {
		t.Fatalf("list did not return the canonical key: %+v", keys)
	}
}

func TestCredentialLookupsReportDamagedCanonicalRecords(t *testing.T) {
	e := jobTestEngine(t)
	key := &types.APIKey{ID: "reader", Key: "reader-fixture-key", Title: "Reader"}
	if err := e.SaveAPIKeyToStorage(key); err != nil {
		t.Fatal(err)
	}
	invalid := []byte("not JSON")
	if err := e.storage.Put(t.Context(), "api_keys:reader", invalid); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{key.ID, key.Key} {
		if _, err := e.LoadAPIKeyFromStorage(id); err == nil || errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("damaged canonical API key %q: %v", id, err)
		}
	}
	if _, err := e.ListAPIKeysFromStorage(); err == nil {
		t.Fatal("list hid unreadable canonical API key")
	}
	for _, key := range []string{"users:reader", "sessions:current"} {
		if err := e.storage.Put(t.Context(), key, invalid); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.LoadUserFromStorage("reader"); err == nil || !strings.Contains(err.Error(), "unmarshal user") {
		t.Fatalf("damaged user = %v", err)
	}
	if _, err := e.LoadSessionFromStorage("current"); err == nil || !strings.Contains(err.Error(), "unmarshal session") {
		t.Fatalf("damaged session = %v", err)
	}
}

func TestSessionCreationRequiresCurrentPasswordRevisionAndActiveUser(t *testing.T) {
	e := jobTestEngine(t)
	user := &types.User{ID: "reader", Username: "reader", Password: "stored-fixture-revision", Enabled: true}
	if err := e.SaveUserToStorage(user); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id, userID, revision string
		want                 string
	}{
		{"unknown", "missing-user", "", "not found"},
		{"stale", user.ID, "previous-fixture-revision", "password changed"},
	} {
		session := &types.Session{ID: tc.id, UserID: tc.userID, Expires: time.Now().Add(time.Hour).Unix(), Data: map[string]any{"password_revision": tc.revision}}
		if err := e.SaveSessionToStorage(session); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("save stale session %s: %v", tc.id, err)
		}
		if _, err := e.LoadSessionFromStorage(tc.id); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("invalid session persisted %s: %v", tc.id, err)
		}
	}
	user.Enabled = false
	if err := e.SaveUserToStorage(user); err != nil {
		t.Fatal(err)
	}
	if err := e.SaveSessionToStorage(&types.Session{ID: "disabled", UserID: user.ID}); err == nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatalf("disabled account session = %v", err)
	}
}
