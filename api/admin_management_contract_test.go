package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestAPIKeyEditKeepsItsIdentityAndDeleteRemovesItsListEntry(t *testing.T) {
	e, handler := securityServer(t)
	admin := addSecurityUser(t, e, "key-manager", types.Privileges{"admin": true})
	key := &types.APIKey{
		ID: "maintenance-key", Key: "local-fixture-only", Title: "Maintenance",
		Created: 123, Enabled: true, Privileges: types.Privileges{"run_events": true},
	}
	if err := e.SaveAPIKeyToStorage(key); err != nil {
		t.Fatal(err)
	}
	edited := securityRequest(t, handler, "/api/app/update_api_key", `{"id":"maintenance-key","title":"Read only","active":0,"privileges":{"run_events":0}}`, admin)
	if edited["code"] != float64(0) || edited["id"] != key.ID {
		t.Fatalf("API key edit = %+v", edited)
	}
	saved, err := e.LoadAPIKeyFromStorage(key.ID)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Title != "Read only" || saved.Enabled || saved.Privileges["run_events"] || saved.Created != key.Created || saved.Key != key.Key {
		t.Fatal("updating an API key changed its identity or did not apply the requested state")
	}
	deleted := securityRequest(t, handler, "/api/app/delete_api_key", `{"id":"maintenance-key"}`, admin)
	if deleted["code"] != float64(0) || deleted["id"] != key.ID {
		t.Fatalf("API key delete = %+v", deleted)
	}
	if _, err := e.LoadAPIKeyFromStorage(key.ID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("deleted API key remains readable: %v", err)
	}
	if keys, err := e.ListAPIKeysFromStorage(); err != nil || len(keys) != 0 {
		t.Fatalf("deleted API key remains indexed: count=%d, %v", len(keys), err)
	}
}

func TestAPIKeyManagementRejectsMissingAndUnknownRecords(t *testing.T) {
	e, handler := securityServer(t)
	admin := addSecurityUser(t, e, "key-manager", types.Privileges{"admin": true})
	for _, tc := range []struct{ endpoint, body, want string }{
		{"update_api_key", `{"title":"No ID"}`, "api key id is required"},
		{"update_api_key", `{"id":"unknown","title":"Unknown key"}`, "API key not found"},
		{"delete_api_key", `{}`, "Missing api key id"},
		{"get_api_key", `{}`, "Missing api key id"},
		{"get_api_key", `{"id":"unknown"}`, "API key not found"},
	} {
		reply := securityRequest(t, handler, "/api/app/"+tc.endpoint, tc.body, admin)
		if reply["code"] == float64(0) || reply["description"] != tc.want {
			t.Fatalf("%s response = %+v, want %q", tc.endpoint, reply, tc.want)
		}
	}
}

func TestAdminUserListingReportsTotalAndOmitsPasswords(t *testing.T) {
	e, handler := securityServer(t)
	admin := addSecurityUser(t, e, "user-manager", types.Privileges{"admin": true})
	alice := &types.User{ID: "alice-fixture", Username: "alice", Password: "fixture-hash", Email: "alice@example.test", Enabled: true}
	if err := e.SaveUserToStorage(alice); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body string
		rows int
	}{
		{`{"offset":"0","limit":"1"}`, 1},
		{`{"offset":-5,"limit":10001}`, 3},
		{`{"offset":500,"limit":1}`, 0},
	} {
		reply := securityRequest(t, handler, "/api/user/admin_get_users", tc.body, admin)
		rows, ok := reply["rows"].([]any)
		info, infoOK := reply["list"].(map[string]any)
		if reply["code"] != float64(0) || !ok || !infoOK || len(rows) != tc.rows || info["length"] != float64(3) {
			t.Fatalf("user page %s = %+v", tc.body, reply)
		}
		for _, raw := range rows {
			assertUserViewOmitsPassword(t, raw)
		}
	}
	got := securityRequest(t, handler, "/api/user/admin_get_user", `{"username":"alice"}`, admin)
	assertUserViewOmitsPassword(t, got["user"])
	if missing := securityRequest(t, handler, "/api/user/admin_get_user", `{"username":"missing"}`, admin); missing["description"] != "User not found" {
		t.Fatalf("missing user response = %+v", missing)
	}
}

func assertUserViewOmitsPassword(t *testing.T, raw any) {
	t.Helper()
	record, ok := raw.(map[string]any)
	username, hasUsername := record["username"].(string)
	if !ok || !hasUsername || username == "" {
		t.Fatal("user response lacks an account record")
	}
	if _, ok := record["password"]; ok {
		t.Fatal("user response includes an account password")
	}
}

func TestEventQueueFlushReportsRemovedRunsAndClearsThePersistentQueue(t *testing.T) {
	e, handler, event := queueEventRequestFixture(t)
	admin := addSecurityUser(t, e, "queue-manager", types.Privileges{"admin": true})
	assertQueuedRun(t, securityRequest(t, handler, "/api/app/run_event", `{"id":"sample"}`, admin))
	flushed := securityRequest(t, handler, "/api/app/flush_event_queue", `{"id":"sample"}`, admin)
	if flushed["code"] != float64(0) || flushed["flushed"] != float64(1) || flushed["id"] != event.ID {
		t.Fatalf("flush event queue = %+v", flushed)
	}
	if pending := readQueuedRuns(t, e, event.ID); len(pending) != 0 {
		t.Fatalf("queue flush left %d persistent items", len(pending))
	}
	again := securityRequest(t, handler, "/api/app/flush_event_queue?id=sample", `{}`, admin)
	if again["code"] != float64(0) || again["flushed"] != float64(0) {
		t.Fatalf("flush empty event queue = %+v", again)
	}
}

func TestCORSSameOriginPreflightAndExplicitAPICredentials(t *testing.T) {
	for _, tc := range []struct {
		method, origin, header, credentials string
		status                              int
	}{
		{http.MethodOptions, "https://owlcron.test", "", "true", http.StatusNoContent},
		{http.MethodPost, "https://owlcron.test", "", "true", http.StatusAccepted},
		{http.MethodPost, "https://console.test", "local-fixture-key", "", http.StatusAccepted},
	} {
		request := httptest.NewRequest(tc.method, "https://owlcron.test/api/app/status", nil)
		request.Header.Set("Origin", tc.origin)
		if tc.header != "" {
			request.Header.Set("X-API-Key", tc.header)
		}
		response := httptest.NewRecorder()
		called := false
		CORS(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			called = true
			w.WriteHeader(http.StatusAccepted)
		})).ServeHTTP(response, request)
		if response.Code != tc.status || called != (tc.method != http.MethodOptions) {
			t.Fatalf("%s %s response status=%d called=%v", tc.method, tc.origin, response.Code, called)
		}
		if response.Header().Get("Access-Control-Allow-Origin") != tc.origin || response.Header().Get("Access-Control-Allow-Credentials") != tc.credentials || response.Header().Get("Vary") != "Origin" {
			t.Fatalf("%s %s response headers = %v", tc.method, tc.origin, response.Header())
		}
	}
}
