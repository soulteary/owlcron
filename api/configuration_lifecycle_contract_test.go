package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestConfigurationCreationGeneratesIDsAndProtectsExistingRecords(t *testing.T) {
	e, router := securityServer(t)
	session := addSecurityUser(t, e, "configuration-owner", types.Privileges{"admin": true})
	for _, tc := range []struct{ resource, prefix, data, invalid string }{
		{"category", "categories", `"title":"Maintenance"`, `"title":""`},
		{"plugin", "plugins", `"title":"Runner","command":"/bin/true"`, `"title":"Runner","command":""`},
		{"server_group", "server_groups", `"title":"Worker pool","regexp":"^worker"`, `"title":"Worker pool","regexp":"["`},
		{"api_key", "api_keys", `"title":"Reporter","enabled":true`, `"title":""`},
	} {
		t.Run(tc.resource, func(t *testing.T) {
			path := "/api/app/create_" + tc.resource
			reply := securityRequest(t, router, path, "{"+tc.data+"}", session)
			id, ok := reply["id"].(string)
			if reply["code"] != float64(0) || !ok || id == "" {
				t.Fatalf("create generated resource = %+v", reply)
			}
			recordKey := tc.prefix + ":" + id
			before, err := e.GetStorage().Get(t.Context(), recordKey)
			if err != nil {
				t.Fatal(err)
			}
			if duplicate := securityRequest(t, router, path, `{"id":"`+id+`",`+tc.data+`}`, session); duplicate["code"] == float64(0) {
				t.Fatalf("duplicate resource identifier accepted: %+v", duplicate)
			}
			if invalid := securityRequest(t, router, path, "{"+tc.invalid+"}", session); invalid["code"] == float64(0) {
				t.Fatalf("invalid configuration accepted: %+v", invalid)
			}
			after, err := e.GetStorage().Get(t.Context(), recordKey)
			if err != nil || string(after) != string(before) {
				t.Fatalf("failed operations changed existing resource: %v", err)
			}
		})
	}
}

func TestConfigurationMutationsRejectUnsupportedMethodsAndMalformedJSON(t *testing.T) {
	e, _ := securityServer(t)
	server := NewServer(e, zap.NewNop())
	for _, tc := range []struct {
		name, malformed string
		handler         http.HandlerFunc
	}{
		{"create plugin", "Invalid request", server.handleCreatePlugin},
		{"update plugin", "unexpected end of JSON input", server.handleUpdatePlugin},
		{"delete plugin", "Invalid request", server.handleDeletePlugin},
		{"create group", "Invalid request", server.handleCreateServerGroup},
		{"update group", "unexpected end of JSON input", server.handleUpdateServerGroup},
		{"delete group", "Invalid request", server.handleDeleteServerGroup},
		{"create category", "Invalid request", server.handleCreateCategory},
		{"update category", "unexpected end of JSON input", server.handleUpdateCategory},
		{"delete category", "Invalid request", server.handleDeleteCategory},
		{"create event", "Invalid request", server.handleCreateEvent},
		{"update event", "invalid JSON request", server.handleUpdateEvent},
		{"delete event", "Invalid request", server.handleDeleteEvent},
		{"create user", "Invalid request", server.handleUserCreate},
		{"update user", "Invalid request", server.handleAdminUpdateUser},
		{"update own user", "Invalid request", server.handleUpdateOwnUser},
		{"delete user", "Invalid request", server.handleAdminDeleteUser},
		{"create key", "Invalid request", server.handleCreateAPIKey},
		{"update key", "Invalid request", server.handleUpdateAPIKey},
		{"delete key", "Invalid request", server.handleDeleteAPIKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertConfigurationRequestError(t, tc.handler, http.MethodGet, "", "Method not allowed")
			assertConfigurationRequestError(t, tc.handler, http.MethodPost, "{", tc.malformed)
		})
	}
}

func assertConfigurationRequestError(t *testing.T, handler http.HandlerFunc, method, body, want string) {
	t.Helper()
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(method, "/fixture", strings.NewReader(body)))
	var reply struct {
		Code        int    `json:"code"`
		Description string `json:"description"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil || reply.Code == 0 || !strings.Contains(strings.ToLower(reply.Description), strings.ToLower(want)) {
		t.Fatalf("%s %s response = %s (%v), want %q", method, body, w.Body.String(), err, want)
	}
}

func TestInvalidEventPatchesDoNotChangeTheScheduledEvent(t *testing.T) {
	e, router, event := queueEventRequestFixture(t)
	admin := addSecurityUser(t, e, "schedule-owner", types.Privileges{"admin": true})
	for _, tc := range []struct{ body, want string }{
		{`{"id":"absent","title":"Changed"}`, "Event not found"},
		{`{"id":"sample","timeout":"soon"}`, "Invalid event data"},
		{`{"id":"sample","timeout":-1}`, "timeout"},
		{`{"id":"sample","params":{"unexpected":"value"}}`, "unknown plugin parameter"},
	} {
		reply := securityRequest(t, router, "/api/app/update_event", tc.body, admin)
		description, _ := reply["description"].(string)
		if reply["code"] == float64(0) || !strings.Contains(description, tc.want) {
			t.Fatalf("patch %s = %+v", tc.body, reply)
		}
	}
	got, ok := e.GetScheduler().GetEvent(event.ID)
	if !ok || got.Title != event.Title || got.Timeout != event.Timeout || got.Params["message"] != event.Params["message"] {
		t.Fatalf("event mutated after invalid patches: %+v", got)
	}
}
