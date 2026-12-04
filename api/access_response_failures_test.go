package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestScopedPayloadFiltersNestedCollectionsAndLeavesOrdinaryValues(t *testing.T) {
	e, _ := securityServer(t)
	s := NewServer(e, zap.NewNop())
	if err := e.SaveServerGroupToStorage(&types.ServerGroup{ID: "public-group", Title: "Public", Regexp: "^public-host$"}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []*types.Event{
		{ID: "visible", Category: "public", Target: "public-host"},
		{ID: "hidden", Category: "public", Target: "other-host"},
	} {
		if err := e.GetScheduler().AddEvent(event); err != nil {
			t.Fatal(err)
		}
	}
	var input map[string]any
	const raw = `{
		"queue":{"visible":2,"hidden":3,"unknown":4},
		"categories":[{"id":"public"},{"id":"private"},null],
		"server_groups":[{"id":"public-group"},{"id":"private-group"},null],
		"data":{
			"jobs":{"visible":{"category":"public","target":"public-host"},"hidden":{"category":"public","target":"other-host"}},
			"rows":[{"category":"private","target":"public-host"},{"category":"public","target":"public-host"},"separator"]
		},
		"state":{"placeholder":"must be replaced"}
	}`
	if err := json.Unmarshal([]byte(raw), &input); err != nil {
		t.Fatal(err)
	}
	privileges := map[string]bool{"cat_limit": true, "cat_public": true, "grp_limit": true, "grp_public-group": true}
	got, ok := s.filterPayload(input, privileges).(map[string]any)
	if !ok {
		t.Fatalf("scoped payload is missing: %T", got)
	}
	assertRestrictedCollections(t, got)
	if state, ok := got["state"].(*types.State); !ok || state == nil {
		t.Fatalf("scoped scheduler state has unexpected type %T", got["state"])
	}
}

func assertRestrictedCollections(t *testing.T, response map[string]any) {
	t.Helper()
	row := map[string]any{"category": "public", "target": "public-host"}
	want := map[string]any{
		"queue":         map[string]any{"visible": float64(2)},
		"categories":    []any{map[string]any{"id": "public"}},
		"server_groups": []any{map[string]any{"id": "public-group"}},
		"data": map[string]any{
			"jobs": map[string]any{"visible": row},
			"rows": []any{row, "separator"},
		},
	}
	for field, expected := range want {
		if !reflect.DeepEqual(response[field], expected) {
			t.Errorf("%s = %#v, want %#v", field, response[field], expected)
		}
	}
}

func TestScopedObjectRequestsRejectAnUnrelatedGroupAndAnUnknownJob(t *testing.T) {
	e, router := securityServer(t)
	session := addSecurityUser(t, e, "runtime-reader", types.Privileges{"grp_limit": true, "grp_allowed": true})
	for _, query := range []struct{ path, data, want string }{
		{"/api/app/get_server_group", `{"id":"hidden"}`, "Server group access denied"},
		{"/api/app/get_job_details", `{"id":"missing"}`, "Job not found or access denied"},
	} {
		assertAPIRejection(t, securityRequest(t, router, query.path, query.data, session), query.want)
	}
}

func TestPluginListIgnoresStaleEntriesAndRejectsAnUnreadableCanonicalRecord(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "plugin-reader", types.Privileges{"admin": true})
	store := e.GetStorage()
	if err := e.GetJobManager().SavePluginToStorage(&types.Plugin{ID: "report", Title: "Current", Command: "/bin/true"}); err != nil {
		t.Fatal(err)
	}
	if err := store.ListPush(t.Context(), "plugins", &types.Plugin{ID: "stale", Title: "Old"}); err != nil {
		t.Fatal(err)
	}
	const route = "/api/app/get_plugins"
	reply := securityRequest(t, router, route, `{}`, admin)
	rows, ok := reply["rows"].([]any)
	if reply["code"] != float64(0) || !ok || len(rows) != 1 {
		t.Fatalf("catalog inventory returned %+v", reply)
	}
	plugin, ok := rows[0].(map[string]any)
	if !ok || plugin["id"] != "report" || plugin["title"] != "Current" {
		t.Fatalf("catalog did not return the canonical plugin: %+v", rows)
	}
	if err := store.Put(t.Context(), "plugins:report", []byte("{")); err != nil {
		t.Fatal(err)
	}
	reply = securityRequest(t, router, route, `{}`, admin)
	assertAPIRejection(t, reply, "Failed to load plugin")
	if reply["rows"] != nil {
		t.Fatalf("failed catalog lookup returned partial rows: %+v", reply)
	}
}

func TestPluginListRejectsMalformedIndexEntries(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "plugin-manager", types.Privileges{"admin": true})
	if err := e.GetStorage().Put(t.Context(), "plugins", []byte(`[{"id":true}]`)); err != nil {
		t.Fatal(err)
	}
	assertAPIRejection(t, securityRequest(t, router, "/api/app/get_plugins", `{}`, admin), "Failed to parse plugins")
}

func TestLoginAdmissionHonorsWorkLimitAndCanceledRequests(t *testing.T) {
	s, h := loginSecurityFixture(t)
	releases := make([]func(), s.engine.GetConfig().LoginMaxConcurrent)
	for i := range releases {
		release, wait := s.loginLimiter.acquire("192.0.2.2", "proxyuser")
		if wait != 0 {
			t.Fatalf("fixture could only hold %d password work slots", i)
		}
		releases[i] = release
		t.Cleanup(release)
	}
	blocked := loginSecurityRequest(h, "192.0.2.1:4321", "", "")
	if blocked.Code != http.StatusTooManyRequests || blocked.Header().Get("Retry-After") == "" || len(blocked.Result().Cookies()) != 0 {
		t.Fatalf("worker saturation returned %d, headers %v", blocked.Code, blocked.Header())
	}
	for _, release := range releases {
		release()
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequestWithContext(cancelled, http.MethodPost, "/api/user/login", strings.NewReader(`{"username":"proxyuser","password":"valid-password-123"}`))
	req.RemoteAddr = "192.0.2.3:4321"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if len(rec.Result().Cookies()) != 0 || rec.Body.Len() != 0 {
		t.Fatalf("canceled request produced a login response: status %d, %s", rec.Code, rec.Body.String())
	}
}
