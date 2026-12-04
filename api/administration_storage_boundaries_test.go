package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestConfigurationCreationReportsUnavailableRecordPath(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "record-directory-owner", types.Privileges{"admin": true})
	for _, tt := range []struct {
		name, endpoint, key, record, want string
	}{
		{"category", "create_category", "categories:fixture", `{"id":"fixture","title":"Fixture"}`, "Failed to check category"},
		{"plugin", "create_plugin", "plugins:fixture", `{"id":"fixture","title":"Fixture","command":"/bin/true"}`, "Failed to check plugin"},
		{"group", "create_server_group", "server_groups:fixture", `{"id":"fixture","title":"Fixture","regexp":"^fixture"}`, "Failed to check server group"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(e.GetConfig().StorageBaseDir, tt.key+".json")
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
			route := "/api/app/" + tt.endpoint
			assertAPIRejection(t, securityRequest(t, router, route, tt.record, admin), tt.want)
			if info, err := os.Stat(path); err != nil || !info.IsDir() {
				t.Fatalf("failed request changed the record path: %v, %v", info, err)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			resp := securityRequest(t, router, route, tt.record, admin)
			if resp["code"] != float64(0) || resp["id"] != "fixture" {
				t.Fatalf("valid request could not retry after storage recovered: %+v", resp)
			}
		})
	}
}

func TestConfigurationCreationAndUpdateReportIndexErrors(t *testing.T) {
	for _, tt := range []struct {
		name, index, create, update string
	}{
		{"category", "categories", `{"id":"fixture","title":"Before"}`, `{"id":"fixture","title":"After"}`},
		{"plugin", "plugins", `{"id":"fixture","title":"Before","command":"/bin/true"}`, `{"id":"fixture","title":"After"}`},
		{"server_group", "server_groups", `{"id":"fixture","title":"Before","regexp":"^fixture"}`, `{"id":"fixture","title":"After"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e, router := securityServer(t)
			admin := addSecurityUser(t, e, "catalog-index-owner", types.Privileges{"admin": true})
			store := e.GetStorage()
			if err := store.Put(t.Context(), tt.index, []byte("{")); err != nil {
				t.Fatal(err)
			}
			assertAPIRejection(t, securityRequest(t, router, "/api/app/create_"+tt.name, tt.create, admin), "Failed to save")
			assertAPIRejection(t, securityRequest(t, router, "/api/app/update_"+tt.name, tt.update, admin), "Failed to update")
			if raw, err := store.Get(t.Context(), tt.index); err != nil || string(raw) != "{" {
				t.Fatalf("failed catalog operations modified an unreadable index: %q, %v", raw, err)
			}
		})
	}
}

func TestReadConfigurationRoutesReturnMissingAndMalformedRecordErrors(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "config-lookup-owner", types.Privileges{"admin": true})
	for _, tt := range []struct {
		route, key, malformed string
	}{
		{"get_plugin", "plugins:fixture", "Plugin not found"},
		{"get_category", "categories:fixture", "Failed to parse category"},
		{"get_server_group", "server_groups:fixture", "Failed to parse server group"},
		{"get_api_key", "api_keys:fixture", "API key not found"},
	} {
		t.Run(tt.route, func(t *testing.T) {
			route := "/api/app/" + tt.route
			assertAPIRejection(t, securityRequest(t, router, route, `{}`, admin), "Missing")
			assertAPIRejection(t, securityRequest(t, router, route, `{"id":"absent"}`, admin), "not found")
			if err := e.GetStorage().Put(t.Context(), tt.key, []byte("{")); err != nil {
				t.Fatal(err)
			}
			resp := securityRequest(t, router, route, `{"id":"fixture"}`, admin)
			assertAPIRejection(t, resp, tt.malformed)
		})
	}
}

func TestPublicConfigReportsNoActiveMasterBeforeStartup(t *testing.T) {
	e, router, _, _ := pendingEmailVerificationFixture(t)
	if e.GetMulti().MasterHostname != "" {
		t.Fatal("fixture unexpectedly has a master")
	}
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/app/config", nil))
	payload := strings.TrimSpace(w.Body.String())
	const prefix = "app.receiveConfig("
	const suffix = ");"
	if !strings.HasPrefix(payload, prefix) || !strings.HasSuffix(payload, suffix) {
		t.Fatalf("startup response was not sent to the browser callback: %q", payload)
	}
	var result map[string]any
	raw := strings.TrimSuffix(strings.TrimPrefix(payload, prefix), suffix)
	if err := json.Unmarshal([]byte(raw), &result); err != nil || result["code"] != "master" || result["description"] != "No master server found" || result["config"] != nil {
		t.Fatalf("unexpected pre-startup configuration: %+v, %v", result, err)
	}
	if w.Header().Get("Content-Type") != "text/javascript" || !strings.Contains(w.Header().Get("Cache-Control"), "no-store") {
		t.Fatalf("unavailable leader response has unexpected headers: %v", w.Header())
	}
}

func TestAdministrationHandlersRejectUnreadableActivityAndNotificationRequests(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "operation-log-owner", types.Privileges{"admin": true})
	if err := e.GetStorage().Put(t.Context(), "logs/activity", []byte("{")); err != nil {
		t.Fatal(err)
	}
	resp := securityRequest(t, router, "/api/app/get_activity", `{}`, admin)
	assertAPIRejection(t, resp, "Cannot read activity log")
	if resp["rows"] != nil {
		t.Fatalf("unreadable activity was reported as rows: %+v", resp)
	}
	s := NewServer(e, zap.NewNop())
	assertConfigurationRequestError(t, s.handleRetryNotification, http.MethodGet, "", "POST required")
	for _, handler := range []http.HandlerFunc{s.handleRetryNotification, s.handleGetNotifications} {
		assertConfigurationRequestError(t, handler, http.MethodPost, "{", "Invalid request")
	}
}
