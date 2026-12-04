package api

import (
	"regexp"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestLimitedUsersSeeOnlyTheirServerGroupsAndMatchingHosts(t *testing.T) {
	e, router := securityServer(t)
	host := e.Hostname()
	for _, group := range []*types.ServerGroup{
		{ID: "visible", Title: "Visible hosts", Regexp: "^" + regexp.QuoteMeta(host) + "$"},
		{ID: "outside", Title: "Outside hosts", Regexp: "^unused-fixture$"},
	} {
		if err := e.SaveServerGroupToStorage(group); err != nil {
			t.Fatal(err)
		}
	}
	allowed := addSecurityUser(t, e, "matching-viewer", types.Privileges{"grp_limit": true, "grp_visible": true})
	limited := addSecurityUser(t, e, "outside-viewer", types.Privileges{"grp_limit": true, "grp_outside": true})
	reply := securityRequest(t, router, "/api/app/list_server_groups", `{}`, allowed)
	rows, ok := reply["rows"].([]any)
	if reply["code"] != float64(0) || !ok || len(rows) != 1 {
		t.Fatalf("scoped groups = %+v", reply)
	}
	group, ok := rows[0].(map[string]any)
	if !ok || group["id"] != "visible" {
		t.Fatalf("wrong group was listed: %+v", rows)
	}
	assertServerListCount(t, securityRequest(t, router, "/api/app/list_servers", `{}`, allowed), host, 1)
	assertServerListCount(t, securityRequest(t, router, "/api/app/get_servers", `{}`, limited), host, 0)
}

func assertServerListCount(t *testing.T, reply map[string]any, host string, want int) {
	t.Helper()
	servers, ok := reply["servers"].(map[string]any)
	if reply["code"] != float64(0) || !ok || len(servers) != want || (want != 0 && servers[host] == nil) {
		t.Fatalf("scoped servers = %+v", reply)
	}
}

func TestPluginListUsesCanonicalRowsAndRejectsDamagedMetadata(t *testing.T) {
	e, router := securityServer(t)
	session := addSecurityUser(t, e, "plugin-manager", types.Privileges{"admin": true})
	plug := &types.Plugin{ID: "current", Title: "Indexed title", Command: "/bin/true"}
	if err := e.GetJobManager().SavePluginToStorage(plug); err != nil {
		t.Fatal(err)
	}
	if err := e.GetStorage().ListPush(t.Context(), "plugins", &types.Plugin{ID: "missing"}); err != nil {
		t.Fatal(err)
	}
	if err := e.GetStorage().Put(t.Context(), "plugins:current", []byte(`{"id":"current","title":"Canonical title","command":"/bin/true"}`)); err != nil {
		t.Fatal(err)
	}
	reply := securityRequest(t, router, "/api/app/list_plugins", `{}`, session)
	rows, ok := reply["rows"].([]any)
	if !ok || len(rows) != 1 {
		t.Fatalf("plugin list = %+v", reply)
	}
	row, ok := rows[0].(map[string]any)
	if !ok || row["title"] != "Canonical title" {
		t.Fatalf("list used stale index fields: %+v", rows)
	}
	if err := e.GetStorage().Put(t.Context(), "plugins:current", []byte("{")); err != nil {
		t.Fatal(err)
	}
	reply = securityRequest(t, router, "/api/app/list_plugins", `{}`, session)
	text, _ := reply["description"].(string)
	if reply["code"] == float64(0) || !strings.Contains(text, "Failed to load plugin") {
		t.Fatalf("damaged canonical plugin = %+v", reply)
	}
}

func TestNotificationFiltersReportInvalidLimitsAndUnknownRetryRecords(t *testing.T) {
	e, router := securityServer(t)
	session := addSecurityUser(t, e, "notification-owner", types.Privileges{"admin": true})
	for _, tc := range []struct{ suffix, body, want string }{
		{"get_notifications", `{"state":"unknown"}`, "Invalid notification state"},
		{"get_notifications", `{"limit":"not numeric"}`, "Limit must be between 1 and 1000"},
		{"get_notifications", `{"limit":1001}`, "Limit must be between 1 and 1000"},
		{"retry_notification", `{}`, "Missing notification id"},
		{"retry_notification", `{"id":"absent-notification"}`, "Notification cannot be retried"},
	} {
		reply := securityRequest(t, router, "/api/app/"+tc.suffix, tc.body, session)
		if reply["code"] == float64(0) || reply["description"] != tc.want {
			t.Fatalf("%s = %+v, want %q", tc.suffix, reply, tc.want)
		}
	}
	reply := securityRequest(t, router, "/api/app/get_notifications", `{"state":"pending","limit":"1"}`, session)
	rows, ok := reply["rows"].([]any)
	if reply["code"] != float64(0) || !ok || len(rows) != 0 {
		t.Fatalf("empty notification list = %+v", reply)
	}
}
