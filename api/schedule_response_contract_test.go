package api

import (
	"net/http"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestSessionResumeScopesCatalogAlongsideScheduledEvents(t *testing.T) {
	e, handler := securityServer(t)
	for _, id := range []string{"allowed", "outside"} {
		if err := e.SaveCategoryToStorage(&types.Category{ID: id, Title: id, Enabled: true}); err != nil {
			t.Fatal(err)
		}
		if err := e.SaveServerGroupToStorage(&types.ServerGroup{ID: id, Title: id, Regexp: "^unavailable-fixture$"}); err != nil {
			t.Fatal(err)
		}
		if err := e.GetScheduler().AddEvent(&types.Event{ID: id, Title: id, Category: id, Target: id}); err != nil {
			t.Fatal(err)
		}
	}
	session := addSecurityUser(t, e, "scoped-operator", types.Privileges{
		"cat_limit": true, "cat_allowed": true, "grp_limit": true, "grp_allowed": true,
	})
	body := `{"session_id":"` + session + `"}`
	reply := securityRequest(t, handler, "/api/user/resume_session/v1", body, "")
	if reply["code"] != float64(0) || reply["username"] != "scoped-operator" {
		t.Fatalf("resume = %+v", reply)
	}
	for _, field := range []string{"schedule", "categories", "server_groups"} {
		items, ok := reply[field].([]any)
		if !ok || len(items) != 1 {
			t.Fatalf("resume exposed unexpected %s: %+v", field, reply[field])
		}
		row, ok := items[0].(map[string]any)
		if !ok || row["id"] != "allowed" {
			t.Fatalf("resume selected wrong %s row: %+v", field, items[0])
		}
	}
}

func TestJobAndScheduleEndpointsReportUnsupportedMethodsAndMissingJobs(t *testing.T) {
	e, handler := securityServer(t)
	server := NewServer(e, zap.NewNop())
	for _, fn := range []http.HandlerFunc{server.handleRunEvent, server.handleAbortEvent, server.handleAbortJob, server.handleFlushEventQueue, server.handleUpdateMasterState, server.handleUserLogin, server.handleUserLogout} {
		assertConfigurationRequestError(t, fn, http.MethodGet, "", "Method not allowed")
	}
	for _, fn := range []http.HandlerFunc{server.handleAbortJob, server.handleAbortEvent, server.handleUpdateMasterState} {
		assertConfigurationRequestError(t, fn, http.MethodPost, "{", "Invalid request body")
	}
	admin := addSecurityUser(t, e, "job-owner", types.Privileges{"admin": true})
	assertAPIRejection(t, securityRequest(t, handler, "/api/app/abort_job", `{"id":"missing"}`, admin), "Failed to abort job: job not found")
	if len(e.GetActiveJobs()) != 0 || len(e.GetDeadJobs()) != 0 {
		t.Fatal("abort of an unknown job created job state")
	}
}
