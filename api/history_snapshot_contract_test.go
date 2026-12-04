package api

import (
	"encoding/json"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestHistoryMergesCachedJobsAndFiltersArchivedResults(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "history-owner", types.Privileges{"admin": true})
	for _, id := range []string{"job-a", "job-b", "retired"} {
		job := &types.Job{ID: id, Event: "reports", TimeStart: 100, TimeEnd: 110, Complete: true}
		raw, err := json.Marshal(job)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.GetStorage().Put(t.Context(), "jobs:"+id, raw); err != nil {
			t.Fatal(err)
		}
		if err := storage.HistoryUpsert(t.Context(), e.GetStorage(), job); err != nil {
			t.Fatal(err)
		}
		if id != "job-a" {
			job.Description = "cached result"
			e.AddDeadJob(job)
		}
	}
	if err := e.GetStorage().Put(t.Context(), "deleted_jobs:retired", []byte(`{"deleted":true}`)); err != nil {
		t.Fatal(err)
	}
	reply := securityRequest(t, router, "/api/app/get_history", `{"offset":-1,"limit":0}`, admin)
	rows, ok := reply["rows"].([]any)
	if reply["code"] != float64(0) || !ok || len(rows) != 2 {
		t.Fatalf("merged job history = %+v", reply)
	}
	assertHistoryRowSnapshot(t, rows[0], "job-b", "cached result")
	assertHistoryRowSnapshot(t, rows[1], "job-a", "")
	page := securityRequest(t, router, "/api/app/get_history", `{"offset":20,"limit":3}`, admin)
	empty, ok := page["rows"].([]any)
	if page["code"] != float64(0) || !ok || len(empty) != 0 {
		t.Fatalf("history beyond the end = %+v", page)
	}
}

func assertHistoryRowSnapshot(t *testing.T, row any, id, description string) {
	t.Helper()
	object, ok := row.(map[string]any)
	if !ok || object["id"] != id || object["action"] != "job_complete" {
		t.Fatalf("unexpected history row: %+v", row)
	}
	got, _ := object["description"].(string)
	if got != description {
		t.Fatalf("history for %s has description %q, want %q", id, got, description)
	}
}

func TestHistoryEndpointReportsInvalidIndexAndDoesNotReturnPartialRows(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "history-diagnostics", types.Privileges{"admin": true})
	if err := e.GetStorage().Put(t.Context(), "history/completed/malformed-key~", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	for _, endpoint := range []string{"get_history", "get_event_history"} {
		reply := securityRequest(t, router, "/api/app/"+endpoint, `{"id":"reports"}`, admin)
		assertAPIRejection(t, reply, "Failed to load history")
		if reply["rows"] != nil {
			t.Fatalf("invalid history index returned partial rows: %+v", reply)
		}
	}
}
