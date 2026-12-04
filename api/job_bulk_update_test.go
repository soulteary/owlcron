package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/engine"
	"github.com/soulteary/owlcron/types"
)

func launchUpdateFixtureJobs(t *testing.T, e *engine.Engine) (map[string]string, func()) {
	t.Helper()
	dir := t.TempDir()
	done := filepath.Join(dir, "finish")
	program := filepath.Join(dir, "paused.sh")
	const script = "#!/bin/sh\nwhile [ ! -f \"$1\" ]; do sleep 0.05; done\nprintf '%s\\n' '{\"complete\":1,\"code\":0}'\n"
	if err := os.WriteFile(program, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	finish := func() {
		if err := os.WriteFile(done, nil, 0600); err != nil {
			t.Error(err)
		}
	}
	plugin := &types.Plugin{ID: "paused_fixture", Title: "Paused fixture", Enabled: true, Command: "/bin/sh " + program + " " + done}
	if err := e.GetJobManager().SavePluginToStorage(plugin); err != nil {
		t.Fatal(err)
	}
	jobs := map[string]string{}
	for _, eventID := range []string{"alpha", "beta"} {
		event := &types.Event{ID: eventID, Title: eventID, Enabled: true, Plugin: plugin.ID, Target: "local", MaxChildren: 1}
		ids, err := e.GetJobManager().LaunchJobWithIDs(event, time.Now().Unix())
		if err != nil || len(ids) != 1 {
			t.Fatalf("launch %s = %v, %v", eventID, ids, err)
		}
		jobs[eventID] = ids[0]
	}
	t.Cleanup(func() {
		finish()
		for _, id := range jobs {
			awaitFixtureJobCompletion(t, e, id)
		}
	})
	return jobs, finish
}

func TestUpdateJobsUsesSelectorsAndPreservesUnmatchedJobs(t *testing.T) {
	e, handler := securityServer(t)
	ids, _ := launchUpdateFixtureJobs(t, e)
	admin := addSecurityUser(t, e, "updatejobsadmin", types.Privileges{"admin": true})
	for _, tc := range []struct {
		body string
		want int
	}{
		{`{"event":"alpha","updates":{"title":"Updated A","progress":0.5}}`, 1},
		{`{"ids":["` + ids["beta"] + `","` + ids["beta"] + `"],"progress":0.25}`, 1},
		{`{"id":"` + ids["beta"] + `","event":"alpha","progress":0.9}`, 0},
	} {
		reply := securityRequest(t, handler, "/api/app/update_jobs", tc.body, admin)
		if reply["code"] != float64(0) || reply["updated"] != float64(tc.want) {
			t.Fatalf("update %s = %+v", tc.body, reply)
		}
	}
	active := e.GetActiveJobs()
	alpha, beta := active[ids["alpha"]], active[ids["beta"]]
	if alpha == nil || alpha.EventTitle != "Updated A" || alpha.Progress != .5 || beta == nil || beta.EventTitle != "beta" || beta.Progress != .25 {
		t.Fatalf("matched and unmatched jobs changed unexpectedly: alpha=%+v beta=%+v", alpha, beta)
	}
}

func TestUpdateJobsRejectsInvalidRequestsBeforeMutation(t *testing.T) {
	e, handler := securityServer(t)
	ids, _ := launchUpdateFixtureJobs(t, e)
	admin := addSecurityUser(t, e, "invalidupdateadmin", types.Privileges{"admin": true})
	for _, tc := range []struct{ path, payload string }{
		{"update_jobs", `{"progress":0.25}`},
		{"update_jobs", `{"event":"alpha","updates":{"progress":2}}`},
		{"update_jobs", `{`},
		{"update_job", `{"id":"` + ids["beta"] + `","timeout":-1}`},
		{"update_job", `{"title":"Unexpected title"}`},
	} {
		reply := securityRequest(t, handler, "/api/app/"+tc.path, tc.payload, admin)
		if reply["code"] == float64(0) {
			t.Fatalf("accepted invalid %s: %s", tc.path, tc.payload)
		}
	}
	for _, id := range ids {
		if got := e.GetActiveJobs()[id]; got == nil || got.Progress != 0 {
			t.Fatalf("invalid request mutated %s: %+v", id, got)
		}
	}
	request := httptest.NewRequest(http.MethodGet, "/api/app/update_jobs?event=alpha", nil)
	request.Header.Set("X-Session-ID", admin)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code < 400 && !strings.Contains(response.Body.String(), "POST required for mutations") {
		t.Fatalf("unexpected method response = %d %s", response.Code, response.Body.String())
	}
}

func awaitFixtureJobCompletion(t *testing.T, e *engine.Engine, id string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if job, ok := e.LookupJob(id); ok && job.Complete {
			if _, active := e.GetActiveJobs()[id]; !active {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("fixture job %s did not complete", id)
}

func TestJobStatusTransitionsFromActiveToCompleted(t *testing.T) {
	e, handler := securityServer(t)
	ids, finish := launchUpdateFixtureJobs(t, e)
	admin := addSecurityUser(t, e, "jobstatusadmin", types.Privileges{"admin": true})
	request := `{"id":"` + ids["alpha"] + `"}`
	status := securityRequest(t, handler, "/api/app/get_job_status", request, admin)
	if status["code"] != float64(0) || status["complete"] != false {
		t.Fatalf("active job status = %+v", status)
	}
	finish()
	awaitFixtureJobCompletion(t, e, ids["alpha"])
	status = securityRequest(t, handler, "/api/app/get_job_status", request, admin)
	if status["code"] != float64(0) || status["complete"] != true {
		t.Fatalf("completed job status = %+v", status)
	}
	for _, invalid := range []string{`{}`, `{"id":"missing-job"}`} {
		if reply := securityRequest(t, handler, "/api/app/get_job_status", invalid, admin); reply["code"] == float64(0) {
			t.Fatalf("invalid job status lookup %s = %+v", invalid, reply)
		}
	}
}
