package api

import (
	"strings"
	"testing"

	"github.com/soulteary/owlcron/engine"
	"github.com/soulteary/owlcron/types"
)

func TestAbortEventStopsMatchingJobsAndLeavesTheOthersRunning(t *testing.T) {
	e, handler := securityServer(t)
	ids, _ := launchUpdateFixtureJobs(t, e)
	session := addSecurityUser(t, e, "event-operator", types.Privileges{"abort_events": true})
	response := securityRequest(t, handler, "/api/app/abort_event", `{"id":"alpha"}`, session)
	if response["code"] != float64(0) || response["aborted_jobs"] != float64(1) {
		t.Fatalf("abort event response = %+v", response)
	}
	assertAbortedJob(t, e, ids["alpha"], "Event aborted via API")
	if beta := e.GetActiveJobs()[ids["beta"]]; beta == nil || beta.AbortReason != "" {
		t.Fatalf("unmatched job changed: %+v", beta)
	}

	response = securityRequest(t, handler, "/api/app/abort_job", `{"id":"`+ids["beta"]+`","reason":"Operator requested stop"}`, session)
	if response["code"] != float64(0) {
		t.Fatalf("abort job response = %+v", response)
	}
	assertAbortedJob(t, e, ids["beta"], "Operator requested stop")
}

func TestBulkAbortDeduplicatesIDsAndReportsTheNumberOfJobsStopped(t *testing.T) {
	e, handler := securityServer(t)
	ids, _ := launchUpdateFixtureJobs(t, e)
	session := addSecurityUser(t, e, "job-operator", types.Privileges{"abort_events": true})
	body := `{"ids":["` + ids["alpha"] + `","` + ids["alpha"] + `","` + ids["beta"] + `"]}`
	response := securityRequest(t, handler, "/api/app/abort_jobs", body, session)
	if response["code"] != float64(0) || response["aborted"] != float64(2) || response["count"] != float64(2) {
		t.Fatalf("abort jobs response = %+v", response)
	}
	for _, id := range ids {
		assertAbortedJob(t, e, id, "Aborted via API")
	}
}

func assertAbortedJob(t *testing.T, e *engine.Engine, id, want string) {
	t.Helper()
	awaitFixtureJobCompletion(t, e, id)
	job, ok := e.LookupJob(id)
	if !ok || !job.Complete || job.Code == 0 || !strings.Contains(job.AbortReason, want) {
		t.Fatalf("job %s = %+v, want completed abort with reason %q", id, job, want)
	}
}
