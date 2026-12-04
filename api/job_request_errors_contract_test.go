package api

import (
	"net/http"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestJobEndpointsRejectMissingIdentifiersAndSelectors(t *testing.T) {
	e, handler := securityServer(t)
	admin := addSecurityUser(t, e, "job-administrator", types.Privileges{"admin": true})
	for _, tt := range []struct{ operation, payload, want string }{
		{"get_job_details", `{}`, "Missing job id"},
		{"get_job_status", `{"id":"absent"}`, "Job not found"},
		{"get_log_watch_auth", `{}`, "Missing job id"},
		{"get_log_watch_auth", `{"id":"absent"}`, "Job not found"},
		{"get_live_job_log", `{}`, "Missing job id"},
		{"get_event_history", `{}`, "Missing event id"},
		{"abort_jobs", `{}`, "job ids or a job selector are required"},
		{"update_jobs", `{}`, "job ids or a job selector are required"},
		{"update_job", `{"id":"absent"}`, "job not found"},
		{"delete_job", `{}`, "missing job id"},
		{"flush_event_queue", `{}`, "Missing event id"},
	} {
		t.Run(tt.operation+tt.payload, func(t *testing.T) {
			reply := securityRequest(t, handler, "/api/app/"+tt.operation, tt.payload, admin)
			assertAPIRejection(t, reply, tt.want)
			if reply["job"] != nil || reply["token"] != nil {
				t.Fatalf("invalid request exposed job state: %+v", reply)
			}
		})
	}
}

func TestJobMutationHandlersValidateMethodAndBody(t *testing.T) {
	e, _ := securityServer(t)
	s := NewServer(e, zap.NewNop())
	for _, fn := range []http.HandlerFunc{s.handleAbortJobs, s.handleUpdateJob, s.handleUpdateJobs, s.handleDeleteJob} {
		assertConfigurationRequestError(t, fn, http.MethodGet, "", "Method not allowed")
	}
	for _, fn := range []http.HandlerFunc{s.handleAbortJobs, s.handleUpdateJob, s.handleUpdateJobs, s.handleRunEvent} {
		assertConfigurationRequestError(t, fn, http.MethodPost, "{", "invalid JSON request")
	}
	assertConfigurationRequestError(t, s.handleDeleteJob, http.MethodPost, "{", "Invalid request body")
}
