package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestConfigurationReadsDistinguishUnavailableAndDamagedRecords(t *testing.T) {
	e, handler := securityServer(t)
	admin := addSecurityUser(t, e, "catalog-inspector", types.Privileges{"admin": true})
	for _, tc := range []struct{ endpoint, key, label string }{
		{"get_category", "categories:fixture", "category"},
		{"get_server_group", "server_groups:fixture", "server group"},
	} {
		t.Run(tc.endpoint, func(t *testing.T) {
			url := "/api/app/" + tc.endpoint
			assertAPIRejection(t, securityRequest(t, handler, url, `{}`, admin), "Missing "+tc.label+" id")
			assertAPIRejection(t, securityRequest(t, handler, url, `{"id":"absent"}`, admin), strings.ToUpper(tc.label[:1])+tc.label[1:]+" not found")
			if err := e.GetStorage().Put(t.Context(), tc.key, []byte("{")); err != nil {
				t.Fatal(err)
			}
			reply := securityRequest(t, handler, url, `{"id":"fixture"}`, admin)
			assertAPIRejection(t, reply, "Failed to parse "+tc.label)
			if reply["category"] != nil || reply["group"] != nil {
				t.Fatalf("invalid record returned a partial response: %+v", reply)
			}
		})
	}
}

func TestPluginIndexRejectsUnreadableListsAndInvalidRows(t *testing.T) {
	e, handler := securityServer(t)
	admin := addSecurityUser(t, e, "plugin-inspector", types.Privileges{"admin": true})
	for _, tc := range []struct{ data, want string }{
		{`{"not":"a list"}`, "Failed to load plugins"},
		{`[{"id":"fixture","title":8}]`, "Failed to parse plugins"},
	} {
		if err := e.GetStorage().Put(t.Context(), "plugins", []byte(tc.data)); err != nil {
			t.Fatal(err)
		}
		reply := securityRequest(t, handler, "/api/app/list_plugins", `{}`, admin)
		assertAPIRejection(t, reply, tc.want)
		if reply["rows"] != nil {
			t.Fatalf("damaged plugin index returned partial data: %+v", reply)
		}
	}
}

func TestJobLogDownloadChecksOffsetAndAvailabilityBeforeStreaming(t *testing.T) {
	e, handler := securityServer(t)
	admin := addSecurityUser(t, e, "log-inspector", types.Privileges{"admin": true})
	for _, id := range []string{"with-log", "missing-log"} {
		record, err := json.Marshal(&types.Job{ID: id, Event: "scheduled", Complete: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := e.GetStorage().Put(t.Context(), "jobs:"+id, record); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.GetStorage().Put(t.Context(), "job_logs:with-log", []byte("completed output")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ id, offset, want string }{
		{"with-log", "1", "Streaming download must begin at offset zero"},
		{"missing-log", "0", "not found"},
	} {
		path := fmt.Sprintf("/api/app/get_job_log?id=%s&offset=%s&stream=1&download=1", tc.id, tc.offset)
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Session-ID", admin)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		var response map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
			t.Fatalf("download error was not JSON: %s", w.Body.String())
		}
		assertAPIRejection(t, response, tc.want)
		if w.Header().Get("Content-Disposition") != "" {
			t.Fatal("download headers were sent for an unopened stream")
		}
	}
}

func TestFetchDeleteReturnsCompletedLogOnceAndKeepsRunningLog(t *testing.T) {
	e, handler := securityServer(t)
	admin := addSecurityUser(t, e, "log-owner", types.Privileges{"admin": true})
	for _, tc := range []struct {
		id       string
		complete bool
	}{
		{"running-log", false},
		{"finished-log", true},
	} {
		raw, err := json.Marshal(&types.Job{ID: tc.id, Event: "scheduled", Complete: tc.complete})
		if err != nil {
			t.Fatal(err)
		}
		if err := e.GetStorage().Put(t.Context(), "jobs:"+tc.id, raw); err != nil {
			t.Fatal(err)
		}
		if err := e.GetStorage().Put(t.Context(), "job_logs:"+tc.id, []byte(tc.id+" output")); err != nil {
			t.Fatal(err)
		}
		request := `{"id":"` + tc.id + `"}`
		fetch := securityRequest(t, handler, "/api/app/fetch_delete_job_log", request, admin)
		if tc.complete {
			if fetch["code"] != float64(0) || fetch["log"] != tc.id+" output" {
				t.Fatalf("completed log = %+v", fetch)
			}
			assertAPIRejection(t, securityRequest(t, handler, "/api/app/get_job_log", request, admin), "not found")
		} else {
			assertAPIRejection(t, fetch, "Cannot fetch and delete a running job log")
			if got := securityRequest(t, handler, "/api/app/get_job_log", request, admin); got["log"] != tc.id+" output" {
				t.Fatalf("running log changed after rejected deletion: %+v", got)
			}
		}
	}
}
