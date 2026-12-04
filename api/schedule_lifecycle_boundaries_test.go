package api

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestEventRouteGeneratesIDAndPreservesCreationTimestamp(t *testing.T) {
	e, router, _ := queueEventRequestFixture(t)
	admin := addSecurityUser(t, e, "event-route-owner", types.Privileges{"admin": true})
	const create = "/api/app/create_event"
	assertAPIRejection(t, securityRequest(t, router, create, `{"title":"","plugin":"queued","target":"local"}`, admin), "event title is required")
	before := time.Now().Unix()
	reply := securityRequest(t, router, create, `{"title":"Maintenance","plugin":"queued","target":"local","created":12,"modified":12}`, admin)
	id, _ := reply["id"].(string)
	if reply["code"] != float64(0) || id == "" || id == "sample" {
		t.Fatalf("generated event reply = %+v", reply)
	}
	assertAPIRejection(t, securityRequest(t, router, create, `{"id":"`+id+`","title":"Duplicate","plugin":"queued","target":"local"}`, admin), "Failed to create event")
	assertAPIRejection(t, securityRequest(t, router, "/api/app/get_event", `{}`, admin), "Missing event id")
	assertAPIRejection(t, securityRequest(t, router, "/api/app/get_event", `{"id":"absent"}`, admin), "Event not found")
	assertCreatedEvent(t, router, admin, id, before)
	response := securityRequest(t, router, "/api/app/delete_event/v1", `{"id":"`+id+`"}`, admin)
	if response["code"] != float64(0) {
		t.Fatalf("delete generated event = %+v", response)
	}
	assertAPIRejection(t, securityRequest(t, router, "/api/app/delete_event", `{"id":"`+id+`"}`, admin), "Event not found")
	if _, err := e.GetStorage().Get(t.Context(), "events:"+id); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("event deletion left a canonical record: %v", err)
	}
}

func assertCreatedEvent(t *testing.T, router http.Handler, session, id string, before int64) {
	t.Helper()
	response := securityRequest(t, router, "/api/app/get_event/v1", `{"id":"`+id+`"}`, session)
	row, ok := response["event"].(map[string]any)
	if response["code"] != float64(0) || !ok || row["id"] != id || row["title"] != "Maintenance" || row["created"] != float64(12) {
		t.Fatalf("created event = %+v", response)
	}
	modified, ok := row["modified"].(float64)
	if !ok || modified < float64(before) || modified > float64(time.Now().Unix()) {
		t.Fatalf("invalid event modification time: %v", row["modified"])
	}
}

func TestListEventsAndVersionedAliasApplySameCategoryScope(t *testing.T) {
	e, router := securityServer(t)
	for _, event := range []*types.Event{
		{ID: "one", Title: "Visible", Category: "allowed", Target: "local"},
		{ID: "two", Title: "Unlisted", Category: "restricted", Target: "local"},
	} {
		if err := e.GetScheduler().AddEvent(event); err != nil {
			t.Fatal(err)
		}
	}
	session := addSecurityUser(t, e, "event-list-viewer", types.Privileges{"cat_limit": true, "cat_allowed": true})
	administrator := addSecurityUser(t, e, "event-list-owner", types.Privileges{"admin": true})
	for _, path := range []string{"/api/app/list_events", "/api/app/list_events/v1"} {
		reply := securityRequest(t, router, path, `{}`, session)
		rows, ok := reply["data"].([]any)
		if reply["code"] != float64(0) || !ok || len(rows) != 1 {
			t.Fatalf("scoped event list %s = %+v", path, reply)
		}
		row, ok := rows[0].(map[string]any)
		if !ok || row["id"] != "one" || row["title"] != "Visible" {
			t.Fatalf("wrong event returned by %s: %+v", path, row)
		}
		adminReply := securityRequest(t, router, path, `{}`, administrator)
		if data, ok := adminReply["data"].([]any); !ok || len(data) != 2 || adminReply["code"] != float64(0) {
			t.Fatalf("administrator event list %s = %+v", path, adminReply)
		}
	}
}

func TestFailedEventWritesReportStorageFailureWithoutPublishingState(t *testing.T) {
	e, router, event := queueEventRequestFixture(t)
	admin := addSecurityUser(t, e, "storage-event-owner", types.Privileges{"admin": true})
	corrupt := []byte("{")
	if err := e.GetStorage().Put(t.Context(), "events", corrupt); err != nil {
		t.Fatal(err)
	}
	assertAPIRejection(t, securityRequest(t, router, "/api/app/create_event", `{"id":"new","title":"New","plugin":"queued","target":"local"}`, admin), "Failed to create event")
	assertAPIRejection(t, securityRequest(t, router, "/api/app/update_event", `{"id":"sample","title":"Changed"}`, admin), "Failed to update event")
	assertAPIRejection(t, securityRequest(t, router, "/api/app/delete_event", `{"id":"sample"}`, admin), "Failed to delete event")
	stored, found := e.GetScheduler().GetEvent(event.ID)
	if !found || stored.Title != event.Title {
		t.Fatalf("failed update or deletion changed the live schedule: %+v", stored)
	}
	if _, found := e.GetScheduler().GetEvent("new"); found {
		t.Fatal("failed creation published an event")
	}
	if raw, err := e.GetStorage().Get(t.Context(), "events"); err != nil || string(raw) != string(corrupt) {
		t.Fatalf("failed changes rewrote the unreadable index: %q, %v", raw, err)
	}
}

func TestRunEventIgnoresOverridesInReadOnlyMode(t *testing.T) {
	e, router, event := queueEventRequestFixture(t)
	readonly := addSecurityUser(t, e, "readonly-scheduler", types.Privileges{"run_events": true, "job_read_only": true})
	reply := securityRequest(t, router, "/api/app/run_event", `{"id":"sample","now":1,"timeout":1,"params":{"message":"override"}}`, readonly)
	assertQueuedRun(t, reply)
	rows := readQueuedRuns(t, e, event.ID)
	if len(rows) != 1 || rows[0].Event.Timeout != event.Timeout || rows[0].Event.Params["message"] != event.Params["message"] || rows[0].Timestamp == 1 {
		t.Fatalf("read-only overrides changed the queued job: %+v", rows)
	}
}

func TestRunEventMergesParametersWhenScheduleHasNoParameterMap(t *testing.T) {
	e, router, event := queueEventRequestFixture(t)
	event.Params = nil
	if err := e.GetScheduler().AddEvent(event); err != nil {
		t.Fatal(err)
	}
	admin := addSecurityUser(t, e, "parameter-owner", types.Privileges{"admin": true})
	assertQueuedRun(t, securityRequest(t, router, "/api/app/run_event", `{"id":"sample","params":{"message":"first parameter"}}`, admin))
	rows := readQueuedRuns(t, e, event.ID)
	if len(rows) != 1 || rows[0].Event.Params["message"] != "first parameter" {
		t.Fatalf("queued job lost its parameter override: %+v", rows)
	}
	if original, ok := e.GetScheduler().GetEvent(event.ID); !ok || original.Params != nil {
		t.Fatalf("run changed the stored event: %+v", original)
	}
}

func TestRunEventHandlerRejectsMissingAuthenticationBeforeQueuing(t *testing.T) {
	e, _, event := queueEventRequestFixture(t)
	server := NewServer(e, zap.NewNop())
	assertConfigurationRequestError(t, server.handleRunEvent, http.MethodPost, `{"id":"sample"}`, "Authentication required")
	if rows := readQueuedRuns(t, e, event.ID); len(rows) != 0 {
		t.Fatalf("request without authentication queued a job: %+v", rows)
	}
}

func TestCatalogRoutesReportUnreadableIndexesAndRecords(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "catalog-index-reader", types.Privileges{"admin": true})
	for _, tc := range []struct {
		key, route, want string
	}{
		{"plugins", "/api/app/get_plugins", "Failed to load plugins"},
		{"categories", "/api/app/get_categories", "Failed to load categories"},
		{"server_groups", "/api/app/list_server_groups", "Failed to load server groups"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			store := e.GetStorage()
			if err := store.Put(t.Context(), tc.key, []byte("{")); err != nil {
				t.Fatal(err)
			}
			assertAPIRejection(t, securityRequest(t, router, tc.route, `{}`, admin), tc.want)
			if err := store.Delete(t.Context(), tc.key); err != nil {
				t.Fatal(err)
			}
			reply := securityRequest(t, router, tc.route, `{}`, admin)
			if rows, ok := reply["rows"].([]any); !ok || len(rows) != 0 || reply["code"] != float64(0) {
				t.Fatalf("recovered catalog list = %+v", reply)
			}
		})
	}
}

func TestPluginListRejectsInvalidIndexRowWithoutReturningPartialData(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "plugin-index-reader", types.Privileges{"admin": true})
	if err := e.GetJobManager().SavePluginToStorage(&types.Plugin{ID: "available", Title: "Available", Command: "/bin/true"}); err != nil {
		t.Fatal(err)
	}
	if err := e.GetStorage().ListPush(t.Context(), "plugins", "old incompatible index field"); err != nil {
		t.Fatal(err)
	}
	reply := securityRequest(t, router, "/api/app/list_plugins", `{}`, admin)
	assertAPIRejection(t, reply, "Failed to parse plugins")
	if reply["rows"] != nil {
		t.Fatalf("partially decoded plugin list was returned: %+v", reply)
	}
}
