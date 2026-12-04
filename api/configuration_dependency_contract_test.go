package api

import (
	"bytes"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestConfigurationCannotBeRemovedWhileScheduledEventsReferenceIt(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "scheduled-config-owner", types.Privileges{"admin": true})
	if err := e.SaveCategoryToStorage(&types.Category{ID: "backups", Title: "Backups"}); err != nil {
		t.Fatal(err)
	}
	if err := e.SaveServerGroupToStorage(&types.ServerGroup{ID: "workers", Title: "Workers", Regexp: "^worker"}); err != nil {
		t.Fatal(err)
	}
	if err := e.GetJobManager().SavePluginToStorage(&types.Plugin{ID: "runner", Title: "Runner", Command: "/bin/true"}); err != nil {
		t.Fatal(err)
	}
	event := &types.Event{ID: "scheduled", Title: "Scheduled", Category: "backups", Target: "workers", Plugin: "runner"}
	if err := e.GetScheduler().AddEvent(event); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ endpoint, id, key, message string }{
		{"delete_category", "backups", "categories:backups", "Category is still assigned to events"},
		{"delete_server_group", "workers", "server_groups:workers", "Server group is still assigned to events"},
		{"delete_plugin", "runner", "plugins:runner", "Plugin is still assigned to events"},
	} {
		t.Run(tt.endpoint, func(t *testing.T) {
			before, err := e.GetStorage().Get(t.Context(), tt.key)
			if err != nil {
				t.Fatal(err)
			}
			assertAPIRejection(t, securityRequest(t, router, "/api/app/"+tt.endpoint, `{"id":"`+tt.id+`"}`, admin), tt.message)
			if after, err := e.GetStorage().Get(t.Context(), tt.key); err != nil || !bytes.Equal(after, before) {
				t.Fatalf("rejected deletion changed %s: %v", tt.key, err)
			}
		})
	}
	if got, ok := e.GetScheduler().GetEvent(event.ID); !ok || got.Plugin != "runner" || got.Category != "backups" || got.Target != "workers" {
		t.Fatalf("failed catalog deletions changed their dependent schedule: %+v", got)
	}
}

func TestSparseConfigurationUpdatesValidateCanonicalRecordAndPatch(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "patch-owner", types.Privileges{"admin": true})
	if err := e.SaveCategoryToStorage(&types.Category{ID: "special", Title: "Current category"}); err != nil {
		t.Fatal(err)
	}
	if err := e.SaveServerGroupToStorage(&types.ServerGroup{ID: "special", Title: "Current group", Regexp: "^local"}); err != nil {
		t.Fatal(err)
	}
	if err := e.GetJobManager().SavePluginToStorage(&types.Plugin{ID: "special", Title: "Valid plugin", Command: "/bin/true"}); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ endpoint, key, patch, want string }{
		{"update_category", "categories:special", `"title":"<invalid>"`, "must not contain HTML"},
		{"update_server_group", "server_groups:special", `"max_jobs":-1`, "must be non-negative"},
		{"update_plugin", "plugins:special", `"command":""`, "plugin command is required"},
	} {
		t.Run(tt.endpoint, func(t *testing.T) {
			route := "/api/app/" + tt.endpoint
			assertAPIRejection(t, securityRequest(t, router, route, `{"id":"absent"}`, admin), "record not found")
			assertAPIRejection(t, securityRequest(t, router, route, `{}`, admin), "valid id is required")
			assertAPIRejection(t, securityRequest(t, router, route, `{"id":"special",`+tt.patch+`}`, admin), tt.want)
			if err := e.GetStorage().Put(t.Context(), tt.key, []byte("{")); err != nil {
				t.Fatal(err)
			}
			assertAPIRejection(t, securityRequest(t, router, route, `{"id":"special","title":"changed"}`, admin), "unexpected end")
			if got, err := e.GetStorage().Get(t.Context(), tt.key); err != nil || string(got) != "{" {
				t.Fatalf("invalid canonical record was overwritten: %q, %v", got, err)
			}
		})
	}
}
