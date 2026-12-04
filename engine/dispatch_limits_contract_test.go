package engine

import (
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestMultiplexAdmissionChecksCapacityForTheWholeBatch(t *testing.T) {
	for _, scope := range []string{"event", "category", "global"} {
		t.Run(scope, func(t *testing.T) {
			e := schedulingPeers(t)
			event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":1}'\n")
			event.Target = "workers"
			event.Multiplex = true
			event.MaxChildren = 0
			configureMultiplexLimit(t, e, event, scope)

			ids, err := e.jobManager.LaunchJobWithIDs(event, 123)
			if len(ids) != 0 || err == nil || !strings.Contains(err.Error(), "multiplex exceeds "+scope+" concurrency limit") {
				t.Fatalf("multiplex admission = %v, %v", ids, err)
			}
			if jobs := e.GetActiveJobs(); len(jobs) != 0 {
				t.Fatalf("a rejected multiplex batch left reservations: %+v", jobs)
			}
		})
	}
}

func configureMultiplexLimit(t *testing.T, e *Engine, event *types.Event, scope string) {
	t.Helper()
	switch scope {
	case "event":
		event.MaxChildren = 1
	case "category":
		event.Category = "limited"
		err := e.SaveCategoryToStorage(&types.Category{ID: event.Category, Title: "Limited", Enabled: true, MaxChildren: 1})
		if err != nil {
			t.Fatal(err)
		}
	case "global":
		e.config.MaxJobs = 1
	}
}

func TestDispatchCapacityCountsOtherEventsInTheSameCategory(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":1}'\n")
	event.Category = "shared"
	if err := e.SaveCategoryToStorage(&types.Category{ID: event.Category, Title: "Shared", Enabled: true, MaxChildren: 1}); err != nil {
		t.Fatal(err)
	}
	e.activeJobs["already-running"] = &types.Job{ID: "already-running", Event: "other-event", Category: event.Category, Hostname: "local"}
	ids, err := e.jobManager.LaunchJobWithIDs(event, 123)
	if len(ids) != 0 || err == nil || !strings.Contains(err.Error(), "already running for category: Shared") {
		t.Fatalf("category admission = %v, %v", ids, err)
	}
	if jobs := e.GetActiveJobs(); len(jobs) != 1 || jobs["already-running"] == nil {
		t.Fatalf("existing reservation changed: %+v", jobs)
	}
}

func TestDispatchRejectsIncompletePluginParameterDefinitions(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":1}'\n")
	event.Params = nil
	for _, params := range [][]*types.PluginParam{{nil}, {{Type: "text"}}} {
		plugin := &types.Plugin{ID: event.Plugin, Command: "/bin/true", Enabled: true, Params: params}
		if err := e.jobManager.SavePluginToStorage(plugin); err != nil {
			t.Fatal(err)
		}
		ids, err := e.jobManager.LaunchJobWithIDs(event, 123)
		if len(ids) != 0 || err == nil || !strings.Contains(err.Error(), "invalid plugin parameter") {
			t.Fatalf("invalid parameter admission = %v, %v", ids, err)
		}
	}
	if jobs := e.GetActiveJobs(); len(jobs) != 0 {
		t.Fatalf("invalid schema left active work: %+v", jobs)
	}
}

func TestDispatchRejectsInvalidRequestsWithoutReservingWork(t *testing.T) {
	e := jobTestEngine(t)
	if _, err := e.jobManager.LaunchOrQueueJobWithIDs(nil, 123); err == nil || !strings.Contains(err.Error(), "missing event") {
		t.Fatalf("nil event = %v", err)
	}
	if _, err := e.jobManager.LaunchOrQueueJobWithIDs(&types.Event{Detached: true}, 123); err == nil || !strings.Contains(err.Error(), "detached execution") {
		t.Fatalf("detached event = %v", err)
	}
	if _, err := e.jobManager.LaunchJobWithIDs(nil, 123); err == nil || !strings.Contains(err.Error(), "missing event") {
		t.Fatalf("direct nil event = %v", err)
	}
	e.cancel()
	if _, err := e.jobManager.LaunchJobWithIDs(&types.Event{Enabled: true}, 123); err == nil || !strings.Contains(err.Error(), "engine is shutting down") {
		t.Fatalf("admission during shutdown = %v", err)
	}
	if len(e.GetActiveJobs()) != 0 {
		t.Fatal("rejected requests reserved jobs")
	}
}
