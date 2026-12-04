package engine

import (
	"slices"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/soulteary/owlcron/types"
)

func schedulingPeers(t *testing.T) *Engine {
	t.Helper()
	e := jobTestEngine(t)
	group := &types.ServerGroup{ID: "workers", Title: "Workers", Regexp: "^worker-", MaxJobs: 2}
	if err := e.SaveServerGroupToStorage(group); err != nil {
		t.Fatal(err)
	}
	e.comm.mu.Lock()
	defer e.comm.mu.Unlock()
	e.comm.slaves["worker-a"] = &SlaveConnection{
		Socket: new(websocket.Conn),
		Data:   map[string]interface{}{"data": map[string]interface{}{"cpu": 44.0, "mem": 10.0}, "uptime": float64(50)},
	}
	e.comm.slaves["worker-b"] = &SlaveConnection{
		Socket: new(websocket.Conn),
		Data:   map[string]interface{}{"data": map[string]interface{}{"cpu": 11.0, "mem": 20.0}, "uptime": int64(60)},
	}
	e.comm.slaves["worker-offline"] = &SlaveConnection{Disabled: true}
	return e
}

func TestSchedulingAlgorithmsSelectAvailableWorkers(t *testing.T) {
	e := schedulingPeers(t)
	e.activeJobs["on-a"] = &types.Job{ID: "on-a", Hostname: "worker-a"}
	for _, tc := range []struct {
		algo string
		want []string
	}{
		{"least_cpu", []string{"worker-b"}},
		{"least_mem", []string{"worker-a"}},
		{"least_busy", []string{"worker-b"}},
		{"prefer_first", []string{"worker-a"}},
		{"prefer_last", []string{"worker-b"}},
		{"round_robin", []string{"worker-a", "worker-b", "worker-a"}},
	} {
		t.Run(tc.algo, func(t *testing.T) {
			event := &types.Event{ID: tc.algo, Target: "workers", Algo: tc.algo}
			for _, host := range tc.want {
				if got := e.jobManager.chooseServers(event); !slices.Equal(got, []string{host}) {
					t.Fatalf("selected hosts = %v, want %s", got, host)
				}
			}
		})
	}
	for _, algo := range []string{"", "random"} {
		got := e.jobManager.chooseServers(&types.Event{Target: "workers", Algo: algo})
		if len(got) != 1 || !slices.Contains([]string{"worker-a", "worker-b"}, got[0]) {
			t.Fatalf("algorithm %q selected hosts %v", algo, got)
		}
	}
}

func TestSchedulingExcludesDisabledAndSaturatedWorkers(t *testing.T) {
	e := schedulingPeers(t)
	choose := func(target string, multiplex bool) []string {
		return e.jobManager.chooseServers(&types.Event{Target: target, Multiplex: types.FlexBool(multiplex)})
	}
	if got := choose("workers", true); !slices.Equal(got, []string{"worker-a", "worker-b"}) {
		t.Fatalf("multiplex hosts = %v", got)
	}
	e.activeJobs["first"] = &types.Job{ID: "first", Hostname: "worker-a"}
	e.activeJobs["second"] = &types.Job{ID: "second", Hostname: "worker-a"}
	if got := choose("workers", true); !slices.Equal(got, []string{"worker-b"}) {
		t.Fatalf("multiplex hosts after filling worker A = %v", got)
	}
	for _, target := range []string{"worker-a", "worker-offline", "absent"} {
		if got := choose(target, false); len(got) != 0 {
			t.Fatalf("unavailable target %s selected %v", target, got)
		}
	}
	if got := choose("worker-b", false); !slices.Equal(got, []string{"worker-b"}) {
		t.Fatalf("direct target selected %v", got)
	}
	if got := choose("local", false); !slices.Equal(got, []string{"local"}) {
		t.Fatalf("local target selected %v", got)
	}
	peers := e.GetCommunication().GetAllServers()
	if peers["worker-a"].Data["cpu"] != 44.0 || peers["worker-b"].Uptime != 60 || !peers["worker-offline"].Disabled {
		t.Fatalf("scheduling snapshots = %+v", peers)
	}
}
