package engine

import (
	"testing"
	"time"

	gorilla "github.com/gorilla/websocket"
	"github.com/soulteary/owlcron/types"
	ws "github.com/soulteary/owlcron/websocket"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestClusterBroadcastContinuesWhenAnIndividualWorkerSendFails(t *testing.T) {
	e := newSchedulingTestEngine(t, "broadcast-master")
	setMasterForTest(e)
	logger, entries := observer.New(zap.DebugLevel)
	e.comm.logger = zap.New(logger)
	good := addBroadcastWorker(t, e, "ready-worker", false)
	other := addBroadcastWorker(t, e, "other-worker", false)
	addBroadcastWorker(t, e, "disabled-worker", true)
	peer, found := e.comm.GetSlaveConnection("other-worker")
	if !found {
		t.Fatal("fixture did not register the secondary worker")
	}
	if err := peer.Socket.Close(); err != nil {
		t.Fatal(err)
	}
	_ = other.Close()
	e.comm.BroadcastToSlaves("fixture_status", map[string]any{"scheduled": 3})
	if err := good.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var message ws.Message
	if err := good.ReadJSON(&message); err != nil || message.Type != "fixture_status" || string(message.Data) != `{"scheduled":3}` {
		t.Fatalf("healthy worker received %+v, %v", message, err)
	}
	failures := entries.FilterMessage("Worker send failed").All()
	if len(failures) != 1 || failures[0].ContextMap()["hostname"] != "other-worker" {
		t.Fatalf("broadcast attempted unavailable or disabled peers: %+v", failures)
	}
}

func addBroadcastWorker(t *testing.T, e *Engine, hostname string, disabled bool) *gorilla.Conn {
	t.Helper()
	if err := e.comm.SaveServerToStorage(&types.Server{Hostname: hostname, Disabled: disabled}); err != nil {
		t.Fatal(err)
	}
	client, receiving := overloadSocketPair(t)
	e.comm.mu.Lock()
	e.comm.slaves[hostname] = &SlaveConnection{Hostname: hostname, Socket: client, Disabled: disabled}
	e.comm.mu.Unlock()
	return receiving
}

func TestClusterStatusDetachesWorkerMetricsAndBoundsUptime(t *testing.T) {
	e := jobTestEngine(t)
	e.state.Stats["started"] = float64(time.Now().Add(time.Hour).Unix())
	e.comm.slaves["worker"] = &SlaveConnection{
		Hostname: "worker", IP: "127.0.0.1",
		Data: map[string]any{
			"uptime": int64(-9), "master": false,
			"data": map[string]any{"cpu": 4}, "jobs": map[string]any{"identity": "private"},
		},
		ActiveJobs: map[string]*types.Job{"sample": {ID: "sample", Params: map[string]any{"snapshot": "retained"}}},
	}
	servers := e.comm.GetAllServers()
	worker := servers["worker"]
	if len(servers) != 2 || servers[e.Hostname()].Uptime != 0 ||
		worker == nil || !worker.Disabled || worker.Uptime != 0 || worker.Data["cpu"] != float64(4) {
		t.Fatalf("unexpected server status: %+v", servers)
	}
	if worker.Data["jobs"] != nil {
		t.Fatalf("worker metrics included the status envelope: %+v", worker.Data)
	}
	worker.Data["cpu"] = 99
	peek, ok := e.comm.GetSlaveConnection("worker")
	if !ok || peek.ActiveJobs["sample"] == nil {
		t.Fatal("worker snapshot is missing fixtures")
	}
	peek.ActiveJobs["sample"].Params["snapshot"] = "edited"
	original, _ := e.comm.GetSlaveConnection("worker")
	if state := e.comm.GetAllServers()["worker"]; state.Data["cpu"] != float64(4) ||
		original.ActiveJobs["sample"].Params["snapshot"] != "retained" {
		t.Fatalf("caller mutation changed live cluster state: %+v", state)
	}
}
