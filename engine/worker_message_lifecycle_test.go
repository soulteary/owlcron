package engine

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
	ws "github.com/soulteary/owlcron/websocket"
	"go.uber.org/zap"
)

func TestWorkerHandlesDispatchUpdatesFromCurrentLeader(t *testing.T) {
	e, handler, leader := authenticatedLeaderFixture(t)
	for _, body := range []string{`null`, `{"id":"absent","updates":{"progress":0.3}}`, `{"id":"fixture-running","updates":{"progress":2}}`} {
		handler.OnMessage(leader, &ws.Message{Type: "update_job", Data: json.RawMessage(body)})
	}
	if len(e.GetActiveJobs()) != 0 {
		t.Fatal("updates of an absent job created a reservation")
	}
	job := &types.Job{ID: "fixture-running", Event: "duty", Hostname: e.Hostname(), Progress: 0.2}
	e.activeJobs[job.ID] = job
	handler.OnMessage(leader, &ws.Message{Type: "update_job", Data: json.RawMessage(`{"id":"fixture-running","updates":{"progress":0.5,"timeout":14}}`)})
	got, ok := e.LookupJob(job.ID)
	if !ok || got.Progress != 0.5 || got.Timeout != 14 || got.UpdateVersion != 1 {
		t.Fatalf("accepted leader update = %+v", got)
	}
	handler.OnMessage(leader, &ws.Message{Type: "update_job", Data: json.RawMessage(`{"id":"fixture-running","updates":{"progress":2}}`)})
	if got, ok := e.LookupJob(job.ID); !ok || got.Progress != 0.5 || got.UpdateVersion != 1 {
		t.Fatalf("rejected update changed active job: %+v", got)
	}
	handler.OnMessage(leader, &ws.Message{Type: "abort_job", Data: json.RawMessage(`{"id":"fixture-running","reason":"operator released reservation"}`)})
	if got, ok := e.LookupJob(job.ID); !ok || got.AbortReason != "operator released reservation" {
		t.Fatalf("leader cancellation was not retained: %+v", got)
	}
}

func TestWorkerLifecycleMessagesSignalOnlyTheReceivingEngine(t *testing.T) {
	for _, mode := range []struct {
		message string
		restart bool
	}{{"shutdown_server", false}, {"restart_server", true}} {
		t.Run(mode.message, func(t *testing.T) {
			e, handler, leader := authenticatedLeaderFixture(t)
			handler.OnMessage(leader, &ws.Message{Type: mode.message, Data: json.RawMessage(`{}`)})
			select {
			case <-e.ShutdownRequested():
			default:
				t.Fatal("worker lifecycle signal was not delivered")
			}
			if got := e.RestartRequested(); got != mode.restart {
				t.Fatalf("restart = %t, want %t", got, mode.restart)
			}
		})
	}
}

func authenticatedLeaderFixture(t *testing.T) (*Engine, *WebSocketHandler, *ws.Client) {
	t.Helper()
	sender, receiver := nodeIdentityFixture(t)
	t.Cleanup(sender.cancel)
	t.Cleanup(receiver.cancel)
	const owner = "fixture-owner"
	data, err := json.Marshal(leadershipLease{Hostname: sender.Hostname(), Owner: owner, Expires: time.Now().Add(time.Minute).UnixNano()})
	if err != nil {
		t.Fatal(err)
	}
	if err := receiver.storage.Put(t.Context(), "global/master_lease", data); err != nil {
		t.Fatal(err)
	}
	client := &ws.Client{ID: "leader-fixture", NodeEndpoint: true}
	client.SetAuthentication(sender.Hostname(), true, true, nil, "node", owner, 0)
	return receiver, NewWebSocketHandler(receiver, zap.NewNop()), client
}
