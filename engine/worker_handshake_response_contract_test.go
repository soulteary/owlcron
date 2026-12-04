package engine

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	ws "github.com/soulteary/owlcron/websocket"
)

func TestWorkerDialRejectsInvalidChallengeAndAuthenticationResponses(t *testing.T) {
	tests := []struct {
		name, want string
		first      ws.Message
		authReply  *ws.Message
	}{
		{"wrong challenge message", "invalid node challenge", ws.Message{Type: "status", Data: json.RawMessage(`{}`)}, nil},
		{"different worker name", "invalid node challenge identity", fixtureWorkerChallenge("different-worker"), nil},
		{"worker rejects request", "worker authentication failed", fixtureWorkerChallenge("worker-fixture"), &ws.Message{Type: "error", Data: json.RawMessage(`{}`)}},
		{"worker sends invalid reply", "cannot unmarshal", fixtureWorkerChallenge("worker-fixture"), &ws.Message{Type: "auth_success", Data: json.RawMessage(`{"node":true}`)}},
		{"worker lacks registered identity", "invalid worker identity", fixtureWorkerChallenge("worker-fixture"), &ws.Message{Type: "auth_success", Data: json.RawMessage(`{}`)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := jobTestEngine(t)
			e.config.ClusterAllowInsecure = true
			server := workerHandshakeFixture(t, tt.first, tt.authReply)
			addr := &SlaveConnection{Hostname: "worker-fixture", IP: server.URL}
			conn, err := e.comm.dialNode(t.Context(), addr)
			if conn != nil {
				_ = conn.Close()
			}
			if conn != nil || err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("bad worker handshake returned %v, want %q", err, tt.want)
			}
		})
	}
}

func fixtureWorkerChallenge(host string) ws.Message {
	data, _ := json.Marshal(map[string]string{"hostname": host, "challenge": strings.Repeat("1", 64)})
	return ws.Message{Type: "node_challenge", Data: data}
}

func workerHandshakeFixture(t *testing.T, first ws.Message, reply *ws.Message) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
		if err := conn.WriteJSON(first); err != nil || reply == nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		var auth ws.Message
		if err := conn.ReadJSON(&auth); err != nil || auth.Type != "auth" {
			t.Errorf("local client did not request worker authentication: %+v, %v", auth, err)
			return
		}
		if err := conn.WriteJSON(ws.Message{Type: "status", Data: json.RawMessage(`{}`)}); err != nil {
			return
		}
		if err := conn.WriteJSON(reply); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	return server
}
