package engine

import (
	"encoding/json"
	"testing"
	"time"

	gorillaWS "github.com/gorilla/websocket"
	"github.com/soulteary/owlcron/types"
	ws "github.com/soulteary/owlcron/websocket"
	"go.uber.org/zap"
)

func readBoundarySocketFrame(t *testing.T, remote *gorillaWS.Conn, wanted string) json.RawMessage {
	t.Helper()
	if err := remote.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var frame ws.Message
	if err := remote.ReadJSON(&frame); err != nil || frame.Type != wanted {
		t.Fatalf("socket response %q, %s, %v, want %q", frame.Type, frame.Data, err, wanted)
	}
	return frame.Data
}

func assertBoundarySocketError(t *testing.T, remote *gorillaWS.Conn, wanted string) {
	t.Helper()
	data := readBoundarySocketFrame(t, remote, "error")
	var reply struct{ Message string }
	if err := json.Unmarshal(data, &reply); err != nil || reply.Message != wanted {
		t.Fatalf("socket error %s, %v, want %q", data, err, wanted)
	}
}

func TestBrowserSocketMalformedReauthenticationClearsTheOldIdentity(t *testing.T) {
	e := jobTestEngine(t)
	h := NewWebSocketHandler(e, zap.NewNop())
	conn, remote := overloadSocketPair(t)
	client := &ws.Client{ID: "browser", Conn: conn}
	p := types.Privileges{"cat_limit": true, "cat_public": true}
	if err := e.SaveUserToStorage(&types.User{ID: "operator", Username: "operator", Enabled: true, Privileges: p}); err != nil {
		t.Fatal(err)
	}
	session := &types.Session{ID: "valid-browser-session", UserID: "operator", Expires: time.Now().Add(time.Minute).Unix()}
	if err := e.SaveSessionToStorage(session); err != nil {
		t.Fatal(err)
	}
	h.OnMessage(client, &ws.Message{Type: "auth", Data: json.RawMessage(`{"session_id":"valid-browser-session"}`)})
	readBoundarySocketFrame(t, remote, "auth_success")
	readBoundarySocketFrame(t, remote, "status")
	readBoundarySocketFrame(t, remote, "update")
	if !client.IsAuthenticated() {
		t.Fatal("session authentication did not install browser identity")
	}
	h.OnMessage(client, &ws.Message{Type: "auth", Data: json.RawMessage("{")})
	assertBoundarySocketError(t, remote, "Invalid auth data")
	if client.IsAuthenticated() {
		t.Fatal("malformed reauthentication preserved the old identity")
	}
}

func TestNodeSocketRequiresVerifiedCertificateAndRejectsReauthentication(t *testing.T) {
	_, e := nodeIdentityFixture(t)
	e.config.ClusterTLSRequireClientCert = true
	h := NewWebSocketHandler(e, zap.NewNop())
	conn, remote := overloadSocketPair(t)
	client := &ws.Client{ID: "node", Conn: conn, NodeEndpoint: true}
	h.OnMessage(client, &ws.Message{Type: "auth", Data: json.RawMessage(`{"hostname":"sender"}`)})
	assertBoundarySocketError(t, remote, "Node certificate identity rejected")
	if client.IsAuthenticated() {
		t.Fatal("unverified certificate installed a node identity")
	}
	client.SetAuthentication("existing-leader", true, true, nil, "node", "existing-epoch", 0)
	h.OnMessage(client, &ws.Message{Type: "auth", Data: json.RawMessage(`{}`)})
	assertBoundarySocketError(t, remote, "Connection already authenticated")
	auth, node, _, name, _, _, lease, _ := client.Identity()
	if !auth || !node || name != "existing-leader" || lease != "existing-epoch" {
		t.Fatal("reauthentication replaced the existing node identity")
	}
}

func TestBrowserEventBroadcastFiltersAnUnrelatedCategory(t *testing.T) {
	e := jobTestEngine(t)
	h := NewWebSocketHandler(e, zap.NewNop())
	conn, remote := overloadSocketPair(t)
	p := types.Privileges{"cat_limit": true, "cat_public": true}
	key := &types.APIKey{ID: "viewer", Key: "local-browser-socket-key", Title: "Reader", Enabled: true, Privileges: p}
	if err := e.SaveAPIKeyToStorage(key); err != nil {
		t.Fatal(err)
	}
	client := &ws.Client{ID: "viewer", Conn: conn}
	client.SetAuthentication(key.Title, false, false, p, "api_key", key.Key, 0)
	h.OnMessage(client, &ws.Message{Type: "subscribe", Data: json.RawMessage("{")})
	assertBoundarySocketError(t, remote, "Invalid subscribe data")
	h.OnMessage(client, &ws.Message{Type: "subscribe", Data: json.RawMessage(`{"channels":["event_update"]}`)})
	readBoundarySocketFrame(t, remote, "subscribed")
	h.BroadcastEventUpdate(&types.Event{ID: "other-event", Category: "private"})
	var redacted struct{ Event *types.Event }
	data := readBoundarySocketFrame(t, remote, "broadcast")
	if err := json.Unmarshal(data, &redacted); err != nil || redacted.Event != nil {
		t.Fatalf("scoped event subscription exposed unrelated data: %s, %v", data, err)
	}
	h.BroadcastEventUpdate(&types.Event{ID: "visible-event", Category: "public"})
	data = readBoundarySocketFrame(t, remote, "broadcast")
	var reply struct{ Event *types.Event }
	if err := json.Unmarshal(data, &reply); err != nil || reply.Event == nil || reply.Event.ID != "visible-event" {
		t.Fatalf("scoped event subscription received %s, %v", data, err)
	}
}

func TestWorkerSocketRepliesToMalformedJobFramesFromItsLeader(t *testing.T) {
	e, h, leader := authenticatedLeaderFixture(t)
	conn, remote := overloadSocketPair(t)
	leader.Conn = conn
	for _, in := range []struct{ kind, body, want string }{
		{"launch_job", `{"id":true}`, "Invalid job data"},
		{"update_job", `{"id":""}`, "Invalid job update"},
		{"unsupported", `{}`, "Unsupported node message"},
	} {
		h.handleNodeMessage(leader, &ws.Message{Type: in.kind, Data: json.RawMessage(in.body)})
		assertBoundarySocketError(t, remote, in.want)
	}
	if len(e.GetActiveJobs()) != 0 || len(e.GetDeadJobs()) != 0 {
		t.Fatal("malformed node frames reserved or completed local work")
	}
}
