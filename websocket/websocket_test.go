package websocket

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

type websocketProbe struct {
	connections    chan *Client
	disconnections chan string
	messages       chan Message
	failures       chan error
}

func (p *websocketProbe) OnConnect(client *Client)              { p.connections <- client }
func (p *websocketProbe) OnDisconnect(client *Client)           { p.disconnections <- client.ID }
func (p *websocketProbe) OnMessage(_ *Client, message *Message) { p.messages <- *message }
func (p *websocketProbe) OnError(_ *Client, err error)          { p.failures <- err }
func (p *websocketProbe) FilterBroadcast(_ *Client, kind string, value interface{}) (interface{}, bool) {
	if kind == "internal" {
		return nil, false
	}
	if kind == "filtered" {
		return map[string]string{"status": "ready"}, true
	}
	return value, true
}
func (p *websocketProbe) AllowMaster(client *Client) bool { return client.IsNodeMaster() }

func getEvent[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for WebSocket fixture")
		var empty T
		return empty
	}
}

func connectWebSocketProbe(t *testing.T) (*Server, *websocketProbe, *websocket.Conn, *Client, string) {
	t.Helper()
	h := &websocketProbe{make(chan *Client, 2), make(chan string, 2), make(chan Message, 2), make(chan error, 2)}
	server := NewServer(h, zap.NewNop())
	httpServer := httptest.NewServer(http.HandlerFunc(server.HandleWebSocket))
	t.Cleanup(httpServer.Close)
	t.Cleanup(server.Shutdown)

	target := "ws" + strings.TrimPrefix(httpServer.URL, "http")
	client, _, err := websocket.DefaultDialer.DialContext(t.Context(), target, http.Header{"Origin": {httpServer.URL}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if err := client.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	connected := getEvent(t, h.connections)
	return server, h, client, connected, target
}

func TestWebSocketServerKeepsClientViewsAndIdentityIndependent(t *testing.T) {
	server, _, _, connected, _ := connectWebSocketProbe(t)
	if connected.ID == "" || connected.NodeEndpoint || server.GetClient(connected.ID) != connected {
		t.Fatalf("unexpected attached client %#v", connected)
	}
	view := server.GetClients()
	delete(view, connected.ID)
	if server.GetClient(connected.ID) != connected {
		t.Fatal("editing a client view removed the live connection")
	}
	authenticateTestNode(t, connected)
}

func authenticateTestNode(t *testing.T, connected *Client) {
	t.Helper()
	privileges := map[string]bool{"read": true}
	connected.SetAuthentication("fixture", true, true, privileges, "node", "test-credential", 100)
	auth, node, master, user, copy, kind, key, expires := connected.Identity()
	if !auth || !node || !master || user != "fixture" || !copy["read"] || kind != "node" || key != "test-credential" || expires != 100 {
		t.Fatalf("unexpected authenticated peer %v %v %v %s %v %s %s %d", auth, node, master, user, copy, kind, key, expires)
	}
	delete(copy, "read")
	_, _, _, _, copy, _, _, _ = connected.Identity()
	if !copy["read"] {
		t.Fatal("identity leaked the live privilege map")
	}

}

func TestWebSocketServerDeliversMessages(t *testing.T) {
	server, h, client, connected, _ := connectWebSocketProbe(t)
	authenticateTestNode(t, connected)
	if err := client.WriteMessage(websocket.TextMessage, []byte("not JSON")); err != nil {
		t.Fatal(err)
	}
	if err := client.WriteJSON(Message{Type: "ping", Data: json.RawMessage(`{"count":1}`)}); err != nil {
		t.Fatal(err)
	}
	if m := getEvent(t, h.messages); m.Type != "ping" || string(m.Data) != `{"count":1}` {
		t.Fatalf("unexpected inbound message %#v", m)
	}
	server.Broadcast("internal", "not for clients")
	server.Broadcast("filtered", map[string]string{"original": "hidden"})
	var reply Message
	if err := client.ReadJSON(&reply); err != nil || reply.Type != "filtered" || string(reply.Data) != `{"status":"ready"}` {
		t.Fatalf("unexpected broadcast %#v, %v", reply, err)
	}
	server.BroadcastToMaster("heartbeat", "alive")
	if err := client.ReadJSON(&reply); err != nil || reply.Type != "heartbeat" || string(reply.Data) != `"alive"` {
		t.Fatalf("unexpected heartbeat %#v, %v", reply, err)
	}
	if err := server.SendToMaster("job-result", 42); err != nil {
		t.Fatal(err)
	}
	if err := client.ReadJSON(&reply); err != nil || reply.Type != "job-result" || string(reply.Data) != "42" {
		t.Fatalf("unexpected node message %#v, %v", reply, err)
	}
}

func TestWebSocketServerDrainsOnShutdown(t *testing.T) {
	server, h, _, connected, target := connectWebSocketProbe(t)
	authenticateTestNode(t, connected)
	connected.ClearAuthentication()
	if connected.IsAuthenticated() || connected.IsNodeMaster() {
		t.Fatal("authentication survived clear")
	}
	if err := server.SendToMaster("job-result", 42); err == nil || !strings.Contains(err.Error(), "no authenticated master connection") {
		t.Fatalf("master routing after clear: %v", err)
	}
	server.Shutdown()
	if id := getEvent(t, h.disconnections); id != connected.ID || server.GetClient(id) != nil {
		t.Fatalf("connection not removed on shutdown: %q", id)
	}
	if c, r, err := websocket.DefaultDialer.Dial(target, nil); !errors.Is(err, websocket.ErrBadHandshake) || r == nil || r.StatusCode != http.StatusServiceUnavailable {
		if c != nil {
			_ = c.Close()
		}
		if r != nil {
			_ = r.Body.Close()
		}
		t.Fatalf("unexpected connection after shutdown: %v, %v", r, err)
	} else {
		_ = r.Body.Close()
	}
}

func TestClientSendReportsDisconnectedAndUnsupportedValues(t *testing.T) {
	c := &Client{}
	if err := c.SendMessage("status", make(chan struct{})); err == nil || !strings.Contains(err.Error(), "unsupported type") {
		t.Fatalf("invalid value = %v", err)
	}
	if err := c.SendMessage("status", "ready"); err == nil || !strings.Contains(err.Error(), "disconnected") {
		t.Fatalf("disconnected send = %v", err)
	}
}
