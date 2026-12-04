package websocket

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

func TestWebSocketBadHandshakeReleasesAdmissionReservation(t *testing.T) {
	server := NewServer(nil, zap.NewNop())
	t.Cleanup(server.Shutdown)
	server.pending = 1023

	ordinary := httptest.NewRecorder()
	server.HandleWebSocket(ordinary, httptest.NewRequest(http.MethodGet, "http://example.test/socket", nil))
	if ordinary.Code != http.StatusBadRequest || server.pending != 1023 || len(server.GetClients()) != 0 {
		t.Fatalf("plain request returned %d with %d reserved connections", ordinary.Code, server.pending)
	}
	server.pending = 1024
	atCapacity := httptest.NewRecorder()
	server.HandleWebSocket(atCapacity, httptest.NewRequest(http.MethodGet, "http://example.test/socket", nil))
	if atCapacity.Code != http.StatusServiceUnavailable || server.pending != 1024 {
		t.Fatalf("at capacity returned %d with %d reserved connections", atCapacity.Code, server.pending)
	}
}

type unfilteredSocketProbe struct {
	Handler
}

func TestNodeSocketWithoutOptionalFiltersRoutesMasterReplies(t *testing.T) {
	probe := &websocketProbe{
		connections: make(chan *Client, 1), disconnections: make(chan string, 1),
		messages: make(chan Message, 1), failures: make(chan error, 1),
	}
	server := NewServer(unfilteredSocketProbe{Handler: probe}, zap.NewNop())
	httpServer := httptest.NewServer(http.HandlerFunc(server.HandleNodeWebSocket))
	t.Cleanup(httpServer.Close)
	t.Cleanup(server.Shutdown)
	target := "ws" + strings.TrimPrefix(httpServer.URL, "http")
	conn, _, err := websocket.DefaultDialer.DialContext(t.Context(), target, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	peer := getEvent(t, probe.connections)
	if !peer.NodeEndpoint || peer.IsAuthenticated() {
		t.Fatalf("fresh node endpoint has node=%t and authenticated=%t", peer.NodeEndpoint, peer.IsAuthenticated())
	}
	authenticateTestNode(t, peer)

	server.Broadcast("unserializable", make(chan bool))
	server.BroadcastToMaster("unserializable", make(chan bool))
	if err := server.SendToMaster("unserializable", make(chan bool)); err == nil || !strings.Contains(err.Error(), "unsupported type") {
		t.Fatalf("SendToMaster returned %v for an unsupported message", err)
	}
	server.Broadcast("refresh", "all")
	assertSocketMessage(t, conn, "refresh", `"all"`)
	server.BroadcastToMaster("ack", 7)
	assertSocketMessage(t, conn, "ack", "7")
}

func assertSocketMessage(t *testing.T, conn *websocket.Conn, kind, data string) {
	t.Helper()
	var got Message
	if err := conn.ReadJSON(&got); err != nil || got.Type != kind || string(got.Data) != data {
		t.Fatalf("got %#v, %v, want kind %q with data %s", got, err, kind, data)
	}
}

func TestWebSocketUnexpectedCloseNotifiesHandlerAndDetachesClient(t *testing.T) {
	server, probe, conn, peer, _ := connectWebSocketProbe(t)
	payload := websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "protocol ended")
	if err := conn.WriteControl(websocket.CloseMessage, payload, time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var closed *websocket.CloseError
	if err := getEvent(t, probe.failures); !errors.As(err, &closed) || closed.Code != websocket.ClosePolicyViolation {
		t.Fatalf("notification has unexpected error: %v", err)
	}
	if id := getEvent(t, probe.disconnections); id != peer.ID || server.GetClient(id) != nil {
		t.Fatalf("socket did not detach client %q", id)
	}
}
