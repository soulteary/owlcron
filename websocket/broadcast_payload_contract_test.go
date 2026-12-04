package websocket

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

type invalidFilteredBroadcastProbe struct{ *websocketProbe }

func (probe invalidFilteredBroadcastProbe) FilterBroadcast(client *Client, kind string, value any) (any, bool) {
	if kind == "unsupported-filter-result" {
		return make(chan bool), true
	}
	return probe.websocketProbe.FilterBroadcast(client, kind, value)
}

func TestBroadcastOmitsUnencodableFilteredPayloadAndKeepsConnection(t *testing.T) {
	probe := &websocketProbe{
		connections: make(chan *Client, 1), disconnections: make(chan string, 1),
		messages: make(chan Message, 1), failures: make(chan error, 1),
	}
	server := NewServer(invalidFilteredBroadcastProbe{probe}, zap.NewNop())
	httpServer := httptest.NewServer(http.HandlerFunc(server.HandleWebSocket))
	t.Cleanup(httpServer.Close)
	t.Cleanup(server.Shutdown)
	conn, _, err := websocket.DefaultDialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(httpServer.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	authenticateTestNode(t, getEvent(t, probe.connections))

	server.Broadcast("unsupported-filter-result", "unfiltered fallback must not be sent")
	server.Broadcast("status", "ready")
	assertSocketMessage(t, conn, "status", `"ready"`)
}
