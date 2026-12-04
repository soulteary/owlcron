package engine

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"testing"
	"time"

	"go.uber.org/zap"
)

func discoveryLoopback(t *testing.T) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestDiscoveryHeartbeatTracksPeersAndExpiresSnapshots(t *testing.T) {
	e := jobTestEngine(t)
	discovery, err := NewDiscovery(e, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	from := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 7)}
	for _, raw := range []string{
		"", "not JSON", "{", `{"action":"disconnect","hostname":"ignored"}`,
		`{"action":"heartbeat"}`, discoveryMessageJSON(t, e.Hostname(), "127.0.0.2"),
	} {
		discovery.handleUDPMessage([]byte(raw), from)
	}
	if len(discovery.GetNearbyServers()) != 0 {
		t.Fatal("non-heartbeats or self were recorded as peers")
	}
	discovery.handleUDPMessage([]byte(discoveryMessageJSON(t, "first", "")), from)
	discovery.handleUDPMessage([]byte(discoveryMessageJSON(t, "second", "127.0.0.8")), from)
	discovery.handleUDPMessage([]byte(discoveryMessageJSON(t, "second", "127.0.0.9")), from)
	got := discovery.GetNearbyServers()
	if len(got) != 2 || got["first"].IP != "127.0.0.7" || got["second"].IP != "127.0.0.9" {
		t.Fatalf("peer snapshots = %+v", got)
	}
	got["second"].IP = "127.0.0.10"
	delete(got, "first")
	if got := discovery.GetNearbyServers(); len(got) != 2 || got["second"].IP != "127.0.0.9" {
		t.Fatalf("changing snapshot modified discovery state: %+v", got)
	}
	e.config.MasterPingTimeout = 0
	discovery.nearbyServers["first"].LastSeen = time.Now().Add(-time.Hour).Unix()
	discovery.cleanupExpired()
	if got := discovery.GetNearbyServers(); len(got) != 1 || got["second"] == nil {
		t.Fatalf("peer expiration discarded a fresh peer or kept the stale one: %+v", got)
	}
}

func discoveryMessageJSON(t *testing.T, host, ip string) string {
	t.Helper()
	payload, err := json.Marshal(discoveryMessage{Action: "heartbeat", Hostname: host, IP: ip})
	if err != nil {
		t.Fatal(err)
	}
	return string(payload)
}

func TestDiscoveryListenerReceivesLoopbackAndStopsAfterClose(t *testing.T) {
	e := jobTestEngine(t)
	discovery := e.discovery
	listener := discoveryLoopback(t)
	discovery.conn = listener
	discovery.wg.Add(1)
	go discovery.receiveLoop(listener)
	defer discovery.Shutdown()

	sender := discoveryLoopback(t)
	_, err := sender.WriteToUDP([]byte(discoveryMessageJSON(t, "local-fixture", "")), listener.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		return discovery.GetNearbyServers()["local-fixture"] != nil
	})
	discovery.Shutdown()
	if _, err := listener.WriteToUDP([]byte("closed"), sender.LocalAddr().(*net.UDPAddr)); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("discovery listener remained writable: %v", err)
	}
}

func TestDiscoveryBroadcastGoesToConfiguredLoopbackAndThrottlesRetries(t *testing.T) {
	e := jobTestEngine(t)
	d := e.discovery
	receiver := discoveryLoopback(t)
	e.config.UDPBroadcastPort = receiver.LocalAddr().(*net.UDPAddr).Port
	d.broadcastIP = "127.0.0.1"
	e.config.MasterPingFreq = 0

	d.broadcastHeartbeat()
	if err := receiver.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 1024)
	size, err := receiver.Read(buffer)
	if err != nil {
		t.Fatal(err)
	}
	var msg discoveryMessage
	if err := json.Unmarshal(buffer[:size], &msg); err != nil || msg.Action != "heartbeat" || msg.Hostname != e.Hostname() {
		t.Fatalf("unexpected heartbeat = %q, %v", buffer[:size], err)
	}
	if d.lastBroadcast == 0 {
		t.Fatal("successful heartbeat did not record its send time")
	}
	d.broadcastHeartbeat()
	e.multi.Cluster = true
	d.lastBroadcast = 0
	d.broadcastHeartbeat()
	if err := receiver.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := receiver.Read(buffer); err == nil {
		t.Fatal("rate-limited or clustered node sent an extra heartbeat")
	}
}

func TestDiscoveryStartupUsesConfiguredAddressAndSurvivesBusyPort(t *testing.T) {
	e := jobTestEngine(t)
	e.config.BroadcastIP, e.config.MasterPingFreq = "127.0.0.1", 3600
	d := e.discovery
	existing := discoveryLoopback(t)
	e.config.UDPBroadcastPort = existing.LocalAddr().(*net.UDPAddr).Port
	if err := d.Startup(); err != nil {
		t.Fatal(err)
	}
	if d.conn != nil || d.broadcastTicker != nil || d.broadcastIP != "127.0.0.1" {
		t.Fatalf("unexpected discovery state after failed bind, conn=%v ticker=%v address=%q", d.conn, d.broadcastTicker, d.broadcastIP)
	}
	d.Shutdown()
	if d.cancel != nil {
		t.Fatal("shutdown did not release the startup guard")
	}
}

func TestDiscoveryBroadcastLoopStopsOnCancellation(t *testing.T) {
	e := jobTestEngine(t)
	d := e.discovery
	d.broadcastTicker = time.NewTicker(time.Hour)
	defer d.broadcastTicker.Stop()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	d.wg.Add(1)
	go func() {
		defer close(done)
		d.broadcastLoop(ctx)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("discovery broadcast loop ignored cancellation")
	}
}
