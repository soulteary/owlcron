package engine

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestDiscoveryStartsAListenerAndFindsARealLoopbackPeer(t *testing.T) {
	e := jobTestEngine(t)
	d := e.discovery
	e.config.UDPBroadcastPort = 0
	if err := d.startUDPListener(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Shutdown)
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: d.conn.LocalAddr().(*net.UDPAddr).Port}
	sender := discoveryLoopback(t)
	if _, err := sender.WriteToUDP([]byte(discoveryMessageJSON(t, "independent-peer", "")), addr); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		peer := d.GetNearbyServers()["independent-peer"]
		return peer != nil && peer.IP == "127.0.0.1"
	})
}

func TestDiscoveryTickerExpiresStalePeersWithoutSendingInClusterMode(t *testing.T) {
	e := jobTestEngine(t)
	e.multi.Cluster = true
	d := e.discovery
	ctx, cancel := context.WithCancel(e.ctx)
	d.cancel = cancel
	d.broadcastTicker = time.NewTicker(5 * time.Millisecond)
	d.nearbyServers["stale"] = &NearbyServer{Hostname: "stale", LastSeen: time.Now().Add(-time.Hour).Unix()}
	d.nearbyServers["fresh"] = &NearbyServer{Hostname: "fresh", LastSeen: time.Now().Unix()}
	d.wg.Add(1)
	go d.broadcastLoop(ctx)
	t.Cleanup(d.Shutdown)
	waitForCondition(t, 3*time.Second, func() bool {
		servers := d.GetNearbyServers()
		return servers["stale"] == nil && servers["fresh"] != nil
	})
}

func TestDiscoveryDerivesNonLoopbackIPv4WhenThereIsNoConfiguredAddress(t *testing.T) {
	e := jobTestEngine(t)
	if got := net.ParseIP(e.discovery.calcBroadcastIP()); got == nil || got.To4() == nil || got.IsLoopback() || got.IsUnspecified() {
		t.Fatalf("invalid calculated IPv4 broadcast address: %v", got)
	}
	e.config.BroadcastIP = "127.0.0.7"
	if got := e.discovery.calcBroadcastIP(); got != "127.0.0.7" {
		t.Fatalf("explicit address not honored: %s", got)
	}
}
