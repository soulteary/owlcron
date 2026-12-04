package engine

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/soulteary/owlcron/types"
)

func TestWorkerConnectionChecksLocalIdentityAndSharedStorageBeforeDialing(t *testing.T) {
	e := jobTestEngine(t)
	c := e.GetCommunication()
	if err := c.ConnectToSlave("", "127.0.0.1"); err == nil || !strings.Contains(err.Error(), "hostname is required") {
		t.Fatalf("unset worker hostname = %v", err)
	}
	if err := c.ConnectToSlave(e.Hostname(), "127.0.0.1"); err != nil {
		t.Fatalf("local worker registration = %v", err)
	}
	if err := c.ConnectToSlave("worker", "127.0.0.1"); err == nil || !strings.Contains(err.Error(), "require shared_storage") {
		t.Fatalf("unshared worker connection = %v", err)
	}
	e.config.SharedStorage = true
	e.multi.Master = false
	if err := c.ConnectToSlave("worker", "127.0.0.1"); err == nil || !strings.Contains(err.Error(), "only master") {
		t.Fatalf("follower connection = %v", err)
	}
	if _, ok := c.GetSlaveConnection("worker"); ok {
		t.Fatal("failed prerequisites registered a remote worker")
	}
}

func TestWorkerConnectionDoesNotDuplicateConnectedOrPendingPeer(t *testing.T) {
	e := jobTestEngine(t)
	e.config.SharedStorage = true
	c := e.GetCommunication()
	connected := &SlaveConnection{Hostname: "connected", Socket: new(websocket.Conn)}
	pending := &SlaveConnection{Hostname: "pending"}
	c.slaves[connected.Hostname] = connected
	c.slaves[pending.Hostname] = pending
	if err := c.ConnectToSlave("connected", "127.0.0.1"); err != nil || c.slaves["connected"] != connected {
		t.Fatalf("duplicate connected peer = %v", err)
	}
	if err := c.ConnectToSlave("pending", "127.0.0.1"); err == nil || !strings.Contains(err.Error(), "reconnecting") || c.slaves["pending"] != pending {
		t.Fatalf("duplicate pending peer = %v", err)
	}
	c.closed = true
	if err := c.ConnectToSlave("new-worker", "127.0.0.1"); err == nil || !strings.Contains(err.Error(), "shut down") {
		t.Fatalf("connection after close = %v", err)
	}
}

func TestDisconnectCancelsReconnectAndKeepsReservationInRecoveryWindow(t *testing.T) {
	e := jobTestEngine(t)
	c := e.GetCommunication()
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	peer := &SlaveConnection{Hostname: "worker", cancel: cancel}
	c.slaves["worker"] = peer
	e.activeJobs["reserved"] = &types.Job{ID: "reserved", Hostname: "worker", Pending: true}
	c.startReconnect(ctx, peer)
	c.startReconnect(ctx, peer)
	c.DisconnectSlave("worker")
	c.wg.Wait()
	select {
	case <-ctx.Done():
	default:
		t.Fatal("disconnect did not cancel worker reconnect")
	}
	if _, ok := c.GetSlaveConnection("worker"); ok {
		t.Fatal("disconnect left a peer registered")
	}
	c.ExpireDisconnectedJobs(time.Now())
	if e.GetActiveJobs()["reserved"] == nil {
		t.Fatal("worker reservation removed before the recovery window expired")
	}
}
