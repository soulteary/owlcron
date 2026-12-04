package api

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/soulteary/owlcron/engine"
	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestWorkerRegistrationRollsBackWhenTheLocalPeerDeclinesConnection(t *testing.T) {
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/cluster/ws" {
			t.Errorf("unexpected worker endpoint %s", r.URL.Path)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(peer.Close)
	port := peer.Listener.Addr().(*net.TCPAddr).Port
	e, router := clusterManagementFixture(t, port)
	admin := addSecurityUser(t, e, "worker-manager", types.Privileges{"admin": true})
	key := "servers:127.0.0.1"
	for _, prior := range []*types.Server{nil, {Hostname: "127.0.0.1", IP: "127.0.0.1", Disabled: true}} {
		if prior != nil {
			if err := e.GetCommunication().SaveServerToStorage(prior); err != nil {
				t.Fatal(err)
			}
		}
		reply := securityRequest(t, router, "/api/app/add_server", `{"hostname":"127.0.0.1"}`, admin)
		description, _ := reply["description"].(string)
		if reply["code"] == float64(0) || description != "Failed to authenticate/connect worker: cluster connection failed" {
			t.Fatalf("worker registration = %+v", reply)
		}
		assertWorkerRegistrationUnchanged(t, e, key, prior)
	}
}

func clusterManagementFixture(t *testing.T, port int) (*engine.Engine, http.Handler) {
	t.Helper()
	e, err := engine.NewEngine(&types.Config{
		Hostname: "controller-fixture", HTTPPort: port, UDPBroadcastPort: -1, SharedStorage: true, ClusterAllowInsecure: true,
		SecretKey: "cluster-management-fixture-local-32-bytes", StorageBaseDir: t.TempDir(), LogDir: t.TempDir(), QueueDir: t.TempDir(),
		MasterPingTimeout: 60, SchedulerStartupGrace: 3600, BaseAppURL: "http://127.0.0.1:" + strconv.Itoa(port),
	}, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	if err := e.SaveUserToStorage(&types.User{ID: "admin", Username: "admin", Enabled: true, Privileges: types.Privileges{"admin": true}}); err != nil {
		t.Fatal(err)
	}
	if err := e.Startup(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Shutdown() })
	if !e.EnsureLeadership() {
		t.Fatal("fixture did not become master")
	}
	mux := http.NewServeMux()
	NewServer(e, zap.NewNop()).RegisterRoutes(mux)
	return e, mux
}

func assertWorkerRegistrationUnchanged(t *testing.T, e *engine.Engine, key string, prior *types.Server) {
	t.Helper()
	raw, err := e.GetStorage().Get(t.Context(), key)
	if prior == nil {
		if !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("failed registration left a worker record: %v", err)
		}
		return
	}
	var saved types.Server
	if err != nil || json.Unmarshal(raw, &saved) != nil || saved.Hostname != prior.Hostname || saved.IP != prior.IP || saved.Disabled != prior.Disabled {
		t.Fatalf("rollback did not restore prior worker: %+v, %v", saved, err)
	}
}
