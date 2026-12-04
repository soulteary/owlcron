package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestServerAdminCheckResolvesAnExplicitLoopbackAddress(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "discoveryadmin", types.Privileges{"admin": true})
	got := securityRequest(t, router, "/api/app/check_add_server", `{"hostname":"127.0.0.1"}`, admin)
	if got["code"] != float64(0) || got["hostname"] != "127.0.0.1" || got["ip"] != "127.0.0.1" {
		t.Fatalf("loopback check = %+v", got)
	}
	for _, body := range []string{`{}`, `{"hostname":""}`, `{`} {
		if got := securityRequest(t, router, "/api/app/check_add_server", body, admin); got["code"] == float64(0) {
			t.Fatalf("invalid discovery query %s accepted: %+v", body, got)
		}
	}
}

func TestServerAdminRemovalDeletesStoredWorkerAndOnlyWorker(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "workeradmin", types.Privileges{"admin": true})
	worker := &types.Server{Hostname: "worker-fixture", IP: "127.0.0.1"}
	if err := e.GetCommunication().SaveServerToStorage(worker); err != nil {
		t.Fatal(err)
	}
	got := securityRequest(t, router, "/api/app/remove_server", `{"hostname":"worker-fixture"}`, admin)
	if got["code"] != float64(0) {
		t.Fatalf("worker removal = %+v", got)
	}
	if _, err := e.GetStorage().Get(t.Context(), "servers:"+worker.Hostname); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("worker configuration survived removal: %v", err)
	}
	for _, body := range []string{`{}`, `{`} {
		if got := securityRequest(t, router, "/api/app/remove_server", body, admin); got["code"] == float64(0) {
			t.Fatalf("invalid removal accepted: %+v", got)
		}
	}
}

func TestServerAdminShutdownDistinguishesLocalLifecycleFromAbsentWorker(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "shutdownadmin", types.Privileges{"admin": true})
	for _, body := range []string{`{}`, `{`, `{"hostname":"worker-absent"}`} {
		if got := securityRequest(t, router, "/api/app/shutdown_server", body, admin); got["code"] == float64(0) {
			t.Fatalf("invalid shutdown accepted: %s %+v", body, got)
		}
	}
	select {
	case <-e.ShutdownRequested():
		t.Fatal("a remote request stopped the local node")
	default:
	}
	got := securityRequest(t, router, "/api/app/shutdown_server", `{"hostname":"`+e.Hostname()+`"}`, admin)
	if got["code"] != float64(0) || got["status"] != "shutdown_requested" {
		t.Fatalf("local shutdown = %+v", got)
	}
	select {
	case <-e.ShutdownRequested():
	default:
		t.Fatal("local shutdown did not signal the daemon")
	}
}

func TestServerAdminDirectHandlersValidateMethodsAndBody(t *testing.T) {
	e, _ := securityServer(t)
	s := NewServer(e, zap.NewNop())
	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
	}{
		{"add", s.handleAddServer}, {"remove", s.handleRemoveServer},
		{"restart", s.handleRestartServer}, {"shutdown", s.handleShutdownServer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, bad := range []struct{ method, input, want string }{
				{http.MethodGet, "", "Method not allowed"},
				{http.MethodPost, "{", "Invalid request body"},
				{http.MethodPost, "{}", "Missing hostname"},
			} {
				response := httptest.NewRecorder()
				tc.handler(response, httptest.NewRequest(bad.method, "/", strings.NewReader(bad.input)))
				var reply struct {
					Code        int
					Description string
				}
				if err := json.Unmarshal(response.Body.Bytes(), &reply); err != nil || reply.Code != 1 || !strings.Contains(reply.Description, bad.want) {
					t.Fatalf("%s %s = %s, %v", tc.name, bad.method, response.Body, err)
				}
			}
		})
	}
}
