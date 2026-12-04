package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/soulteary/owlcron/engine"
	"github.com/soulteary/owlcron/types"
)

func TestAdministratorMiddlewareRejectsAnonymousAndRegularOperators(t *testing.T) {
	destination := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	handler := RequireAdmin(destination)
	unprivileged := httptest.NewRequest(http.MethodPost, "/fixture", nil)
	assertMiddlewareResult(t, handler, unprivileged, "Admin privileges required")
	unprivileged = SetAuthContext(unprivileged, &AuthContext{Privileges: map[string]bool{"run_events": true}})
	assertMiddlewareResult(t, handler, unprivileged, "Admin privileges required")
	privileged := SetAuthContext(httptest.NewRequest(http.MethodPost, "/fixture", nil), &AuthContext{IsAdmin: true})
	assertMiddlewareResult(t, handler, privileged, "")
}

func TestMasterMiddlewareRequiresTheActiveEngineLease(t *testing.T) {
	cfg := &types.Config{StorageBaseDir: t.TempDir(), LogDir: t.TempDir(), QueueDir: t.TempDir()}
	follower, err := engine.NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = follower.Shutdown() })
	leader, _ := securityServer(t)
	destination := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	req := httptest.NewRequest(http.MethodPost, "/fixture", nil)
	assertMiddlewareResult(t, RequireMaster(follower)(destination), req, "Current master server required")
	assertMiddlewareResult(t, RequireMaster(leader)(destination), req, "")
}
