package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/engine"
	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestAdministratorAccountCreationValidatesInputAndEnabledFlag(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "account-owner", types.Privileges{"admin": true})
	for _, tc := range []struct{ payload, want string }{
		{`{"password":"a-long-fixture-password"}`, "Username and password are required"},
		{`{"username":"two words","password":"a-long-fixture-password"}`, "Invalid username"},
		{`{"username":"bad-length","password":"short"}`, "Password must contain 12-72 bytes"},
		{`{"username":"admin","password":"a-long-fixture-password"}`, "Username already exists"},
		{`{"username":"bad-email","password":"a-long-fixture-password","email":"not-an-email"}`, "invalid email format"},
	} {
		reply := securityRequest(t, router, "/api/user/admin_create", tc.payload, admin)
		if reply["code"] == float64(0) || reply["description"] != tc.want {
			t.Fatalf("create result = %+v, want %q", reply, tc.want)
		}
	}
	reply := securityRequest(t, router, "/api/user/admin_create", `{"username":"disabled-worker","password":"a-long-fixture-password","enabled":false,"active":true}`, admin)
	if reply["code"] != float64(0) {
		t.Fatalf("create disabled user = %+v", reply)
	}
	saved, err := e.LoadUserByUsernameFromStorage("disabled-worker")
	if err != nil || saved.Enabled || len(saved.Privileges) != 0 {
		t.Fatal("enabled flag did not override the legacy active flag")
	}
}

func TestProfileEditRejectsInvalidChangesAndStoresTrimmedFields(t *testing.T) {
	e, router := securityServer(t)
	user := &types.User{ID: "profile-owner", Username: "profile-owner", Enabled: true, Email: "old@example.test"}
	hash, err := e.HashPassword("profile-fixture-password")
	if err != nil {
		t.Fatal(err)
	}
	user.Password = hash
	if err := e.SaveUserToStorage(user); err != nil {
		t.Fatal(err)
	}
	session := &types.Session{ID: "profile-fixture-session", UserID: user.ID, Expires: time.Now().Add(time.Hour).Unix()}
	if err := e.SaveSessionToStorage(session); err != nil {
		t.Fatal(err)
	}
	assertProfileRejections(t, router, session.ID)
	reply := securityRequest(t, router, "/api/user/update", `{"username":"profile-owner","old_password":"profile-fixture-password","email":"new@example.test ","full_name":"  Sample Worker  "}`, session.ID)
	if reply["code"] != float64(0) {
		t.Fatalf("own profile update = %+v", reply)
	}
	got, err := e.LoadUserByUsernameFromStorage(user.Username)
	if err != nil || got.Email != "new@example.test" || got.Data["full_name"] != "Sample Worker" || got.Password != hash {
		t.Fatal("profile update did not preserve the identity and store the edited fields")
	}
}

func assertProfileRejections(t *testing.T, router http.Handler, session string) {
	t.Helper()
	for _, tc := range []struct{ body, want string }{
		{`{"username":"someone-else","old_password":"profile-fixture-password"}`, "Own user account required"},
		{`{"username":"profile-owner","old_password":"wrong-password"}`, "Invalid current password"},
		{`{"username":"profile-owner","old_password":"profile-fixture-password","new_password":"short"}`, "Password must contain 12-72 bytes"},
		{`{"username":"profile-owner","old_password":"profile-fixture-password","email":"not an email"}`, "invalid email format"},
	} {
		reply := securityRequest(t, router, "/api/user/update", tc.body, session)
		if reply["code"] == float64(0) || reply["description"] != tc.want {
			t.Fatalf("profile update = %+v, want %q", reply, tc.want)
		}
	}
}

func TestStandaloneServerRegistrationAcceptsLocalNodeOnly(t *testing.T) {
	e, err := engine.NewEngine(&types.Config{
		Hostname: "127.0.0.1", SecretKey: "local-fixture-with-at-least-32-bytes",
		StorageBaseDir: t.TempDir(), LogDir: t.TempDir(), QueueDir: t.TempDir(),
	}, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Shutdown() })
	server := NewServer(e, zap.NewNop())
	assertConfigurationRequestError(t, server.handleAddServer, http.MethodPost, `{"hostname":"worker.invalid"}`, "requires shared_storage")
	w := httptest.NewRecorder()
	server.handleAddServer(w, httptest.NewRequest(http.MethodPost, "/api/app/add_server", strings.NewReader(`{"hostname":"127.0.0.1"}`)))
	var reply map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil || reply["code"] != float64(0) {
		t.Fatalf("local server registration = %s, %v", w.Body, err)
	}
	data, err := e.GetStorage().Get(t.Context(), "servers:127.0.0.1")
	var saved types.Server
	if err != nil || json.Unmarshal(data, &saved) != nil || saved.Hostname != "127.0.0.1" || saved.IP != "127.0.0.1" {
		t.Fatalf("persisted server = %+v, %v", saved, err)
	}
	if _, err := e.GetStorage().Get(t.Context(), "servers:worker.invalid"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("rejected worker registration created a record: %v", err)
	}
}
