package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"golang.org/x/crypto/bcrypt"
)

func TestAdminUserExistenceLookupUsesCanonicalAccounts(t *testing.T) {
	e, handler := securityServer(t)
	admin := addSecurityUser(t, e, "account-manager", types.Privileges{"admin": true})
	const path = "/api/app/check_user_exists"
	for _, tc := range []struct {
		query string
		found bool
	}{
		{"account-manager", true},
		{"absent-account", false},
	} {
		req := httptest.NewRequest(http.MethodGet, path+"?username="+tc.query, nil)
		req.Header.Set("X-Session-ID", admin)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		var reply struct {
			Code     int    `json:"code"`
			Username string `json:"username"`
			Exists   bool   `json:"exists"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil || reply.Code != 0 || reply.Username != tc.query || reply.Exists != tc.found {
			t.Fatalf("account lookup returned %s, %v", w.Body.String(), err)
		}
	}
	assertAPIRejection(t, securityRequest(t, handler, path, `{}`, admin), "Missing username")
}

func TestOwnAccountRequiresCurrentCredentialsAndDeletesSession(t *testing.T) {
	e, h := securityServer(t)
	const user = "local-operator"
	const password = "fixture-owner-password"
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.SaveUserToStorage(&types.User{ID: user, Username: user, Password: string(hash), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	const session = "local-operator-session"
	if err := e.SaveSessionToStorage(&types.Session{ID: session, UserID: user, Expires: time.Now().Add(time.Minute).Unix()}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ action, payload, want string }{
		{"update", `{"username":"another-account","old_password":"fixture-owner-password"}`, "Own user account required"},
		{"update", `{"username":"local-operator","old_password":"different-password","full_name":"Changed"}`, "Invalid current password"},
		{"update", `{"username":"local-operator","old_password":"fixture-owner-password","enabled":false}`, "Cannot change account permissions"},
		{"update", `{"username":"local-operator","old_password":"fixture-owner-password","new_password":"short"}`, "Password must contain 12-72 bytes"},
		{"delete", `{"username":"local-operator","password":"different-password"}`, "Invalid account credentials"},
	} {
		assertAPIRejection(t, securityRequest(t, h, "/api/user/"+tc.action, tc.payload, session), tc.want)
	}
	current, err := e.LoadUserByUsernameFromStorage(user)
	if err != nil || !current.Enabled || current.Password != string(hash) || current.Data["full_name"] != nil {
		t.Fatalf("invalid requests mutated own account: %v", err)
	}
	reply := securityRequest(t, h, "/api/user/delete", `{"username":"local-operator","password":"fixture-owner-password"}`, session)
	if reply["code"] != float64(0) {
		t.Fatalf("self-deletion = %+v", reply)
	}
	if _, err := e.LoadUserFromStorage(user); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("deleted account is still available: %v", err)
	}
	assertAPIRejection(t, securityRequest(t, h, "/api/user/resume_session", `{}`, session), "Invalid or expired session")
}

func TestAdminUpdateAcceptsLegacyActiveAndPreservesCredentials(t *testing.T) {
	e, h := securityServer(t)
	admin := addSecurityUser(t, e, "status-manager", types.Privileges{"admin": true})
	_ = addSecurityUser(t, e, "managed-user", types.Privileges{"run_events": true})
	assertAPIRejection(t, securityRequest(t, h, "/api/user/admin_update", `{"username":"absent","active":0}`, admin), "User not found")
	assertAPIRejection(t, securityRequest(t, h, "/api/user/admin_delete", `{"username":"absent"}`, admin), "User not found")
	result := securityRequest(t, h, "/api/user/admin_update", `{"username":"managed-user","active":0,"full_name":"  Retired Operator  "}`, admin)
	user, ok := result["user"].(map[string]any)
	if result["code"] != float64(0) || !ok || user["enabled"] != false || user["active"] != false || user["full_name"] != "Retired Operator" {
		t.Fatalf("legacy activity update = %+v", result)
	}
	record, err := e.LoadUserFromStorage("managed-user")
	if err != nil || record.Enabled || !record.Privileges["run_events"] {
		t.Fatalf("canonical account update = %v", err)
	}
}

func assertAPIRejection(t *testing.T, reply map[string]any, want string) {
	t.Helper()
	description, _ := reply["description"].(string)
	if reply["code"] == float64(0) || !strings.Contains(description, want) {
		t.Fatalf("got %+v, want error containing %q", reply, want)
	}
}
