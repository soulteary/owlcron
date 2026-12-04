package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestLoginRejectsIncompleteOrTrailingPayloadWithoutIssuingSession(t *testing.T) {
	server, _ := loginSecurityFixture(t)
	for _, tc := range []struct{ body, want, address string }{
		{`{"username":"proxyuser","password":"valid-password-123"} {}`, "Invalid request body", "192.0.2.1:1234"},
		{`{"username":"proxyuser","password":"`, "Invalid request body", "192.0.2.2:1234"},
		{`{"username":"proxyuser"}`, "Invalid username or password", "192.0.2.3:1234"},
		{`{"username":"proxyuser","password":"` + strings.Repeat("x", 73) + `"}`, "Invalid username or password", "192.0.2.4:1234"},
	} {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/user/login", strings.NewReader(tc.body))
		req.RemoteAddr = tc.address
		server.handleUserLogin(w, req)
		var reply map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil {
			t.Fatal(err)
		}
		if reply["code"] == float64(0) || reply["description"] != tc.want || reply["session_id"] != nil || w.Header().Get("Set-Cookie") != "" {
			t.Fatalf("invalid login returned %+v or issued a cookie", reply)
		}
		if got := w.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("login validation has cache policy %q", got)
		}
	}
}

func TestResumeSessionViaLegacyQueryAndRejectRevokedSession(t *testing.T) {
	e, router := securityServer(t)
	session := addSecurityUser(t, e, "query-session-owner", types.Privileges{})
	path := "/api/user/resume_session/v1"
	before := queryResumeFixture(t, router, path+"?session_id="+url.QueryEscape(session))
	if before["code"] != float64(0) || before["username"] != "query-session-owner" || before["session_id"] != session {
		t.Fatalf("query session resume = %+v", before)
	}
	assertAPIRejection(t, queryResumeFixture(t, router, path), "No session ID provided")
	if err := e.DeleteSessionFromStorage(session); err != nil {
		t.Fatal(err)
	}
	assertAPIRejection(t, queryResumeFixture(t, router, path+"?session_id="+url.QueryEscape(session)), "Invalid or expired session")
}

func queryResumeFixture(t *testing.T, router http.Handler, path string) map[string]any {
	t.Helper()
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	var reply map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil {
		t.Fatal(err)
	}
	return reply
}

func TestPasswordRecoveryRejectsInvalidAddressAndUnissuedToken(t *testing.T) {
	e, router, user, _ := pendingEmailVerificationFixture(t)
	e.GetConfig().AccountEmailEnabled = true
	const forgot = "/api/user/forgot_password"
	for _, body := range []string{
		`{"username":"","email":"current@example.test"}`,
		`{"username":"emailowner","email":"Fixture Name <current@example.test>"}`,
	} {
		assertAPIRejection(t, securityRequest(t, router, forgot, body, ""), "Enter a valid username and email address")
	}
	token := strings.Repeat("1", 64)
	response := securityRequest(t, router, "/api/user/reset_password", `{"user_id":"verification-fixture","token":"`+token+`","new_password":"proposed-password","confirm_password":"proposed-password"}`, "")
	assertAPIRejection(t, response, "Invalid or expired password reset link")
	current := readPendingEmailChange(t, e, user)
	if current.Password != user.Password || len(current.AccountActions) != 0 {
		t.Fatal("invalid request changed credentials or created a recovery action")
	}
}

func TestPasswordResetHandlerDoesNotAcceptAnIncompleteRequest(t *testing.T) {
	e, _ := securityServer(t)
	s := NewServer(e, zap.NewNop())
	assertConfigurationRequestError(t, s.handleResetPassword, http.MethodPost, `{`, "Invalid request body")
}

func TestAdminCanReplacePrivilegesWithoutChangingCredentials(t *testing.T) {
	e, router := securityServer(t)
	admin := addSecurityUser(t, e, "permissions-owner", types.Privileges{"admin": true})
	managed := addSecurityUser(t, e, "permissions-managed", types.Privileges{"run_events": true})
	record, err := e.LoadUserByUsernameFromStorage("permissions-managed")
	if err != nil {
		t.Fatal(err)
	}
	before, err := e.GetStorage().Get(t.Context(), "users:"+record.ID)
	if err != nil {
		t.Fatal(err)
	}
	update := securityRequest(t, router, "/api/user/admin_update", `{"username":"permissions-managed","privileges":{"edit_events":1}}`, admin)
	user, ok := update["user"].(map[string]any)
	if update["code"] != float64(0) || !ok || user["password"] != nil {
		t.Fatalf("privilege update returned %+v", update)
	}
	after, err := e.GetStorage().Get(t.Context(), "users:"+record.ID)
	if err != nil || bytes.Equal(before, after) {
		t.Fatalf("privilege update did not write the canonical account: %v", err)
	}
	current, err := e.LoadUserByUsernameFromStorage("permissions-managed")
	if err != nil || !current.Privileges["edit_events"] || current.Privileges["run_events"] || current.Password != record.Password {
		t.Fatalf("privilege update changed the wrong fields: %v", err)
	}
	reply := securityRequest(t, router, "/api/user/resume_session", `{}`, managed)
	if reply["code"] != float64(0) || reply["username"] != "permissions-managed" {
		t.Fatalf("unchanged credential revision invalidated the session: %+v", reply)
	}
}

func TestCanceledLoginDoesNotIssueSession(t *testing.T) {
	server, _ := loginSecurityFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/user/login", strings.NewReader(`{"username":"proxyuser","password":"valid-password-123"}`))
	response := httptest.NewRecorder()
	server.handleUserLogin(response, request)
	if response.Body.Len() != 0 || response.Header().Get("Set-Cookie") != "" {
		t.Fatalf("canceled login returned %q or issued a session", response.Body.String())
	}
}

func TestPasswordRecoveryStorageErrorKeepsThePublicReplyGeneric(t *testing.T) {
	e, router, user, _ := pendingEmailVerificationFixture(t)
	e.GetConfig().AccountEmailEnabled = true
	original := []byte("{")
	if err := e.GetStorage().Put(t.Context(), "users:"+user.ID, original); err != nil {
		t.Fatal(err)
	}
	reply := securityRequest(t, router, "/api/user/forgot_password", `{"username":"emailowner","email":"current@example.test"}`, "")
	if reply["code"] != float64(0) || reply["description"] != recoveryRequestMessage {
		t.Fatalf("password recovery exposed a storage error: %+v", reply)
	}
	if got, err := e.GetStorage().Get(t.Context(), "users:"+user.ID); err != nil || !bytes.Equal(got, original) {
		t.Fatalf("failed recovery changed the unreadable account: %v", err)
	}
}

func TestAdministratorListClampsPaginationAndReportsUnreadableIndex(t *testing.T) {
	e, router := securityServer(t)
	administrator := addSecurityUser(t, e, "user-list-owner", types.Privileges{"admin": true})
	const path = "/api/user/admin_get_users"
	reply := securityRequest(t, router, path, `{"offset":"-1","limit":100000}`, administrator)
	if rows, ok := reply["rows"].([]any); !ok || len(rows) != 2 || reply["code"] != float64(0) {
		t.Fatalf("bounded administrator list = %+v", reply)
	}
	if err := e.GetStorage().Put(t.Context(), "users", []byte("{")); err != nil {
		t.Fatal(err)
	}
	reply = securityRequest(t, router, path, `{}`, administrator)
	assertAPIRejection(t, reply, "unexpected end")
	if reply["rows"] != nil {
		t.Fatalf("damaged user index returned a partial list: %+v", reply)
	}
}
