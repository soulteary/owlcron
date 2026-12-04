package api

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/engine"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestEmailVerificationRequestKeepsTheOldAddressUntilConfirmation(t *testing.T) {
	e, router, user, session := pendingEmailVerificationFixture(t)
	for _, tc := range []struct{ body, want string }{
		{`{"email":"replacement@example.test","current_password":"verified-password"}`, "Email verification is unavailable"},
		{`{"email":"replacement@example.test","extra":true}`, "Invalid request body"},
	} {
		reply := securityRequest(t, router, "/api/user/request_email_verification", tc.body, session)
		assertEmailRequestRejected(t, reply, tc.want)
	}
	e.GetConfig().AccountEmailEnabled = true
	reply := securityRequest(t, router, "/api/user/request_email_verification", `{"email":"replacement@example.test","current_password":"verified-password"}`, session)
	description, _ := reply["description"].(string)
	if reply["code"] != float64(0) || !strings.Contains(description, "current email remains active") {
		t.Fatalf("verification request = %+v", reply)
	}
	pending := readPendingEmailChange(t, e, user)
	if len(pending.AccountActions) != 1 {
		t.Fatalf("pending verification count = %d", len(pending.AccountActions))
	}
	for _, action := range pending.AccountActions {
		if action.Email != "replacement@example.test" || action.OriginalEmail != user.Email || action.Digest == "" {
			t.Fatalf("pending action did not record the replacement and original addresses")
		}
	}
	reply = securityRequest(t, router, "/api/user/request_email_verification", `{"email":"second@example.test","current_password":"verified-password"}`, session)
	assertEmailRequestRejected(t, reply, "Unable to send verification email. Please retry later.")
	afterCooldown := readPendingEmailChange(t, e, user)
	if len(afterCooldown.AccountActions) != 1 {
		t.Fatalf("cooldown changed the pending action count to %d", len(afterCooldown.AccountActions))
	}
	for _, action := range afterCooldown.AccountActions {
		if action.Email != "replacement@example.test" {
			t.Fatalf("cooldown request replaced the original pending address")
		}
	}
}

func TestEmailVerificationRejectsInvalidAddressesPasswordsAndTokens(t *testing.T) {
	e, router, user, session := pendingEmailVerificationFixture(t)
	e.GetConfig().AccountEmailEnabled = true
	for _, tc := range []struct{ body, want string }{
		{`{"email":"not an address","current_password":"verified-password"}`, "Invalid email address or current password"},
		{`{"email":"replacement@example.test","current_password":"wrong-password"}`, "Invalid current password"},
	} {
		reply := securityRequest(t, router, "/api/user/request_email_verification", tc.body, session)
		assertEmailRequestRejected(t, reply, tc.want)
	}
	if got := readPendingEmailChange(t, e, user); len(got.AccountActions) != 0 {
		t.Fatalf("invalid request queued an account change")
	}
	for _, body := range []string{`{"user_id":"verification-fixture"}`, `{"user_id":"verification-fixture","token":"unknown-token"}`} {
		reply := securityRequest(t, router, "/api/user/verify_email", body, "")
		assertEmailRequestRejected(t, reply, "Invalid or expired verification link")
	}
	if got := readPendingEmailChange(t, e, user); len(got.AccountActions) != 0 {
		t.Fatalf("invalid confirmation changed the account")
	}
}

func pendingEmailVerificationFixture(t *testing.T) (*engine.Engine, http.Handler, *types.User, string) {
	t.Helper()
	// Build the normal storage and notification queue without starting a
	// delivery worker. These tests check the HTTP and persistent state effects.
	config := &types.Config{
		SecretKey: "verification-fixture-local-secret-key", BaseAppURL: "https://owlcron.example.test",
		StorageBaseDir: t.TempDir(), LogDir: t.TempDir(), QueueDir: t.TempDir(),
	}
	e, err := engine.NewEngine(config, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Shutdown() })
	password, err := e.HashPassword("verified-password")
	if err != nil {
		t.Fatal(err)
	}
	user := &types.User{
		ID: "verification-fixture", Username: "emailowner", Enabled: true, Password: password,
		Email: "current@example.test", VerifiedEmail: "current@example.test",
	}
	if err := e.SaveUserToStorage(user); err != nil {
		t.Fatal(err)
	}
	session := &types.Session{ID: "verification-fixture-session", UserID: user.ID, Expires: time.Now().Add(time.Hour).Unix()}
	if err := e.SaveSessionToStorage(session); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	NewServer(e, zap.NewNop()).RegisterRoutes(mux)
	return e, mux, user, session.ID
}

func readPendingEmailChange(t *testing.T, e *engine.Engine, initial *types.User) *types.User {
	t.Helper()
	saved, err := e.LoadUserFromStorage(initial.ID)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Email != initial.Email || saved.VerifiedEmail != initial.VerifiedEmail {
		t.Fatalf("unconfirmed request changed the active email address")
	}
	return saved
}

func assertEmailRequestRejected(t *testing.T, reply map[string]any, want string) {
	t.Helper()
	if reply["code"] == float64(0) || reply["description"] != want {
		t.Fatalf("verification response = %+v, want %q", reply, want)
	}
}
