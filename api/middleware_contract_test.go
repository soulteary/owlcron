package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestRequiredParametersSupportQueryAndJSONBody(t *testing.T) {
	tests := []struct{ name, method, target, body, want string }{
		{"get", http.MethodGet, "/fixture?id=a&limit=50", "", ""},
		{"post with query", http.MethodPost, "/fixture?id=a", `{"limit":50}`, ""},
		{"post with body", http.MethodPost, "/fixture", `{"id":"a","limit":50}`, ""},
		{"missing field", http.MethodPost, "/fixture", `{"id":"a"}`, "missing required parameter: limit"},
		{"malformed body", http.MethodPost, "/fixture?id=a", `{`, "missing required parameter: limit"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.target, strings.NewReader(tt.body))
			err := RequireParams(req, "id", "limit")
			if tt.want != "" {
				if err == nil || err.Error() != tt.want {
					t.Fatalf("missing parameter check returned %v, want %q", err, tt.want)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPrivilegeMiddlewareRetainsAuthContextAndChecksRequestedPermission(t *testing.T) {
	for _, tt := range []struct {
		name, want string
		auth       *AuthContext
	}{
		{"anonymous", "Authentication required", nil},
		{"unrelated permission", "Privilege 'run_events' required", &AuthContext{Privileges: map[string]bool{"edit_events": true}}},
		{"matching permission", "", &AuthContext{Privileges: map[string]bool{"run_events": true}}},
		{"administrator", "", &AuthContext{IsAdmin: true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/fixture", nil)
			if tt.auth != nil {
				req = SetAuthContext(req, tt.auth)
			}
			handler := RequirePrivilege("run_events")(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if GetAuthContext(r) != tt.auth {
					t.Error("authorized handler received a different authentication context")
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			assertMiddlewareResult(t, handler, req, tt.want)
		})
	}
}

func TestSignatureMiddlewareChecksRequiredHeadersAndTimestamp(t *testing.T) {
	const secret = "middleware-test-key"
	const target = "/fixture?label=nightly"
	now := time.Now()
	current := strconv.FormatInt(now.Unix(), 10)
	old := strconv.FormatInt(now.Add(-10*time.Minute).Unix(), 10)
	destination := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("label") != "nightly" {
			t.Error("signature validation modified the request")
		}
		w.WriteHeader(http.StatusNoContent)
	})
	handler := ValidateSignature(secret)(destination)
	for _, tt := range []struct{ name, signature, timestamp, want string }{
		{"missing signature", "", current, "Missing signature"},
		{"missing timestamp", "header", "", "Missing timestamp"},
		{"invalid signature", "invalid", current, "Invalid signature"},
		{"invalid timestamp", signFixtureRequest(t, secret, target, "yesterday"), "yesterday", "Invalid timestamp format"},
		{"expired timestamp", signFixtureRequest(t, secret, target, old), old, "Request timestamp expired"},
		{"valid request", signFixtureRequest(t, secret, target, current), current, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, target, nil)
			req.Header.Set("X-Timestamp", tt.timestamp)
			req.Header.Set("X-Signature", tt.signature)
			assertMiddlewareResult(t, handler, req, tt.want)
		})
	}
}

func signFixtureRequest(t *testing.T, secret, target, timestamp string) string {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, target, nil)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(request.Method + request.URL.Path + request.URL.RawQuery + timestamp))
	return hex.EncodeToString(mac.Sum(nil))
}

func assertMiddlewareResult(t *testing.T, handler http.Handler, req *http.Request, want string) {
	t.Helper()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if want == "" {
		if response.Code != http.StatusNoContent {
			t.Fatalf("request was not dispatched: HTTP %d, body %s", response.Code, response.Body.String())
		}
		return
	}
	var reply struct {
		Code        int    `json:"code"`
		Description string `json:"description"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &reply); err != nil || reply.Code == 0 || !strings.Contains(reply.Description, want) {
		t.Fatalf("request was rejected with %s, %v, want %q", response.Body.String(), err, want)
	}
}
