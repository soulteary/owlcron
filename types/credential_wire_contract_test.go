package types

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestPrivilegeDecodingPreservesLegacyNumericFlags(t *testing.T) {
	var got Privileges
	if err := json.Unmarshal([]byte(`{"run":1,"delete":0,"read":true,"admin":false}`), &got); err != nil {
		t.Fatal(err)
	}
	want := Privileges{"run": true, "delete": false, "read": true, "admin": false}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded privileges = %v, want %v", got, want)
	}
}

func TestInvalidPrivilegeValuesLeaveOriginalFlagsInPlace(t *testing.T) {
	tests := []struct {
		name, input, message string
	}{
		{"list", `["run"]`, "cannot unmarshal array"},
		{"unsupported number", `{"run":true,"admin":2}`, `privilege "admin" must be a boolean or 0/1`},
		{"string", `{"run":true,"admin":"yes"}`, `privilege "admin" must be a boolean or 0/1`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := Privileges{"read": true}
			got := Privileges{"read": true}
			err := json.Unmarshal([]byte(tt.input), &got)
			if err == nil || !strings.Contains(err.Error(), tt.message) {
				t.Fatalf("decoding %s returned %v", tt.input, err)
			}
			if !reflect.DeepEqual(got, before) {
				t.Fatalf("invalid flags changed %v to %v", before, got)
			}
		})
	}
}

func TestAPIKeyDecodingAndDisplayPreserveStatusCompatibility(t *testing.T) {
	tests := []struct {
		name, input string
		want        bool
	}{
		{"legacy numeric", `{"id":"daily","active":1}`, true},
		{"explicit disabled", `{"id":"daily","active":1,"enabled":false}`, false},
		{"explicit enabled", `{"id":"daily","active":0,"enabled":"true"}`, true},
		{"missing uses default", `{"id":"daily"}`, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var key APIKey
			if err := json.Unmarshal([]byte(tt.input), &key); err != nil {
				t.Fatal(err)
			}
			if key.ID != "daily" || key.Enabled != tt.want {
				t.Fatalf("got key ID %q and enabled %t, want daily and %t", key.ID, key.Enabled, tt.want)
			}
			view := key.SafeMap()
			if view["id"] != "daily" || view["active"] != tt.want || view["enabled"] != tt.want {
				t.Fatalf("inconsistent key view: %v", view)
			}
		})
	}
	var key APIKey
	err := json.Unmarshal([]byte(`{"active":1,"enabled":[]}`), &key)
	if err == nil || key.Enabled {
		t.Fatalf("invalid canonical status returned %v with enabled=%t", err, key.Enabled)
	}
}

func TestUserDisplayOmitsAccountRecoveryDetails(t *testing.T) {
	user := User{
		Username: "operator", Email: "new@example.test", VerifiedEmail: "old@example.test",
		Password: "stored-password-hash", Enabled: true, Data: map[string]interface{}{"full_name": "Test Operator"},
		AccountActions: map[string]AccountAction{"verify": {Digest: "stored-action-digest"}},
	}
	view := user.SafeMap()
	if view["email_verified"] != false || view["enabled"] != true || view["full_name"] != "Test Operator" {
		t.Fatalf("unexpected user view: %v", view)
	}
	for _, name := range []string{"password", "verified_email", "account_actions", "account_email_requested_at"} {
		if _, present := view[name]; present {
			t.Errorf("user view exposed %s", name)
		}
	}
	user.VerifiedEmail = user.Email
	if user.SafeMap()["email_verified"] != true {
		t.Fatal("matching user address was not shown as verified")
	}
}
