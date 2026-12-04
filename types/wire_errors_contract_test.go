package types

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestLegacyBooleanDecodingRejectsMalformedJSON(t *testing.T) {
	flag := FlexBool(true)
	if err := flag.UnmarshalJSON([]byte("{")); err == nil || !flag.Bool() {
		t.Fatalf("malformed input changed the flag to %t or returned %v", flag, err)
	}
}

func TestStateRejectsIncompatibleLegacyEnabledField(t *testing.T) {
	state := State{Enabled: true}
	if err := json.Unmarshal([]byte(`{"enabled":{"unexpected":true}}`), &state); err == nil || !state.Enabled {
		t.Fatalf("malformed legacy state changed the enabled flag or returned %v", err)
	}
}

func TestEventsWithoutChainFieldsHaveNoSuccessOrFailureTargets(t *testing.T) {
	var event Event
	if err := json.Unmarshal([]byte(`{"id":"daily","title":"Daily","timing":false}`), &event); err != nil {
		t.Fatal(err)
	}
	if success, failure := event.GetChainIDs(), event.GetChainErrorIDs(); len(success) != 0 || len(failure) != 0 {
		t.Fatalf("omitted chains resolved to %v and %v", success, failure)
	}
}

func TestAccountEmailValidationRequiresAConfiguration(t *testing.T) {
	if err := ValidateAccountEmailConfig(nil); err == nil || !strings.Contains(err.Error(), "configuration is required") {
		t.Fatalf("configuration validation = %v", err)
	}
}
