package engine

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestWebhookPayloadSanitizationPreservesMeaningfulTypedFields(t *testing.T) {
	type report struct {
		Healthy bool
		Count   uint16
		Ratio   float64 `json:"ratio"`
		Secret  string
		Omitted string `json:"-"`
		hidden  string
	}
	e := &Engine{}
	var optional *report
	var list []report
	var labels map[string]string
	data := map[string]any{
		"report":        &report{Healthy: true, Count: 12, Ratio: 0.5, Secret: "private-value", Omitted: "internal-value", hidden: "unexported-value"},
		"list":          list,
		"optional":      optional,
		"labels":        labels,
		"unsafe_shape":  map[int]string{1: "int-index-value"},
		"invalid_value": complex(2, 3),
	}
	body, err := json.Marshal(e.sanitizeWebHookData(data))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"invalid_value":"[REDACTED]","labels":null,"list":null,"optional":null,"report":{"Count":12,"Healthy":true,"Secret":"[REDACTED]","ratio":0.5},"unsafe_shape":"[REDACTED]"}`
	if string(body) != want {
		t.Fatalf("detached payload = %s, want %s", body, want)
	}
	if payload := e.sanitizeWebHookData(nil); payload == nil || len(payload) != 0 {
		t.Fatalf("uninitialized payload should produce an empty object: %#v", payload)
	}
}

func TestWebhookPayloadSanitizationBoundsLargeArrays(t *testing.T) {
	values := make([]uint16, 12_000)
	for i := range values {
		values[i] = uint16(i + 1)
	}
	e := &Engine{}
	safe := e.sanitizeWebHookData(map[string]any{"samples": values})
	samples, ok := safe["samples"].([]any)
	if !ok || len(samples) > 10_000 || len(samples) < 2 || samples[0] != uint64(1) || samples[1] != uint64(2) {
		t.Fatalf("bounded samples = %T, count %d", safe["samples"], len(samples))
	}
}

func TestWebhookDiagnosticsRedactBlobCredentialsAndMalformedURLParts(t *testing.T) {
	e := &Engine{config: &types.Config{BlobStorage: &types.BlobStorageConfig{Stores: map[string]types.BlobStoreConfig{
		"logs": {AccessKey: "fixture-access", SecretKey: "fixture-secret", SessionToken: "fixture-session"},
	}}}}
	text := "blob sent fixture-access fixture-secret fixture-session, https://example.test/a%ZZ, https://example.test/path?label=%ZZ&token=opaque"
	sanitized := e.RedactSensitiveText(text)
	for _, name := range []string{"fixture-access", "fixture-secret", "fixture-session", "%ZZ", "opaque"} {
		if strings.Contains(sanitized, name) {
			t.Fatalf("diagnostic included private %q", name)
		}
	}
	for _, marker := range []string{"blob sent", "[REDACTED URL]", "https://example.test/path?redacted"} {
		if !strings.Contains(sanitized, marker) {
			t.Fatalf("diagnostic lost %q: %s", marker, sanitized)
		}
	}
}
