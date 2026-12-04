package storage

import (
	"strings"
	"testing"

	"github.com/couchbase/gocb/v2"
)

func TestCouchbaseMetadataRejectsIncompleteSettingsBeforeDialing(t *testing.T) {
	t.Setenv("COUCHBASE_USERNAME", "")
	t.Setenv("COUCHBASE_PASSWORD", "")
	for _, tt := range []struct {
		name, want string
		options    map[string]any
	}{
		{"durability type", "durability must be a string", map[string]any{"durability": true}},
		{"unsupported durability", "invalid Couchbase durability", map[string]any{"durability": "typographical-error"}},
		{"incomplete endpoint", "requires connection_string, bucket, username and password", map[string]any{"bucket": "fixture"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store, err := NewCouchbaseStorage(&StorageConfig{Engine: "Couchbase", Options: tt.options})
			if store != nil || err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("invalid settings produced %v, want %q", err, tt.want)
			}
		})
	}
}

func TestCouchbaseMetadataMapsEachSupportedDurabilitySetting(t *testing.T) {
	for input, expected := range map[string]gocb.DurabilityLevel{
		"":                               gocb.DurabilityLevelUnknown,
		"none":                           gocb.DurabilityLevelNone,
		"majority":                       gocb.DurabilityLevelMajority,
		"majority_and_persist_to_active": gocb.DurabilityLevelMajorityAndPersistOnMaster,
		"persist_to_majority":            gocb.DurabilityLevelPersistToMajority,
	} {
		if got, err := couchbaseDurability(input); err != nil || got != expected {
			t.Fatalf("durability %q = %v, %v, want %v", input, got, err, expected)
		}
	}
}
