package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestEngineChecksRuntimeConfigurationBeforeOpeningStorage(t *testing.T) {
	tests := []struct {
		name, want string
		change     func(*types.Config)
	}{
		{"invalid HTTP settings", "HTTP timeouts", func(c *types.Config) { c.HTTPRequestTimeoutSeconds = -1 }},
		{"invalid webhook network", "invalid", func(c *types.Config) { c.WebHookAllowedCIDRs = []string{"invalid-network"} }},
		{"missing TLS key", "certificate and key must be configured together", func(c *types.Config) { c.ClusterTLSCertFile = "fixture-cert.pem" }},
		{"bad node key", "invalid node private key", func(c *types.Config) { c.NodeAuthPrivateKey = "%" }},
		{"missing webhook key file", "cannot load webhook signing secret", func(c *types.Config) {
			c.WebHookSigningKeyID = "fixture"
			c.WebHookSigningSecretFile = filepath.Join(c.StorageBaseDir, "missing-key")
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "metadata")
			cfg := &types.Config{StorageBaseDir: base}
			tt.change(cfg)
			e, err := NewEngine(cfg, nil)
			if err == nil || e != nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("construction returned %v, want %q", err, tt.want)
			}
			if _, err := os.Stat(base); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("invalid configuration opened metadata storage: %v", err)
			}
		})
	}
}
