package types

import (
	"strings"
	"testing"
)

func TestHTTPMountValidation(t *testing.T) {
	tooManyProxies := make([]string, 1025)
	tests := []struct {
		name string
		conf *Config
		want string
	}{
		{"nil configuration", nil, "configuration is required"},
		{"reserved mount", &Config{BasePath: "/cluster"}, "base_path must"},
		{"empty mount segment", &Config{BasePath: "/jobs//history"}, "base_path must"},
		{"different public mount", &Config{BasePath: "/jobs", BaseAppURL: "https://owlcron.example.test/"}, "base_app_url path must match"},
		{"invalid public URL", &Config{BasePath: "/jobs", BaseAppURL: "%"}, "base_app_url path must match"},
		{"proxy limit", &Config{TrustedProxyCIDRs: tooManyProxies}, "too many trusted proxy networks"},
		{"nested mount", &Config{BasePath: "/jobs/nightly_reports", BaseAppURL: "https://owlcron.example.test/jobs/nightly_reports/"}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateHTTPConfig(tt.conf)
			if tt.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("ValidateHTTPConfig returned %v, want %q", err, tt.want)
			}
		})
	}
}
