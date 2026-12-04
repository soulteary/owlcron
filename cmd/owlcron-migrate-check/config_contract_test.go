package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/migration"
)

func TestMigrationConfigurationFindingsExcludeInputValues(t *testing.T) {
	export := "../../migration/testdata/cronicle-export.txt"
	config := filepath.Join(t.TempDir(), "cronicle.json")
	const value = "fixture-value-only-in-input"
	if err := os.WriteFile(config, []byte(`{"unknown_option":"`+value+`"}`), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"--export", export, "--config", config}
	var out bytes.Buffer
	if err := run(args, &out); err != nil {
		t.Fatal(err)
	}
	var report migration.Report
	if err := json.Unmarshal(out.Bytes(), &report); err != nil || !report.ReadOnly {
		t.Fatalf("expected a read-only JSON report: %v, %s", err, out.Bytes())
	}
	count := 0
	for _, finding := range report.Findings {
		if finding.Section == "configuration" {
			count++
			switch finding.Code {
			case "independent_configuration", "unknown_configuration_fields":
			default:
				t.Fatalf("unexpected configuration finding: %+v", finding)
			}
		}
	}
	if count != 2 || strings.Contains(out.String(), value) {
		t.Fatalf("report contains %d configuration findings or exposes an input value", count)
	}

	if err := os.WriteFile(config, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := run(args, &out); err == nil || err.Error() != "invalid configuration object" || out.Len() != 0 {
		t.Fatalf("malformed configuration: output=%q, error=%v", out.String(), err)
	}
}

func TestMigrationCLIReportsInvalidFlagsAndOutputFailures(t *testing.T) {
	var out bytes.Buffer
	if err := run([]string{"--unknown"}, &out); err == nil || !strings.HasPrefix(err.Error(), "usage:") || out.Len() != 0 {
		t.Fatalf("unknown flag: output=%q, error=%v", out.String(), err)
	}
	failed := errors.New("output unavailable")
	writer := failMigrationOutput{failed}
	for _, args := range [][]string{{"--help"}, {"--export", "../../migration/testdata/cronicle-export.txt"}} {
		if err := run(args, writer); !errors.Is(err, failed) {
			t.Fatalf("run(%v) = %v, want output error", args, err)
		}
	}
}

type failMigrationOutput struct{ err error }

func (w failMigrationOutput) Write([]byte) (int, error) {
	return 0, w.err
}
