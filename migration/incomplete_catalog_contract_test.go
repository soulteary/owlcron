package migration

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestMigrationCheckReportsMissingPluginsAndInvalidEventLimitsTogether(t *testing.T) {
	source := strings.NewReplacer(
		`"id":"daily","title":"Daily"`, `"id":"daily","title":"Daily","timeout":-1`,
		`"plugin":"shell","category":"general","target":"all","timing":{"hours":[9]`, `"plugin":"unavailable-fixture-plugin","category":"general","target":"all","timing":{"hours":[9]`,
		`"title":"Shell Script"`, `"title":"Shell Script","review_before_migration":true`,
	).Replace(fixture(t))
	report, err := Check(strings.NewReader(source), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, code := range []string{"missing_plugin", "event_validation", "extra_fields"} {
		if !hasCode(report, code) {
			t.Fatalf("missing finding %q: %+v", code, report.Findings)
		}
	}
	raw, err := json.Marshal(report)
	if err != nil || strings.Contains(string(raw), "unavailable-fixture-plugin") {
		t.Fatalf("report exposes input values or cannot be encoded: %v", err)
	}
}

func TestMigrationCheckCannotSelectAnAmbiguousCatalogIdentifier(t *testing.T) {
	source := strings.Replace(fixture(t), `"id":"manual"`, `"id":"daily"`, 1)
	report, err := Check(strings.NewReader(source), nil)
	if report != nil || err == nil || !strings.Contains(err.Error(), "missing or duplicate identifier in list schedule") {
		t.Fatalf("ambiguous schedule produced a report: %+v, %v", report, err)
	}
}

func TestMigrationCheckRejectsRecordObjectWithTrailingData(t *testing.T) {
	report, err := Check(strings.NewReader(fixture(t)+"review/record - {} {}\n"), nil)
	if report != nil || err == nil || !strings.Contains(err.Error(), "invalid export object at line") {
		t.Fatalf("ambiguous record produced a report: %+v, %v", report, err)
	}
}
