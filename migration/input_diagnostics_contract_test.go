package migration

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func TestCheckExplainsUnavailableAndIncompleteMigrationInputs(t *testing.T) {
	data := fixture(t)
	unavailable := iotest.ErrReader(errors.New("underlying private read error"))
	tests := []struct {
		name   string
		export io.Reader
		config io.Reader
		want   string
	}{
		{"export read failed", unavailable, nil, "read export"},
		{"missing list", strings.NewReader(strings.ReplaceAll(data, "global/api_keys", "archived/api_keys")), nil, "missing required list api_keys"},
		{"mismatched user detail", strings.NewReader(strings.Replace(data, `"username":"fixture_user"`, `"username":"former_user"`, 1)), nil, "user detail does not match list"},
		{"nonobject page item", strings.NewReader(strings.Replace(data, `{"username":"fixture_user"}]`, `"fixture_user"]`, 1)), nil, "invalid item in list users"},
		{"configuration read failed", strings.NewReader(data), unavailable, "read configuration"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			report, err := Check(tt.export, tt.config)
			if err == nil || err.Error() != tt.want || report != nil {
				t.Fatalf("got report %v and error %v, want %q", report, err, tt.want)
			}
		})
	}
}

func TestCheckReportsCorrespondingSectionForInvalidCatalogRows(t *testing.T) {
	source := strings.NewReplacer(
		`"title":"General"`, `"title":7`,
		`"regexp":"."`, `"regexp":"["`,
		`"title":"Shell Script"`, `"title":false`,
		`"title":"Daily"`, `"title":true`,
		`"title":"Manual"`, `"title":"Manual","cwd":"/work","review_required":true`,
	).Replace(fixture(t))
	source += "archived/legacy_notifications - {}\n"
	report, err := Check(strings.NewReader(source), strings.NewReader(`{"http_port":"invalid"}`))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Finding{
		"invalid_category":        {Section: "categories", Item: 1, Status: "unsupported"},
		"invalid_group":           {Section: "server_groups", Item: 1, Status: "unsupported"},
		"invalid_plugin":          {Section: "plugins", Item: 1, Status: "unsupported"},
		"invalid_event":           {Section: "schedule", Item: 1, Status: "unsupported"},
		"event_execution_context": {Section: "schedule", Item: 2, Status: "requires_conversion"},
		"extra_fields":            {Section: "schedule", Item: 2, Status: "requires_conversion"},
		"configuration_types":     {Section: "configuration", Status: "unsupported"},
		"unknown_storage_records": {Section: "export", Status: "unsupported"},
	}
	for _, finding := range report.Findings {
		expected, ok := want[finding.Code]
		if !ok {
			continue
		}
		if finding.Section != expected.Section || finding.Item != expected.Item || finding.Status != expected.Status {
			t.Errorf("unexpected finding %#v for %s", finding, finding.Code)
		}
		delete(want, finding.Code)
	}
	if len(want) != 0 {
		t.Fatalf("missing findings: %v", want)
	}
}
