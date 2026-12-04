package types

import (
	"encoding/json"
	"slices"
	"testing"
)

func TestCloneJobSnapshotDoesNotShareMutableState(t *testing.T) {
	days := 4
	job := &Job{
		LogExpireDays: &days,
		Params:        map[string]interface{}{"nested": map[string]interface{}{"value": "initial"}},
		ChainData:     map[string]interface{}{"list": []string{"first"}},
		ChainParams:   map[string]interface{}{"list": []interface{}{"initial", map[string]interface{}{"count": 2}}},
		Env:           map[string]string{"mode": "original"},
		CPU:           &ResourceUsage{Count: 2}, Mem: &ResourceUsage{Current: 512},
		Perf: []string{"elapsed"}, Table: []interface{}{"name"}, HTML: map[string]interface{}{"body": "initial"},
		UpdateEvent: map[string]interface{}{"name": "original"},
	}
	result := CloneJob(job)
	*result.LogExpireDays = 2
	result.Params["nested"].(map[string]interface{})["value"] = "changed"
	result.ChainData["list"].([]string)[0] = "changed"
	result.ChainParams["list"].([]interface{})[1].(map[string]interface{})["count"] = 3
	result.Env["mode"], result.CPU.Count, result.Mem.Current = "changed", 3, 600
	result.Perf.([]string)[0], result.Table.([]interface{})[0] = "changed", "changed"
	result.HTML.(map[string]interface{})["body"], result.UpdateEvent["name"] = "changed", "changed"
	if *job.LogExpireDays != 4 || job.Params["nested"].(map[string]interface{})["value"] != "initial" ||
		job.ChainData["list"].([]string)[0] != "first" || job.ChainParams["list"].([]interface{})[1].(map[string]interface{})["count"] != 2 ||
		job.Env["mode"] != "original" || job.CPU.Count != 2 || job.Mem.Current != 512 ||
		job.Perf.([]string)[0] != "elapsed" || job.Table.([]interface{})[0] != "name" ||
		job.HTML.(map[string]interface{})["body"] != "initial" || job.UpdateEvent["name"] != "original" {
		t.Fatalf("editing clone modified source: %+v", job)
	}
	if CloneJob(nil) != nil || CloneEvent(nil) != nil || CloneMap(nil) != nil {
		t.Fatal("nil snapshots changed shape")
	}
}

func TestCloneEventSnapshotKeepsIndependentTimingAndChains(t *testing.T) {
	days := 4
	event := &Event{
		LogExpireDays: &days,
		Chain:         json.RawMessage(`"downstream"`), ChainError: json.RawMessage(`["notify","retry"]`),
		Timing: &Timing{Minutes: []int{5}, Hours: []int{1}, Weekdays: []int{2}, Days: []int{4}, Months: []int{5}, Years: []int{2030}},
	}
	if !slices.Equal(event.GetChainIDs(), []string{"downstream"}) || !slices.Equal(event.GetChainErrorIDs(), []string{"notify", "retry"}) {
		t.Fatalf("unexpected chain encoding: %+v", event)
	}
	copy := CloneEvent(event)
	copy.Chain[1], copy.ChainError[2] = 'x', 'x'
	*copy.LogExpireDays = 1
	copy.Timing.Minutes[0], copy.Timing.Hours[0], copy.Timing.Weekdays[0], copy.Timing.Days[0], copy.Timing.Months[0], copy.Timing.Years[0] = 6, 3, 7, 8, 9, 2031
	if !slices.Equal(event.GetChainIDs(), []string{"downstream"}) || !slices.Equal(event.GetChainErrorIDs(), []string{"notify", "retry"}) ||
		*event.LogExpireDays != 4 || event.Timing.Minutes[0] != 5 || event.Timing.Hours[0] != 1 || event.Timing.Weekdays[0] != 2 ||
		event.Timing.Days[0] != 4 || event.Timing.Months[0] != 5 || event.Timing.Years[0] != 2030 {
		t.Fatalf("editing event snapshot changed source: %+v", event.Timing)
	}
	if got := (&Event{ChainError: json.RawMessage("17")}).GetChainErrorIDs(); got != nil {
		t.Fatalf("invalid chain decoded as %v", got)
	}
}

func TestEventTimingCompatibility(t *testing.T) {
	for _, raw := range []string{`{"timing":false}`, `{"timing":null}`} {
		event := Event{Timing: &Timing{Hours: []int{12}}}
		if err := json.Unmarshal([]byte(raw), &event); err != nil || event.Timing != nil {
			t.Fatalf("%s did not clear timing: %+v, %v", raw, event.Timing, err)
		}
	}
	var event Event
	if err := json.Unmarshal([]byte(`{"id":"event","enabled":"true","timing":{"hours":[7]}}`), &event); err != nil ||
		!event.Enabled.Bool() || event.Timing == nil || !slices.Equal(event.Timing.Hours, []int{7}) {
		t.Fatalf("valid schedule did not decode: %+v, %v", event, err)
	}
	for _, raw := range []string{`{"timing":true}`, `{"timing":{"hours":["bad"]}}`, `{"enabled":[]}`} {
		if err := json.Unmarshal([]byte(raw), &event); err == nil {
			t.Fatalf("invalid schedule accepted: %s", raw)
		}
	}
	if err := json.Unmarshal([]byte(`{"id":"updated"}`), &event); err != nil || event.ID != "updated" || event.Timing == nil {
		t.Fatalf("partial update replaced timing: %+v, %v", event, err)
	}
}

func TestServerRecordsAcceptLegacyBooleanFields(t *testing.T) {
	var server Server
	if err := json.Unmarshal([]byte(`{"master":1,"disabled":"false"}`), &server); err != nil || !server.Master || server.Disabled {
		t.Fatalf("unexpected server flags %+v, %v", server, err)
	}
	if err := json.Unmarshal([]byte(`{"master":false,"disabled":true}`), &server); err != nil || server.Master || !server.Disabled {
		t.Fatalf("boolean server flags %+v, %v", server, err)
	}
	if err := json.Unmarshal([]byte(`{"master":[]}`), &server); err == nil {
		t.Fatal("accepted invalid server flag")
	}
	var group ServerGroup
	if err := json.Unmarshal([]byte(`{"id":"worker","master":1}`), &group); err != nil || group.ID != "worker" || !group.Master {
		t.Fatalf("legacy group fields %+v, %v", group, err)
	}
	if err := json.Unmarshal([]byte(`{"id":"renamed"}`), &group); err != nil || group.ID != "renamed" || !group.Master {
		t.Fatalf("partial group fields %+v, %v", group, err)
	}
	if err := json.Unmarshal([]byte(`{"master":[]}`), &group); err == nil {
		t.Fatal("accepted invalid group flag")
	}
}
