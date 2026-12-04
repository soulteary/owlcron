package engine

import (
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
)

func TestSchedulerRequiresEverySpecifiedCalendarFieldToMatch(t *testing.T) {
	e := jobTestEngine(t)
	at := time.Date(2026, time.February, 2, 14, 12, 0, 0, time.UTC)
	tests := []struct {
		name string
		edit func(*types.Timing)
	}{
		{"minute", func(t *types.Timing) { t.Minutes = []int{11} }},
		{"weekday", func(t *types.Timing) { t.Weekdays = []int{int(time.Sunday)} }},
		{"day of month", func(t *types.Timing) { t.Days = []int{1} }},
		{"month", func(t *types.Timing) { t.Months = []int{int(time.January)} }},
		{"year", func(t *types.Timing) { t.Years = []int{2025} }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := &types.Event{Timezone: "UTC", Timing: &types.Timing{
				Minutes: []int{12}, Hours: []int{14}, Weekdays: []int{int(time.Monday)},
				Days: []int{2}, Months: []int{int(time.February)}, Years: []int{2026},
			}}
			if !e.scheduler.checkEventTiming(event, at.Unix()) {
				t.Fatal("matching calendar restriction rejected")
			}
			tt.edit(event.Timing)
			if e.scheduler.checkEventTiming(event, at.Unix()) {
				t.Fatalf("calendar accepted mismatched %s", tt.name)
			}
		})
	}
	event := &types.Event{Timezone: "Invalid/Fixture", Timing: &types.Timing{Hours: []int{at.In(time.Local).Hour()}}}
	if !e.scheduler.checkEventTiming(event, at.Unix()) {
		t.Fatal("legacy invalid timezone did not fall back to local time")
	}
}

func TestSchedulerCollapsesOldCursorWithoutCatchupAndRetriesFailedCurrentMinute(t *testing.T) {
	e := jobTestEngine(t)
	e.config.SchedulerStartupGrace = 3600
	event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":true}'\n")
	event.CatchUp = false
	event.Timing = &types.Timing{}
	if err := e.scheduler.AddEvent(event); err != nil {
		t.Fatal(err)
	}
	plugin, err := e.jobManager.GetPluginFromStorage(event.Plugin)
	if err != nil {
		t.Fatal(err)
	}
	plugin.Enabled = false
	if err := e.jobManager.SavePluginToStorage(plugin); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, time.February, 2, 14, 12, 0, 0, time.UTC)
	e.state.Cursors[event.ID] = at.Add(-time.Hour).Unix()
	e.scheduler.MinuteTickAt(at)
	state := e.GetState()
	if state.Cursors[event.ID] != at.Add(-time.Minute).Unix() || state.Stats["jobs_failed"] != 1 {
		t.Fatalf("failed launch did not retain the current minute for retry: %+v", state)
	}
	activity, err := e.GetActivity(0, 10)
	if err != nil || !containsScheduleFailure(activity, event.ID) {
		t.Fatalf("missing failed-launch diagnostics: %+v, %v", activity, err)
	}
	plugin.Enabled = true
	if err := e.jobManager.SavePluginToStorage(plugin); err != nil {
		t.Fatal(err)
	}
	e.scheduler.MinuteTickAt(at)
	e.jobManager.Wait()
	done := e.GetDeadJobs()
	if len(done) != 1 || e.GetState().Cursors[event.ID] != at.Unix() {
		t.Fatalf("scheduler backfilled missed windows or did not save the cursor: %+v", done)
	}
	for _, job := range done {
		if job.Now != at.Unix() || job.Code != 0 {
			t.Fatalf("unexpected recovered scheduled job: %+v", job)
		}
	}
}

func containsScheduleFailure(activity []map[string]any, event string) bool {
	for _, item := range activity {
		data, _ := item["data"].(map[string]any)
		description, _ := data["description"].(string)
		if item["action"] == "warning" && data["event_id"] == event && strings.Contains(description, "plugin is disabled or has no command") {
			return true
		}
	}
	return false
}
