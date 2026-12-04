package api

import (
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestEventValidationRejectsInvalidSettingsAndAcceptsBounds(t *testing.T) {
	expireDays := 36500
	valid := types.Event{ID: "Example-1", Title: "An event", Plugin: "runner", Timezone: "UTC", LogExpireDays: &expireDays, Timing: &types.Timing{Hours: []int{0, 23}}}
	if err := ValidateEvent(&valid); err != nil {
		t.Fatalf("valid event = %v", err)
	}
	tooLong := expireDays + 1
	for _, tc := range []struct {
		field string
		edit  func(*types.Event)
		want  string
	}{
		{"retention", func(e *types.Event) { e.LogExpireDays = &tooLong }, "log_expire_days"},
		{"title", func(e *types.Event) { e.Title = "" }, "title is required"},
		{"markup", func(e *types.Event) { e.Title = "<test>" }, "title must not contain HTML"},
		{"id", func(e *types.Event) { e.ID = "" }, "id is required"},
		{"id format", func(e *types.Event) { e.ID = "two words" }, "invalid event id"},
		{"plugin", func(e *types.Event) { e.Plugin = "" }, "plugin is required"},
		{"detached", func(e *types.Event) { e.Detached = true }, "detached execution"},
		{"timezone", func(e *types.Event) { e.Timezone = "Invalid/Timezone" }, "invalid timezone"},
		{"memory", func(e *types.Event) { e.MemoryLimit = -1 }, "resource limits"},
		{"CPU", func(e *types.Event) { e.CPULimit = -1 }, "resource limits"},
		{"retry delay", func(e *types.Event) { e.RetryDelay = -1 }, "resource limits"},
		{"timeout", func(e *types.Event) { e.Timeout = -1 }, "timeout"},
		{"retry count", func(e *types.Event) { e.Retries = -1 }, "retries"},
		{"concurrency", func(e *types.Event) { e.MaxChildren = -1 }, "max_children"},
		{"queue size", func(e *types.Event) { e.QueueMax = -1 }, "queue_max"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			event := valid
			tc.edit(&event)
			requireValidationError(t, ValidateEvent(&event), tc.want)
		})
	}
}

func TestScheduleValidationIncludesBothEndsOfEachRange(t *testing.T) {
	valid := types.Timing{
		Minutes: []int{0, 59}, Hours: []int{0, 23}, Weekdays: []int{0, 6},
		Days: []int{1, 31}, Months: []int{1, 12},
	}
	if err := ValidateTiming(&valid); err != nil {
		t.Fatalf("valid schedule bounds = %v", err)
	}
	for _, tc := range []struct {
		unit     string
		set      func(*types.Timing, int)
		min, max int
	}{
		{"minute", func(s *types.Timing, v int) { s.Minutes = []int{v} }, 0, 59},
		{"hour", func(s *types.Timing, v int) { s.Hours = []int{v} }, 0, 23},
		{"weekday", func(s *types.Timing, v int) { s.Weekdays = []int{v} }, 0, 6},
		{"day", func(s *types.Timing, v int) { s.Days = []int{v} }, 1, 31},
		{"month", func(s *types.Timing, v int) { s.Months = []int{v} }, 1, 12},
	} {
		t.Run(tc.unit, func(t *testing.T) {
			for _, outside := range []int{tc.min - 1, tc.max + 1} {
				schedule := valid
				tc.set(&schedule, outside)
				requireValidationError(t, ValidateTiming(&schedule), "invalid "+tc.unit)
			}
		})
	}
}

func TestPluginValidationRequiresUniqueNamedParameters(t *testing.T) {
	valid := types.Plugin{ID: "fixture", Title: "Fixture", Command: "/bin/true", Params: []*types.PluginParam{{ID: "env"}, {ID: "argument_name"}}}
	if err := ValidatePlugin(&valid); err != nil {
		t.Fatalf("valid plugin = %v", err)
	}
	for _, tc := range []struct {
		name string
		edit func(*types.Plugin)
		want string
	}{
		{"missing id", func(p *types.Plugin) { p.ID = "" }, "id is required"},
		{"invalid id", func(p *types.Plugin) { p.ID = "space here" }, "invalid plugin id"},
		{"missing command", func(p *types.Plugin) { p.Command = "" }, "command is required"},
		{"missing title", func(p *types.Plugin) { p.Title = "" }, "title is required"},
		{"markup", func(p *types.Plugin) { p.Title = "<test>" }, "title must not contain HTML"},
		{"nil parameter", func(p *types.Plugin) { p.Params = []*types.PluginParam{nil} }, "valid and unique"},
		{"duplicate parameter", func(p *types.Plugin) { p.Params = []*types.PluginParam{{ID: "a"}, {ID: "a"}} }, "valid and unique"},
		{"malformed parameter", func(p *types.Plugin) { p.Params = []*types.PluginParam{{ID: "two words"}} }, "valid and unique"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plugin := valid
			tc.edit(&plugin)
			requireValidationError(t, ValidatePlugin(&plugin), tc.want)
		})
	}
}

func TestServerGroupValidationChecksMatcherAndCapacity(t *testing.T) {
	valid := types.ServerGroup{ID: "workers", Title: "Workers", Regexp: "^worker-[0-9]+$", MaxJobs: 1}
	if err := ValidateServerGroup(&valid); err != nil {
		t.Fatalf("valid group = %v", err)
	}
	for _, tc := range []struct {
		name string
		edit func(*types.ServerGroup)
		want string
	}{
		{"bad matcher", func(g *types.ServerGroup) { g.Regexp = "[" }, "invalid regexp"},
		{"negative capacity", func(g *types.ServerGroup) { g.MaxJobs = -1 }, "max_jobs"},
		{"missing id", func(g *types.ServerGroup) { g.ID = "" }, "id is required"},
		{"malformed id", func(g *types.ServerGroup) { g.ID = "bad id" }, "invalid server group id"},
		{"missing title", func(g *types.ServerGroup) { g.Title = "" }, "title is required"},
		{"markup", func(g *types.ServerGroup) { g.Title = "<test>" }, "title must not contain HTML"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := valid
			tc.edit(&group)
			requireValidationError(t, ValidateServerGroup(&group), tc.want)
		})
	}
}

func requireValidationError(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("validation = %v, want %q", err, want)
	}
}
