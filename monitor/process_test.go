package monitor

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func useProcessTable(t *testing.T, body string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "ps"), []byte("#!/bin/sh\n"+body), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestJobResourcesCombineDescendantsAndKeepExtrema(t *testing.T) {
	useProcessTable(t, `
case "$1 $2 $3" in
  '-o pid,ppid,%cpu,rss -p')
     printf '%s\n' 'PID PPID %CPU RSS' '' 'short' '7 1 99 999'
     if [ "$OWLCRON_TEST_SECOND_SAMPLE" = yes ]; then
        printf '%s\n' '45 1 19.0 180'
     else
        printf '%s\n' '45 1 1.5 100'
     fi ;;
  '-eo pid,ppid,%cpu,rss ')
     printf '%s\n' 'PID PPID %CPU RSS' '' 'invalid short entry' '46 45 2.0 20' '47 46 0.5 30' '99 1 99.0 999' ;;
  *) exit 7 ;;
esac
`)
	t.Setenv("OWLCRON_TEST_SECOND_SAMPLE", "no")
	monitor := NewResourceMonitor(zap.NewNop())
	job := &types.Job{PID: 45}
	if err := monitor.MonitorJobResources(job); err != nil {
		t.Fatal(err)
	}
	if got := job.CPU; got == nil || got.Current != 4.0 || got.Count != 1 {
		t.Fatalf("first CPU sample: %+v", got)
	}
	if got := job.Mem; got == nil || got.Current != 150*1024 || got.Count != 1 {
		t.Fatalf("first RSS sample: %+v", got)
	}
	t.Setenv("OWLCRON_TEST_SECOND_SAMPLE", "yes")
	if err := monitor.MonitorJobResources(job); err != nil {
		t.Fatal(err)
	}
	if got := job.CPU; got.Min != 4.0 || got.Max != 21.5 || got.Total != 25.5 || got.Current != 21.5 || got.Count != 2 {
		t.Fatalf("second CPU sample: %+v", got)
	}
	if got := job.Mem; got.Min != 150*1024 || got.Max != 230*1024 || got.Total != 380*1024 || got.Current != 230*1024 || got.Count != 2 {
		t.Fatalf("second RSS sample: %+v", got)
	}
	t.Setenv("OWLCRON_TEST_SECOND_SAMPLE", "no")
	job.CPU.Min, job.Mem.Min = 21.5, 230*1024
	if err := monitor.MonitorJobResources(job); err != nil {
		t.Fatal(err)
	}
	if job.CPU.Min != 4 || job.Mem.Min != 150*1024 || job.CPU.Count != 3 || job.Mem.Count != 3 {
		t.Fatalf("lower sample not recorded: CPU=%+v RAM=%+v", job.CPU, job.Mem)
	}
}

func TestNoResourceSampleDoesNotUpdateJob(t *testing.T) {
	monitor := NewResourceMonitor(zap.NewNop())
	for _, output := range []string{"PID", "PID\n9999 1 80.0 150\n"} {
		t.Run(strings.TrimSpace(output), func(t *testing.T) {
			useProcessTable(t, "printf '%s' '"+output+"'\n")
			job := &types.Job{PID: 45}
			if err := monitor.MonitorJobResources(job); err != nil || job.CPU != nil || job.Mem != nil {
				t.Fatalf("no sample updated job resource state or failed: %v, CPU=%+v RAM=%+v", err, job.CPU, job.Mem)
			}
		})
	}
	useProcessTable(t, "exit 7\n")
	if err := monitor.MonitorJobResources(&types.Job{}); err != nil {
		t.Fatalf("unstarted job should not read ps: %v", err)
	}
	if err := monitor.MonitorJobResources(&types.Job{PID: 45}); err == nil {
		t.Fatal("process lookup failure was not returned")
	}
	if cpu, rss := monitor.checkChildProcesses(45); cpu != 0 || rss != 0 {
		t.Fatalf("process table failure returned usage %v %v", cpu, rss)
	}
}

func TestServerResourcesParseAndConvertProcessSample(t *testing.T) {
	for _, tc := range []struct {
		name, fixture string
		cpu           float64
		rss           int64
		fails         bool
	}{
		{"sample", "printf '%s\\n' '%CPU RSS' '12.5 320' ", 12.5, 320 * 1024, false},
		{"missing row", "printf '%s' '%CPU RSS'", 0, 0, false},
		{"short row", "printf '%s\\n' '%CPU RSS' '320'", 0, 0, false},
		{"lookup failure", "exit 7", 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useProcessTable(t, tc.fixture+"\n")
			cpu, rss, err := NewResourceMonitor(zap.NewNop()).MonitorServerResources()
			if cpu != tc.cpu || rss != tc.rss || (err != nil) != tc.fails {
				t.Fatalf("server resources = %v %v %v", cpu, rss, err)
			}
		})
	}
}
