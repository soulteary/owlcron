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
     case "$OWLCRON_TEST_RESOURCE_SAMPLE" in
       high) printf '%s\n' '45 1 19.0 180';;
       low)  printf '%s\n' '45 1 0.5 90';;
       *)    printf '%s\n' '45 1 1.5 100';;
     esac ;;
  '-eo pid,ppid,%cpu,rss ')
     printf '%s\n' 'PID PPID %CPU RSS' '' 'invalid short entry' '46 45 2.0 20' '47 46 0.5 30' '99 1 99.0 999' ;;
  *) exit 7 ;;
esac
`)
	monitor := NewResourceMonitor(zap.NewNop())
	job := &types.Job{PID: 45}
	for _, sample := range []struct {
		name                string
		cpu, minCPU, maxCPU float64
		rss, minRSS, maxRSS float64
	}{
		{"mid", 4, 4, 4, 150, 150, 150},
		{"high", 21.5, 4, 21.5, 230, 150, 230},
		{"low", 3, 3, 21.5, 140, 140, 230},
	} {
		t.Setenv("OWLCRON_TEST_RESOURCE_SAMPLE", sample.name)
		if err := monitor.MonitorJobResources(job); err != nil {
			t.Fatal(err)
		}
		if got := job.CPU; got == nil || got.Current != sample.cpu || got.Min != sample.minCPU || got.Max != sample.maxCPU {
			t.Errorf("%s CPU sample: %+v", sample.name, got)
		}
		if got := job.Mem; got == nil || got.Current != sample.rss*1024 || got.Min != sample.minRSS*1024 || got.Max != sample.maxRSS*1024 {
			t.Errorf("%s RSS sample: %+v", sample.name, got)
		}
	}
	if job.CPU.Count != 3 || job.CPU.Total != 28.5 || job.Mem.Count != 3 || job.Mem.Total != 520*1024 {
		t.Fatalf("unexpected accumulated samples: CPU=%+v RAM=%+v", job.CPU, job.Mem)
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
