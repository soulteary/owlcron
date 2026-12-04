package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

type remoteAdmissionFailureStore struct {
	storage.Storage
	getKey, existsKey string
	err               error
}

func (s remoteAdmissionFailureStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key == s.getKey {
		return nil, s.err
	}
	return s.Storage.Get(ctx, key)
}

func (s remoteAdmissionFailureStore) Exists(ctx context.Context, key string) (bool, error) {
	if key == s.existsKey {
		return false, s.err
	}
	return s.Storage.Exists(ctx, key)
}

func TestRemoteAdmissionRequiresReadableHistoryAndRetentionMarker(t *testing.T) {
	const id = "fixture-job"
	offline := errors.New("metadata unavailable")
	for _, tt := range []struct {
		name, getKey, existsKey, want string
	}{
		{"history", "jobs:" + id, "", "check remote job history"},
		{"deletion marker", "", "deleted_jobs:" + id, "check remote job deletion marker"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := jobTestEngine(t)
			e.storage = remoteAdmissionFailureStore{e.storage, tt.getKey, tt.existsKey, offline}
			job := &types.Job{ID: id, Event: "scheduled", Command: "/bin/true"}
			err := e.jobManager.LaunchRemoteJob(job)
			if !errors.Is(err, offline) || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("remote launch returned %v, want %q", err, tt.want)
			}
			if len(e.GetActiveJobs()) != 0 || len(e.GetDeadJobs()) != 0 {
				t.Fatalf("unavailable %s produced a job", tt.name)
			}
		})
	}
}

func TestRemoteAdmissionHonorsHistoryAndRetainedDeletionAcrossWorkerRestart(t *testing.T) {
	first := jobTestEngine(t)
	existing := cleanupJob(t, first, "fixture-complete")
	removed := cleanupJob(t, first, "fixture-retired")
	if err := first.DeleteJobHistory(removed.ID); err != nil {
		t.Fatal(err)
	}
	// Keep only the retention marker, as happens after archived job details
	// are compacted and a worker starts with no in-memory job history.
	if err := first.storage.Delete(t.Context(), "jobs:"+removed.ID); err != nil {
		t.Fatal(err)
	}
	restarted := jobTestEngine(t)
	restarted.storage = first.storage
	for _, id := range []string{existing.ID, removed.ID} {
		job := &types.Job{ID: id, Event: existing.Event, Command: "/bin/true"}
		if err := restarted.jobManager.LaunchRemoteJob(job); err != nil {
			t.Fatal(err)
		}
	}
	if len(restarted.GetActiveJobs()) != 0 || len(restarted.GetDeadJobs()) != 0 {
		t.Fatal("a repeated remote snapshot restarted completed work")
	}
	if deleted, err := restarted.IsJobHistoryDeleted(removed.ID); err != nil || !deleted {
		t.Fatalf("retention marker was modified during duplicate admission: %t, %v", deleted, err)
	}
}
