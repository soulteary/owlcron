package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

var errLeadershipFixture = errors.New("fixture metadata unavailable")

type leadershipRecoveryStore struct {
	storage.Storage
	updateKey, getKey, listKey string
}

func (s leadershipRecoveryStore) Update(ctx context.Context, key string, update func([]byte) ([]byte, error)) error {
	if key == s.updateKey {
		return errLeadershipFixture
	}
	return s.Storage.(storage.AtomicStorage).Update(ctx, key, update)
}

func (s leadershipRecoveryStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key == s.getKey {
		return nil, errLeadershipFixture
	}
	return s.Storage.Get(ctx, key)
}

func (s leadershipRecoveryStore) ListGet(ctx context.Context, key string, offset, limit int) ([]any, error) {
	if key == s.listKey {
		return nil, errLeadershipFixture
	}
	return s.Storage.ListGet(ctx, key, offset, limit)
}

func TestLeaderPromotionReleasesLeaseWhenRecoveryFails(t *testing.T) {
	for _, tt := range []struct{ name, updateKey, getKey, listKey string }{
		{"state ownership", "global/state", "", ""},
		{"load fenced state", "", "global/state", ""},
		{"recover worker reservations", "", "", "active_jobs"},
		{"initialize scheduler", "", "", "events"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := jobTestEngine(t)
			e.multi.Master = false
			e.config.SchedulerStartupGrace = 3600
			base := e.storage
			t.Cleanup(func() { e.cancel(); e.scheduler.Shutdown() })
			e.storage = leadershipRecoveryStore{base, tt.updateKey, tt.getKey, tt.listKey}
			e.goMaster()
			assertUnownedLeadership(t, e, base)

			e.storage = base
			e.goMaster()
			if !e.IsMaster() || !e.stateOwner || e.scheduler.cancel == nil {
				t.Fatal("promotion did not resume after the metadata backend recovered")
			}
		})
	}
}

func assertUnownedLeadership(t *testing.T, e *Engine, base storage.Storage) {
	t.Helper()
	if e.IsMaster() || e.stateOwner || e.scheduler.cancel != nil {
		t.Fatal("failed recovery advertised leadership or started the scheduler")
	}
	raw, err := base.Get(t.Context(), "global/master_lease")
	if errors.Is(err, storage.ErrNotFound) {
		return
	}
	var lease leadershipLease
	if err != nil || json.Unmarshal(raw, &lease) != nil || lease.Expires > time.Now().UnixNano() {
		t.Fatalf("failed promotion retained an active leadership lease: %+v, %v", lease, err)
	}
}

func TestFailoverClearsWorkerRoleWhenMembershipCannotBeRestored(t *testing.T) {
	tests := []struct {
		name    string
		seed    bool
		listKey string
		GroupID string
		Regexp  string
	}{
		{name: "missing membership"},
		{name: "damaged group index", seed: true, listKey: "server_groups"},
		{name: "unlisted candidate", seed: true, GroupID: "other", Regexp: "^different-host$"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := jobTestEngine(t)
			e.multi.Master = false
			e.multi.Slave = true
			e.multi.MasterHostname = "prior-leader"
			if tt.seed {
				if err := e.storage.ListPush(t.Context(), "servers", &types.Server{Hostname: e.Hostname(), IP: "127.0.0.1"}); err != nil {
					t.Fatal(err)
				}
			}
			if tt.GroupID != "" {
				if err := e.SaveServerGroupToStorage(&types.ServerGroup{ID: tt.GroupID, Title: tt.GroupID, Regexp: tt.Regexp, Master: true}); err != nil {
					t.Fatal(err)
				}
			}
			if tt.listKey != "" {
				e.storage = leadershipRecoveryStore{Storage: e.storage, listKey: tt.listKey}
			}
			e.masterFailover()
			multi := e.GetMulti()
			if multi.Master || multi.Slave || multi.MasterHostname != "" || e.scheduler.cancel != nil {
				t.Fatalf("failed failover still advertised a cluster role: %+v", multi)
			}
		})
	}
}
