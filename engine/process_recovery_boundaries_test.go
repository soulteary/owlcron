package engine

import (
	"errors"
	"os"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
)

func recoveryOperationsFixture(t *testing.T) recoveryProcessOperations {
	t.Helper()
	return recoveryProcessOperations{
		identity: func(int) (string, error) { return "original-start", nil },
		members:  func(int) ([]int, error) { return nil, nil },
		hasToken: func(int, string) (bool, error) { return false, nil },
		group:    func(pid int) (int, error) { return pid, nil },
		ownGroup: func() int { return 90 },
		stop: func(group int) error {
			t.Errorf("recovery attempted to stop unverified group %d", group)
			return errors.New("unexpected stop")
		},
		now:  func() time.Time { return time.Unix(1, 0) },
		wait: func(d time.Duration) { t.Errorf("unexpected recovery wait: %s", d) },
	}
}

func TestRecoveryDoesNotStopGroupsWhenTheRecordedIdentityCannotBeVerified(t *testing.T) {
	const pid = 42
	for _, tc := range []struct {
		name, want string
		configure  func(*recoveryProcessOperations)
	}{
		{"inspection unavailable", "cannot inspect interrupted process identity", func(p *recoveryProcessOperations) {
			p.identity = func(int) (string, error) { return "", syscall.EPERM }
		}},
		{"group inspection unavailable", "cannot inspect interrupted process group", func(p *recoveryProcessOperations) {
			p.group = func(int) (int, error) { return 0, syscall.EPERM }
		}},
		{"group changed", "interrupted process group ownership changed", func(p *recoveryProcessOperations) {
			p.group = func(int) (int, error) { return 89, nil }
		}},
		{"daemon group", "refusing to signal daemon process group", func(p *recoveryProcessOperations) {
			p.ownGroup = func() int { return pid }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			process := recoveryOperationsFixture(t)
			tc.configure(&process)
			job := &types.Job{PID: pid, ProcessIdentity: "original-start"}
			err := stopRecoveredProcess(job, process)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("process ownership failure returned %v, want %q", err, tc.want)
			}
		})
	}
}

func TestRecoveryIgnoresUnavailableIdentitiesOnlyDuringUnscopedDiscovery(t *testing.T) {
	const member = 43
	for _, tc := range []struct {
		name, want string
		group      int
		tokenError bool
	}{
		{"unscoped identity", "", 0, false},
		{"unscoped token", "", 0, true},
		{"group identity", "cannot inspect interrupted process identity", 42, false},
		{"group token", "cannot verify interrupted process ownership", 42, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			process := recoveryOperationsFixture(t)
			process.identity = func(pid int) (string, error) {
				if pid == tc.group {
					return "", os.ErrNotExist
				}
				if tc.tokenError {
					return "worker-start", nil
				}
				return "", syscall.EPERM
			}
			process.members = func(group int) ([]int, error) {
				if group != tc.group {
					t.Errorf("enumerated group %d, want %d", group, tc.group)
				}
				return []int{member}, nil
			}
			process.hasToken = func(int, string) (bool, error) { return false, syscall.EPERM }
			err := stopRecoveredProcess(&types.Job{PID: tc.group, ProcessToken: "test-token"}, process)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("unrelated process prevented discovery: %v", err)
				}
				return
			}
			if err == nil || err.Error() != tc.want {
				t.Fatalf("group membership failure returned %v, want %q", err, tc.want)
			}
		})
	}
}

func TestRecoveryDoesNotSignalReusedGroupWithoutAStableOwner(t *testing.T) {
	const pid = 42
	for _, tc := range []struct {
		name, want string
		members    []int
		err        error
	}{
		{"empty group", "", nil, nil},
		{"unavailable inventory", "cannot recheck interrupted process group", nil, syscall.EIO},
		{"unrelated members", "interrupted process ownership changed before cleanup", []int{43}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			process := recoveryOperationsFixture(t)
			reads := 0
			process.identity = func(member int) (string, error) {
				reads++
				if member == pid && reads == 1 {
					return "original-start", nil
				}
				return "different-start", nil
			}
			process.members = func(group int) ([]int, error) {
				if group != pid {
					t.Errorf("unexpected group checked: %d", group)
				}
				return tc.members, tc.err
			}
			job := &types.Job{PID: pid, ProcessIdentity: "original-start", ProcessToken: "test-token"}
			err := stopRecoveredProcess(job, process)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("exited group kept recovery blocked: %v", err)
				}
				return
			}
			if err == nil || err.Error() != tc.want {
				t.Fatalf("recovered ownership result %v, want %q", err, tc.want)
			}
		})
	}
}

func TestRecoveryRechecksDescendantTokenAfterTheVerifiedLeaderExits(t *testing.T) {
	const leader, descendant = 42, 43
	process := recoveryOperationsFixture(t)
	leaderReads := 0
	process.identity = func(pid int) (string, error) {
		if pid == leader {
			leaderReads++
			if leaderReads == 1 {
				return "original-start", nil
			}
			return "", os.ErrNotExist
		}
		return "descendant-start", nil
	}
	process.hasToken = func(pid int, token string) (bool, error) {
		return pid == descendant && token == "test-token", nil
	}
	process.group = func(int) (int, error) { return leader, nil }
	var stopped []int
	process.stop = func(group int) error {
		stopped = append(stopped, group)
		return nil
	}
	// Membership must report the descendant until a stop has succeeded.
	process.members = func(group int) ([]int, error) {
		if group != leader {
			t.Errorf("queried unexpected group %d", group)
		}
		if len(stopped) == 0 {
			return []int{descendant}, nil
		}
		return nil, nil
	}
	job := &types.Job{PID: leader, ProcessIdentity: "original-start", ProcessToken: "test-token"}
	if err := stopRecoveredProcess(job, process); err != nil || !reflect.DeepEqual(stopped, []int{leader}) {
		t.Fatalf("verified descendant recovery returned %v and signaled groups %v", err, stopped)
	}
}

func TestRecoveryReportsKillFailureAndBoundsCleanupConfirmation(t *testing.T) {
	const leader = 42
	for _, tc := range []struct {
		name, want          string
		stopErr, membersErr error
		wait                bool
	}{
		{"cannot signal", "cannot stop interrupted process group", syscall.EPERM, nil, false},
		{"cannot confirm", "cannot confirm interrupted process cleanup", syscall.ESRCH, syscall.EIO, false},
		{"still alive", "interrupted process cleanup did not finish", nil, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			process := recoveryOperationsFixture(t)
			stopCalls := 0
			process.stop = func(group int) error {
				if group != leader {
					t.Errorf("signaled unexpected group %d", group)
				}
				stopCalls++
				return tc.stopErr
			}
			process.members = func(int) ([]int, error) { return []int{leader}, tc.membersErr }
			start := time.Unix(10, 0)
			now := start
			process.now = func() time.Time { return now }
			process.wait = func(d time.Duration) { now = now.Add(d) }
			job := &types.Job{PID: leader, ProcessIdentity: "original-start", ProcessToken: "test-token"}
			if err := stopRecoveredProcess(job, process); err == nil || err.Error() != tc.want || stopCalls != 1 {
				t.Fatalf("failed cleanup returned %v after %d stops, want %q", err, stopCalls, tc.want)
			}
			elapsed := now.Sub(start)
			if tc.wait && (elapsed <= 3*time.Second || elapsed > 3*time.Second+20*time.Millisecond) || !tc.wait && elapsed != 0 {
				t.Fatalf("unexpected cleanup wait duration %s", elapsed)
			}
		})
	}
}

func TestRecoveryDiscardsOwnershipProofsInterruptedDuringDiscovery(t *testing.T) {
	const member = 43
	for _, tt := range []struct {
		name, want string
		configure  func(*recoveryProcessOperations)
	}{
		{"enumeration fails", "cannot enumerate interrupted process group", func(p *recoveryProcessOperations) {
			p.members = func(int) ([]int, error) { return nil, syscall.EIO }
		}},
		{"member exits before token", "", func(p *recoveryProcessOperations) {
			p.hasToken = func(int, string) (bool, error) { return false, os.ErrNotExist }
		}},
		{"member exits before group lookup", "", func(p *recoveryProcessOperations) {
			p.group = func(int) (int, error) { return 0, syscall.ESRCH }
		}},
		{"member belongs to daemon group", "unsafe interrupted process group", func(p *recoveryProcessOperations) {
			p.group = func(int) (int, error) { return p.ownGroup(), nil }
		}},
		{"member exits after group lookup", "", func(p *recoveryProcessOperations) {
			p.identity = changingRecoveryIdentity("", os.ErrNotExist)
		}},
		{"member identity cannot be rechecked", "cannot recheck interrupted process identity", func(p *recoveryProcessOperations) {
			p.identity = changingRecoveryIdentity("", syscall.EIO)
		}},
		{"member PID reused during discovery", "", func(p *recoveryProcessOperations) {
			p.identity = changingRecoveryIdentity("replacement-start", nil)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			process := recoveryOperationsFixture(t)
			process.members = func(int) ([]int, error) { return []int{member}, nil }
			process.hasToken = func(pid int, token string) (bool, error) { return pid == member && token == "test-token", nil }
			tt.configure(&process)
			err := stopRecoveredProcess(&types.Job{ProcessToken: "test-token"}, process)
			if tt.want == "" {
				if err != nil {
					t.Fatalf("exited or reused member blocked discovery: %v", err)
				}
			} else if err == nil || err.Error() != tt.want {
				t.Fatalf("interrupted discovery returned %v, want %q", err, tt.want)
			}
		})
	}
}

func changingRecoveryIdentity(after string, err error) func(int) (string, error) {
	read := false
	return func(int) (string, error) {
		if !read {
			read = true
			return "original-start", nil
		}
		return after, err
	}
}
