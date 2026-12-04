package storage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
)

type redisProbeStep struct {
	args []interface{}
	val  string
	err  error
}

func redisProbeSequence() []redisProbeStep {
	return []redisProbeStep{
		{args: []interface{}{"info", "server"}, val: "redis_version:8.4.7\r\nredis_mode:standalone\r\n"},
		{args: []interface{}{"SET", "probe", "first", "NX", "PX", 30000}, val: "OK"},
		{args: []interface{}{"SET", "probe", "must-not-write", "NX", "PX", 30000}, err: redis.Nil},
		{args: []interface{}{"SET", "probe", "second", "IFEQ", "first", "PX", 30000}, val: "OK"},
		{args: []interface{}{"SET", "probe", "must-not-write", "IFEQ", "first", "PX", 30000}, err: redis.Nil},
		{args: []interface{}{"get", "probe"}, val: "second"},
		{args: []interface{}{"scan", uint64(0), "match", "probe", "count", int64(128)}},
		{args: []interface{}{"scan", uint64(12), "match", "probe", "count", int64(128)}, val: "found"},
		{args: []interface{}{"unlink", "probe"}},
	}
}

func runRedisProbeSequence(t *testing.T, steps []redisProbeStep) error {
	t.Helper()
	const prefix = "probe-namespace:"
	var key string
	next := 0
	store := hookedRedisStorage(t, prefix, func(cmd redis.Cmder) error {
		if next >= len(steps) {
			t.Fatalf("unexpected command after probe completion: %v", cmd.Args())
		}
		step := steps[next]
		next++
		if next == 2 {
			key, _ = cmd.Args()[1].(string)
			if !strings.HasPrefix(key, prefix+redisCapabilityPrefix+"redis-") {
				t.Fatalf("probe used an application key: %q", key)
			}
		}
		args := append([]interface{}(nil), step.args...)
		for i, arg := range args {
			if arg == "probe" {
				args[i] = key
			}
		}
		if !reflect.DeepEqual(cmd.Args(), args) {
			t.Fatalf("step %d: got %v (%#v), want %v (%#v)", next, cmd.Args(), cmd.Args(), args, args)
		}
		return completeRedisProbeCommand(cmd, step, key)
	})
	err := store.checkCapabilities(context.Background())
	if next != len(steps) {
		t.Fatalf("ran %d of %d expected commands: %v", next, len(steps), err)
	}
	return err
}

func completeRedisProbeCommand(cmd redis.Cmder, step redisProbeStep, key string) error {
	if step.err != nil {
		cmd.SetErr(step.err)
		return step.err
	}
	switch cmd := cmd.(type) {
	case *redis.StringCmd:
		cmd.SetVal(step.val)
	case *redis.Cmd:
		cmd.SetVal(step.val)
	case *redis.ScanCmd:
		if step.args[1] == uint64(0) {
			cmd.SetVal(nil, 12)
		} else if step.val == "found" {
			cmd.SetVal([]string{key}, 0)
		} else {
			cmd.SetVal(nil, 0)
		}
	case *redis.IntCmd:
		cmd.SetVal(1)
	}
	return nil
}

func TestRedisCapabilityProbeSuccessAndCleanup(t *testing.T) {
	if err := runRedisProbeSequence(t, redisProbeSequence()); err != nil {
		t.Fatalf("valid Redis probe sequence rejected: %v", err)
	}
}

func TestRedisCapabilityProbeReportsFirstFailureAndCleansUp(t *testing.T) {
	unavailable := errors.New("backend unavailable")
	tests := []struct {
		name  string
		index int
		val   string
		cause error
		want  string
	}{
		{"missing server info", 0, "", unavailable, "INFO server"},
		{"old server", 0, "redis_version:7.4.0\r\nredis_mode:standalone\r\n", nil, "requires Redis 8.4"},
		{"write rejected", 1, "", unavailable, "native SET NX capability"},
		{"unknown write reply", 1, "OTHER", nil, "unexpected result"},
		{"failed condition returns a value", 2, "OK", nil, "failed-condition capability: unexpected result"},
		{"failed condition reports another error", 4, "", unavailable, "failed-condition capability"},
		{"read fails", 5, "", unavailable, "GET capability verification"},
		{"read returns wrong value", 5, "first", nil, "unexpected bytes"},
		{"scan fails", 6, "", unavailable, "SCAN capability"},
		{"scan cannot find probe", 7, "", nil, "did not return its private probe"},
		{"cleanup fails", 8, "", unavailable, "clean up Redis capability probe"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			steps := redisProbeSequence()
			cleanup := steps[len(steps)-1]
			steps[tc.index].val, steps[tc.index].err = tc.val, tc.cause
			expect := steps[:tc.index+1]
			if tc.index > 0 && tc.index < len(steps)-1 {
				expect = append(expect, cleanup)
			}
			err := runRedisProbeSequence(t, expect)
			if err == nil || !strings.Contains(err.Error(), tc.want) || (tc.cause != nil && !errors.Is(err, tc.cause)) {
				t.Fatalf("probe error = %v, want %q wrapping %v", err, tc.want, tc.cause)
			}
		})
	}
}

func TestRedisPoolAndStartupLimitsFailBeforeDialing(t *testing.T) {
	large := int64(math.MaxInt64)
	for _, opts := range []map[string]interface{}{
		{"pool_size": 0},
		{"min_idle_conns": -1},
		{"pool_size": 1, "min_idle_conns": 2},
		{"dial_timeout_ms": large},
		{"startup_timeout_ms": large},
		{"startup_timeout_ms": 0},
	} {
		t.Run(fmt.Sprint(opts), func(t *testing.T) {
			opts["addr"] = "unused:6379"
			s, err := NewRedisStorageContext(t.Context(), &StorageConfig{Options: opts})
			if s != nil || err == nil || !strings.Contains(err.Error(), "Redis option") {
				t.Fatalf("invalid options reached the backend: %v, %v", s, err)
			}
		})
	}
}
