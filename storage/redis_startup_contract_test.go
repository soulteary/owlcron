package storage

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

type redisStartupFixture struct {
	version string
	probe   string
	writes  int
}

func (s *redisStartupFixture) reply(f redisFaultFrame) (string, error) {
	if len(f.parts) == 0 {
		return "", errors.New("expected command array")
	}
	name := strings.ToLower(f.parts[0].text)
	switch name {
	case "hello":
		return "%2\r\n+proto\r\n:3\r\n+version\r\n+" + s.version + "\r\n", nil
	case "client":
		return "+OK\r\n", nil
	case "ping":
		return "+PONG\r\n", nil
	case "info":
		return redisFixtureBulkString("redis_version:" + s.version + "\r\nredis_mode:standalone\r\n"), nil
	case "set":
		return s.setReply(f.parts)
	case "get":
		return s.getReply(f.parts[1].text), nil
	case "scan":
		if s.probe == "" {
			return "", errors.New("scan called before the probe was written")
		}
		return "*2\r\n$1\r\n0\r\n*1\r\n" + redisFixtureBulkString(s.probe), nil
	case "unlink":
		if s.probe == "" || f.parts[1].text != s.probe {
			return "", fmt.Errorf("cleanup requested for an unexpected key")
		}
		s.probe = ""
		return ":1\r\n", nil
	default:
		return "", fmt.Errorf("unexpected Redis startup command %s", name)
	}
}

func (s *redisStartupFixture) getReply(key string) string {
	if key == s.probe && s.probe != "" {
		return redisFixtureBulkString("second")
	}
	if key == "startup:known" {
		return redisFixtureBulkString(`{"data":"bGl2ZQ==","revision":"seed"}`)
	}
	return "_\r\n"
}

func redisFixtureBulkString(data string) string {
	return fmt.Sprintf("$%d\r\n%s\r\n", len(data), data)
}

func (s *redisStartupFixture) setReply(parts []redisFaultFrame) (string, error) {
	if len(parts) < 6 || !strings.HasPrefix(parts[1].text, "startup:"+redisCapabilityPrefix+"redis-") {
		return "", fmt.Errorf("invalid Redis capability command")
	}
	key := parts[1].text
	if s.probe == "" {
		s.probe = key
	}
	s.writes++
	if key != s.probe || parts[len(parts)-2].text != "PX" || parts[len(parts)-1].text != "30000" {
		return "", fmt.Errorf("capability probe changed key or omitted expiry")
	}
	if s.writes == 1 || s.writes == 3 {
		return "+OK\r\n", nil
	}
	return "_\r\n", nil
}

func startRedisFixture(t *testing.T, fixture *redisStartupFixture) (string, <-chan error) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- runRedisFixture(l, fixture)
	}()
	t.Cleanup(func() { _ = l.Close() })
	return l.Addr().String(), done
}

func runRedisFixture(l net.Listener, fixture *redisStartupFixture) error {
	conn, err := l.Accept()
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return err
	}
	reader := bufio.NewReader(conn)
	for {
		frame, err := readRedisFaultFrame(reader, 0)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		reply, err := fixture.reply(frame)
		if err != nil {
			return err
		}
		if _, err := io.WriteString(conn, reply); err != nil {
			return err
		}
	}
}

func TestRedisStartupProbesAndCleansUpBeforeReturningUsableStore(t *testing.T) {
	for _, version := range []string{"8.4.1", "8.2.1"} {
		t.Run(version, func(t *testing.T) {
			fixture := &redisStartupFixture{version: version}
			address, done := startRedisFixture(t, fixture)
			t.Setenv("REDIS_USERNAME", "")
			t.Setenv("REDIS_PASSWORD", "")
			cfg := &StorageConfig{Engine: "Redis", Options: map[string]any{
				"addr": address, "prefix": "startup:", "pool_size": 1, "min_idle_conns": 0,
				"dial_timeout_ms": 1500, "read_timeout_ms": 1500, "write_timeout_ms": 1500, "startup_timeout_ms": 3000,
			}}
			store, err := NewRedisStorageContext(t.Context(), cfg)
			assertRedisFixtureStartup(t, store, err, version == "8.4.1")
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
				wantWrites := map[string]int{"8.4.1": 4, "8.2.1": 0}[version]
				if fixture.probe != "" || fixture.writes != wantWrites {
					t.Fatalf("startup retained %q after %d probe writes", fixture.probe, fixture.writes)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("fixture connection was not closed")
			}
		})
	}
}

func assertRedisFixtureStartup(t *testing.T, store *RedisStorage, err error, supported bool) {
	t.Helper()
	if !supported {
		if err == nil || !strings.Contains(err.Error(), "requires Redis 8.4 or newer") || store != nil {
			t.Fatalf("unsupported Redis version accepted: %v", err)
		}
		return
	}
	if err != nil || store == nil {
		t.Fatalf("supported server did not start: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	got, err := store.Get(t.Context(), "known")
	if err != nil || string(got) != "live" {
		t.Fatalf("initialized Redis storage = %q, %v", got, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}
