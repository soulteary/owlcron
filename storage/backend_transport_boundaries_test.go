package storage

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRedisTLSLoadsPrivateTrustAndClientMaterial(t *testing.T) {
	certificate, key := writeRedisTLSFixture(t)
	opts := map[string]any{
		"tls": true, "tls_server_name": "redis.fixture", "tls_ca_file": certificate,
		"tls_cert_file": certificate, "tls_key_file": key,
	}
	config, err := redisTLSConfig(opts)
	if err != nil || config.MinVersion != tls.VersionTLS12 || config.ServerName != "redis.fixture" ||
		config.RootCAs == nil || len(config.Certificates) != 1 || config.InsecureSkipVerify {
		t.Fatalf("Redis TLS material could not be applied: %v", err)
	}
	leaf, err := x509.ParseCertificate(config.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: config.RootCAs, DNSName: "redis.fixture"}); err != nil {
		t.Fatalf("configured trust does not recognize fixture certificate: %v", err)
	}
	opts["tls_key_file"] = filepath.Join(t.TempDir(), "missing.pem")
	if got, err := redisTLSConfig(opts); got != nil || err == nil || !strings.Contains(err.Error(), "load Redis TLS client certificate") {
		t.Fatalf("unavailable client identity returned %v, %v", got, err)
	}
}

func writeRedisTLSFixture(t *testing.T) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	before := time.Now().Add(-time.Hour)
	cert := x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"redis.fixture"},
		NotBefore: before, NotAfter: before.Add(24 * time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, &cert, &cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyBytes, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile := filepath.Join(dir, "redis-cert.pem")
	keyFile := filepath.Join(dir, "redis-key.pem")
	for _, part := range []struct {
		path, kind string
		encoded    []byte
	}{{certFile, "CERTIFICATE", der}, {keyFile, "EC PRIVATE KEY", keyBytes}} {
		if err := os.WriteFile(part.path, pem.EncodeToMemory(&pem.Block{Type: part.kind, Bytes: part.encoded}), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return certFile, keyFile
}

func TestRedisStorageRejectsEmptyDocumentsAndUnexpectedWriteAcknowledgement(t *testing.T) {
	store := hookedRedisStorage(t, "fixture:", func(command redis.Cmder) error {
		switch cmd := command.(type) {
		case *redis.StringCmd:
			cmd.SetVal("")
		case *redis.Cmd:
			cmd.SetVal("UNEXPECTED")
		default:
			t.Errorf("unexpected Redis method %s", command.Name())
		}
		return nil
	})
	if exists, err := store.Exists(context.Background(), "entry"); exists || err == nil || !strings.Contains(err.Error(), "empty Redis storage document") {
		t.Fatalf("empty document existence = %t, %v", exists, err)
	}
	if err := store.compareAndSwap(context.Background(), "entry", []byte("payload"), ""); err == nil || !strings.Contains(err.Error(), "unexpected Redis SET result") {
		t.Fatalf("ambiguous acknowledgement was accepted: %v", err)
	}
}

func TestRedisInventoryRejectsMissingOrUnreadableRowsWithoutPartialResults(t *testing.T) {
	unavailable := errors.New("backend no longer available")
	for _, test := range []struct {
		name string
		err  error
	}{
		{"removed between scan and read", redis.Nil},
		{"read failed after scan", unavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := hookedRedisStorage(t, "fixture:", func(command redis.Cmder) error {
				if cmd, ok := command.(*redis.ScanCmd); ok {
					cmd.SetVal([]string{"fixture:records/available", "fixture:records/changed"}, 0)
					return nil
				}
				cmd := command.(*redis.StringCmd)
				if cmd.Args()[1] == "fixture:records/available" {
					cmd.SetVal(`{"data":"bGl2ZQ==","revision":"stored"}`)
					return nil
				}
				cmd.SetErr(test.err)
				return test.err
			})
			keys, err := store.ListKeysPrefix(context.Background(), "records/")
			if test.err == redis.Nil {
				if err != nil || len(keys) != 1 || keys[0] != "records/available" {
					t.Fatalf("inventory after deletion = %v, %v", keys, err)
				}
			} else if !errors.Is(err, test.err) || len(keys) != 0 {
				t.Fatalf("outage returned partial inventory: %v, %v", keys, err)
			}
		})
	}
}

func TestS3AtomicProbeNeverAcceptsUnversionedOrUnavailableObjects(t *testing.T) {
	fault := errors.New("temporary object service failure")
	for _, tt := range []struct {
		name, want string
		fault      error
	}{
		{"missing version", "probe object has no ETag", nil},
		{"failed contested write", "S3 atomic conditional probe", fault},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const key = "/test/fixture-object"
			data := []byte("fixture sample")
			store := &recoveryS3Transport{failed: true, objects: map[string][]byte{key: data}}
			transport := s3SDKRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if tt.fault != nil && req.Method == http.MethodPut {
					return nil, tt.fault
				}
				reply, err := store.RoundTrip(req)
				if err == nil && tt.fault == nil {
					reply.Header.Del("Etag")
				}
				return reply, err
			})
			s3 := &S3Storage{client: newS3SDKTestClient(t, transport), bucket: "test"}
			err := s3.checkAtomicCondition(t.Context(), strings.TrimPrefix(key, "/test/"))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("invalid concurrency probe = %v, want %q", err, tt.want)
			}
			if !bytes.Equal(store.objects[key], data) {
				t.Fatal("failed probe changed the stored object")
			}
		})
	}
}

type conflictingRemoteKV struct {
	remoteMemoryKV
	writes int
}

func (store *conflictingRemoteKV) compareAndSwap(context.Context, string, []byte, string) error {
	store.writes++
	return ErrConflict
}

func TestRemoteStorageStopsContentionRetriesWithAnUnchangedValue(t *testing.T) {
	backend := &conflictingRemoteKV{remoteMemoryKV: remoteMemoryKV{records: map[string]remoteMemoryRecord{}}}
	backend.store("kept", []byte(`{"data":"b2xk","revision":"baseline"}`))
	store := &remoteStorage{kv: backend}
	err := store.Put(t.Context(), "kept", []byte("new"))
	if !errors.Is(err, ErrConflict) || !strings.Contains(err.Error(), "CAS retry limit") || backend.writes == 0 {
		t.Fatalf("persistent contention returned %v after %d attempts", err, backend.writes)
	}
	if got, err := store.Get(t.Context(), "kept"); err != nil || string(got) != "old" {
		t.Fatalf("failed mutation changed the existing value: %q, %v", got, err)
	}
	if _, err := store.BeginTransaction(t.Context()); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("shared backend offered a transaction it cannot make atomic: %v", err)
	}
}

func TestS3StorageReportsTheStatusOfMalformedEndpointsAndMissingCredentials(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	t.Setenv("AWS_SESSION_TOKEN", "")
	for _, tt := range []struct {
		endpoint, access, secret, want string
	}{
		{"storage.fixture", "", "", "requires access_key and secret_key"},
		{"https://storage.fixt%zz", "fixture", "fixture", "invalid S3 endpoint"},
	} {
		t.Run(tt.want, func(t *testing.T) {
			options := map[string]any{"bucket": "test", "endpoint": tt.endpoint, "access_key": tt.access, "secret_key": tt.secret}
			cfg := &StorageConfig{Engine: "S3", Options: options}
			if got, err := NewS3Storage(cfg); got != nil || err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("constructor returned %v, %v, want %q", got, err, tt.want)
			}
		})
	}
}
