//go:build e2e

// Package e2e runs the same end-to-end suite against native etcd and against
// apisix-config-store (Kine + PostgreSQL). Each run uses two APISIX
// instances that share the store. See test/e2e/README.md.
package e2e

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

const adminKey = "e2e-admin-key-0123456789abcdef" // must match testdata/apisix.yaml

type instance struct {
	name, admin, proxy string
}

var (
	backend   = envOr("BACKEND", "etcd") // etcd | postgres
	storeURL  = envOr("STORE_URL", "http://127.0.0.1:12379")
	compose   = envOr("COMPOSE_FILE", "testdata/docker-compose.yaml")
	instances = []instance{
		{"apisix1", envOr("APISIX1_ADMIN", "http://127.0.0.1:19180"), envOr("APISIX1_PROXY", "http://127.0.0.1:19080")},
		{"apisix2", envOr("APISIX2_ADMIN", "http://127.0.0.1:29180"), envOr("APISIX2_PROXY", "http://127.0.0.1:29080")},
	}
	httpc = &http.Client{Timeout: 10 * time.Second}
)

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// storeService is the compose service that holds the configuration.
func storeService() string {
	if backend == "postgres" {
		return "config-store"
	}
	return "etcd"
}

func requireBackend(t *testing.T, want string) {
	t.Helper()
	if backend != want {
		t.Skipf("only runs with BACKEND=%s", want)
	}
}

// uniqueID returns an id/uri fragment that is unique per test run.
func uniqueID(t *testing.T) string {
	t.Helper()
	name := strings.NewReplacer("/", "-", "_", "-").Replace(strings.ToLower(t.Name()))
	return fmt.Sprintf("%s-%d", name, time.Now().UnixNano()%1_000_000)
}

// ---- docker compose ----

func dockerCompose(t *testing.T, args ...string) {
	t.Helper()
	full := append([]string{"compose", "-f", compose, "--profile", backend}, args...)
	out, err := exec.Command("docker", full...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v\n%s", strings.Join(full, " "), err, out)
	}
}

// ---- Admin API ----

func adminDo(t *testing.T, inst instance, method, path string, body any) (int, []byte) {
	t.Helper()
	code, data, err := adminTry(inst, method, path, body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	return code, data
}

// adminTry is adminDo without t, safe to call from other goroutines.
func adminTry(inst instance, method, path string, body any) (int, []byte, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, inst.admin+path, r)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("X-API-KEY", adminKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpc.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return resp.StatusCode, data, err
}

func routeBody(uri string) map[string]any {
	return map[string]any{
		"uri": uri,
		"upstream": map[string]any{
			"type":  "roundrobin",
			"nodes": map[string]int{"upstream:5678": 1},
		},
	}
}

func putRoute(t *testing.T, id, uri string) {
	t.Helper()
	code, body := adminDo(t, instances[0], http.MethodPut, "/apisix/admin/routes/"+id, routeBody(uri))
	if code != http.StatusOK && code != http.StatusCreated {
		t.Fatalf("PUT route %s: %d %s", id, code, body)
	}
}

func deleteRoute(t *testing.T, id string) {
	t.Helper()
	code, body := adminDo(t, instances[0], http.MethodDelete, "/apisix/admin/routes/"+id, nil)
	if code != http.StatusOK {
		t.Fatalf("DELETE route %s: %d %s", id, code, body)
	}
}

// ---- data plane ----

func proxyStatus(inst instance, uri string) (int, error) {
	resp, err := httpc.Get(inst.proxy + uri)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// eventually retries fn until it returns nil or the timeout passes.
func eventually(t *testing.T, timeout time.Duration, fn func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var err error
	for time.Now().Before(deadline) {
		if err = fn(); err == nil {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("condition not met after %s: %v", timeout, err)
}

// waitAll waits until every instance answers uri with want.
func waitAll(t *testing.T, uri string, want int) {
	t.Helper()
	for _, inst := range instances {
		eventually(t, 30*time.Second, func() error {
			got, err := proxyStatus(inst, uri)
			if err != nil {
				return err
			}
			if got != want {
				return fmt.Errorf("%s %s: status %d, want %d", inst.name, uri, got, want)
			}
			return nil
		})
	}
}

// stays asserts uri keeps returning want on every instance for d.
func stays(t *testing.T, uri string, want int, d time.Duration) {
	t.Helper()
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		for _, inst := range instances {
			got, err := proxyStatus(inst, uri)
			if err != nil {
				t.Fatalf("%s %s: %v", inst.name, uri, err)
			}
			if got != want {
				t.Fatalf("%s %s: status %d, want %d", inst.name, uri, got, want)
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// ---- raw etcd v3 HTTP/JSON API on the store ----

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

// storePost sends a raw etcd v3 JSON request to the store and returns the
// status code and body.
func storePost(t *testing.T, path string, body any) (int, []byte) {
	t.Helper()
	b, _ := json.Marshal(body)
	resp, err := httpc.Post(storeURL+path, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data
}

// storeRevision returns the store's current revision.
func storeRevision(t *testing.T) int64 {
	t.Helper()
	code, body := storePost(t, "/v3/kv/range", map[string]any{
		"key": b64("/apisix/routes/"), "range_end": b64("/apisix/routes0"), "count_only": true,
	})
	if code != http.StatusOK {
		t.Fatalf("range: %d %s", code, body)
	}
	var out struct {
		Header struct {
			Revision string `json:"revision"`
		} `json:"header"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	rev, err := strconv.ParseInt(out.Header.Revision, 10, 64)
	if err != nil {
		t.Fatalf("revision %q: %v", out.Header.Revision, err)
	}
	return rev
}

func compactStore(t *testing.T, rev int64) {
	t.Helper()
	code, body := storePost(t, "/v3/kv/compaction", map[string]any{
		"revision": strconv.FormatInt(rev, 10), "physical": true,
	})
	if code != http.StatusOK {
		t.Fatalf("compaction at %d: %d %s", rev, code, body)
	}
}
