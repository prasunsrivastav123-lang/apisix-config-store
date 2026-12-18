//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// Create, update and delete a route through the Admin API and check that
// both instances route traffic, follow the update, and stop matching the
// deleted route.
func TestRouteLifecycle(t *testing.T) {
	id := uniqueID(t)
	uriA, uriB := "/"+id+"/a", "/"+id+"/b"

	putRoute(t, id, uriA)
	waitAll(t, uriA, http.StatusOK)

	putRoute(t, id, uriB) // update: move the route to a new uri
	waitAll(t, uriB, http.StatusOK)
	waitAll(t, uriA, http.StatusNotFound)

	deleteRoute(t, id)
	waitAll(t, uriB, http.StatusNotFound)
	stays(t, uriB, http.StatusNotFound, 3*time.Second)

	code, _ := adminDo(t, instances[0], http.MethodGet, "/apisix/admin/routes/"+id, nil)
	if code != http.StatusNotFound {
		t.Fatalf("deleted route still readable through Admin API: %d", code)
	}
}

// Concurrent PATCH requests on one route must not lose updates: every PATCH
// that reports success must be visible in the final configuration.
func TestConcurrentPatchNoLostUpdates(t *testing.T) {
	id := uniqueID(t)
	putRoute(t, id, "/"+id)

	const n = 10
	var (
		wg sync.WaitGroup
		mu sync.Mutex
		ok []string
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			label := fmt.Sprintf("k%d", i)
			code, _, _ := adminTry(instances[0], http.MethodPatch, "/apisix/admin/routes/"+id,
				map[string]any{"labels": map[string]string{label: "v"}})
			if code == http.StatusOK || code == http.StatusCreated {
				mu.Lock()
				ok = append(ok, label)
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()

	if len(ok) == 0 {
		t.Fatal("no PATCH succeeded")
	}

	code, body := adminDo(t, instances[0], http.MethodGet, "/apisix/admin/routes/"+id, nil)
	if code != http.StatusOK {
		t.Fatalf("GET route: %d %s", code, body)
	}
	var got struct {
		Value struct {
			Labels map[string]string `json:"labels"`
		} `json:"value"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	for _, label := range ok {
		if _, found := got.Value.Labels[label]; !found {
			t.Errorf("PATCH adding %q reported success but the label is missing (lost update); labels=%v",
				label, got.Value.Labels)
		}
	}
	t.Logf("%d/%d concurrent PATCHes succeeded", len(ok), n)
}

// A route created with a TTL must stop matching on both instances once it
// expires. Lease keepalive is out of scope for v1, so the TTL is never renewed.
func TestRouteTTLExpires(t *testing.T) {
	id := uniqueID(t)
	uri := "/" + id
	code, body := adminDo(t, instances[0], http.MethodPut, "/apisix/admin/routes/"+id+"?ttl=8", routeBody(uri))
	if code != http.StatusOK && code != http.StatusCreated {
		t.Fatalf("PUT route with ttl: %d %s", code, body)
	}
	waitAll(t, uri, http.StatusOK)
	waitAll(t, uri, http.StatusNotFound) // waitAll allows 30s, well past the 8s TTL
	stays(t, uri, http.StatusNotFound, 3*time.Second)
}

// A delete must be durable: restarting the store must not bring it back.
func TestDeleteSurvivesStoreRestart(t *testing.T) {
	id := uniqueID(t)
	uri := "/" + id
	putRoute(t, id, uri)
	waitAll(t, uri, http.StatusOK)
	deleteRoute(t, id)
	waitAll(t, uri, http.StatusNotFound)

	dockerCompose(t, "restart", storeService())

	// Give the instances time to reconnect and re-sync.
	stays(t, uri, http.StatusNotFound, 10*time.Second)
	eventually(t, 30*time.Second, func() error {
		code, _ := adminDo(t, instances[0], http.MethodGet, "/apisix/admin/routes/"+id, nil)
		if code != http.StatusNotFound {
			return fmt.Errorf("deleted route came back after store restart: %d", code)
		}
		return nil
	})
}

// While one instance is cut off (paused), changes happen. When it comes back
// it must pick up every change and must not resurrect deleted routes.
func TestWatchReconnectNoMissedUpdates(t *testing.T) {
	id := uniqueID(t)
	keep, gone := id+"-keep", id+"-gone"
	putRoute(t, gone, "/"+gone)
	waitAll(t, "/"+gone, http.StatusOK)

	dockerCompose(t, "pause", "apisix2")
	paused := true
	defer func() {
		if paused {
			dockerCompose(t, "unpause", "apisix2")
		}
	}()

	putRoute(t, keep, "/"+keep)
	deleteRoute(t, gone)

	dockerCompose(t, "unpause", "apisix2")
	paused = false

	waitAll(t, "/"+keep, http.StatusOK)
	waitAll(t, "/"+gone, http.StatusNotFound)
	stays(t, "/"+gone, http.StatusNotFound, 3*time.Second)
}

// When the revision an instance was watching from has been compacted, it
// must do a full resync and end up with exactly the current configuration.
func TestResyncAfterCompaction(t *testing.T) {
	id := uniqueID(t)
	const n = 5

	for i := 0; i < n; i++ {
		putRoute(t, fmt.Sprintf("%s-old-%d", id, i), fmt.Sprintf("/%s/old/%d", id, i))
	}
	waitAll(t, fmt.Sprintf("/%s/old/%d", id, n-1), http.StatusOK)

	dockerCompose(t, "pause", "apisix2")
	paused := true
	defer func() {
		if paused {
			dockerCompose(t, "unpause", "apisix2")
		}
	}()

	for i := 0; i < n; i++ {
		deleteRoute(t, fmt.Sprintf("%s-old-%d", id, i))
		putRoute(t, fmt.Sprintf("%s-new-%d", id, i), fmt.Sprintf("/%s/new/%d", id, i))
	}
	compactStore(t, storeRevision(t))

	dockerCompose(t, "unpause", "apisix2")
	paused = false

	for i := 0; i < n; i++ {
		waitAll(t, fmt.Sprintf("/%s/new/%d", id, i), http.StatusOK)
		waitAll(t, fmt.Sprintf("/%s/old/%d", id, i), http.StatusNotFound)
	}
}

// Changes made while an instance starts up (between its initial list and the
// start of its watch) must not be missed.
func TestChangesDuringInstanceStartup(t *testing.T) {
	id := uniqueID(t)
	const n = 20

	stop := make(chan struct{})
	done := make(chan []string)
	go func() {
		var created []string
		for i := 0; ; i++ {
			select {
			case <-stop:
				done <- created
				return
			default:
			}
			rid := fmt.Sprintf("%s-%d", id, i)
			code, _, _ := adminTry(instances[0], http.MethodPut, "/apisix/admin/routes/"+rid, routeBody("/"+rid))
			if code == http.StatusOK || code == http.StatusCreated {
				created = append(created, rid)
			}
			if i >= n {
				time.Sleep(100 * time.Millisecond)
			}
		}
	}()

	dockerCompose(t, "restart", "apisix2")
	time.Sleep(5 * time.Second) // keep writing while apisix2 lists and starts watching
	close(stop)
	created := <-done

	if len(created) == 0 {
		t.Fatal("no routes were created")
	}
	for _, rid := range created {
		waitAll(t, "/"+rid, http.StatusOK)
	}
}

// Lease keepalive is out of scope for v1 and must fail explicitly, never
// report success.
func TestKeepAliveUnsupported(t *testing.T) {
	requireBackend(t, "postgres")

	code, body := storePost(t, "/v3/lease/grant", map[string]any{"TTL": "10"})
	if code != http.StatusOK {
		t.Fatalf("lease grant: %d %s", code, body)
	}
	var grant struct {
		ID string `json:"ID"`
	}
	if err := json.Unmarshal(body, &grant); err != nil || grant.ID == "" {
		t.Fatalf("lease grant response %s: %v", body, err)
	}

	code, body = storePost(t, "/v3/lease/keepalive", map[string]any{"ID": grant.ID})
	// Through the gateway a stream error may come back as HTTP 200 with an
	// "error" object in the body, so accept either form, but never a result.
	failed := code >= 400 || strings.Contains(string(body), `"error"`)
	if !failed || strings.Contains(string(body), `"result"`) {
		t.Fatalf("keepalive must fail explicitly, got %d %s", code, body)
	}
}

// A database read error must surface as an error, not as an empty result,
// and the gateways must keep serving the configuration they already have.
func TestDatabaseErrorIsNotEmptyResult(t *testing.T) {
	requireBackend(t, "postgres")

	id := uniqueID(t)
	uri := "/" + id
	putRoute(t, id, uri)
	waitAll(t, uri, http.StatusOK)

	dockerCompose(t, "stop", "postgres")
	defer dockerCompose(t, "start", "postgres")

	eventually(t, 20*time.Second, func() error {
		code, body := storePost(t, "/v3/kv/range", map[string]any{
			"key": b64("/apisix/routes/"), "range_end": b64("/apisix/routes0"),
		})
		if code == http.StatusOK {
			return fmt.Errorf("range returned 200 while the database is down: %s", body)
		}
		return nil
	})

	// Existing configuration must still be served.
	stays(t, uri, http.StatusOK, 5*time.Second)
}
