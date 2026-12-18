//go:build e2e

package e2e

import (
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"
)

// TestMain waits until both APISIX instances are actually serving before any
// test runs. `docker compose up --wait` returns as soon as the containers
// start, which is earlier than APISIX accepting Admin API requests.
func TestMain(m *testing.M) {
	if err := waitReady(2 * time.Minute); err != nil {
		fmt.Fprintln(os.Stderr, "e2e environment not ready:", err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}

func waitReady(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for _, inst := range instances {
		for {
			err := instanceReady(inst)
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("%s: %w", inst.name, err)
			}
			time.Sleep(time.Second)
		}
	}
	return nil
}

// instanceReady checks that the Admin API answers 200 (so the store is
// reachable) and that the proxy port answers at all.
func instanceReady(inst instance) error {
	code, body, err := adminTry(inst, http.MethodGet, "/apisix/admin/routes", nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("admin API status %d: %s", code, body)
	}
	if _, err := proxyStatus(inst, "/__e2e_ready"); err != nil {
		return err
	}
	return nil
}
