package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestServeVersion(t *testing.T) {
	rec := httptest.NewRecorder()
	serveVersion(rec, httptest.NewRequest(http.MethodGet, "/version", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var got map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got["etcdserver"] != EmulatedVersion || got["etcdcluster"] != EmulatedVersion {
		t.Fatalf("unexpected body: %s", rec.Body.String())
	}
}

func TestServeVersionRejectsPost(t *testing.T) {
	rec := httptest.NewRecorder()
	serveVersion(rec, httptest.NewRequest(http.MethodPost, "/version", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d", rec.Code)
	}
}
