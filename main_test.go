package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestTenantIsolation(t *testing.T) {
	store := newStore(filepath.Join(t.TempDir(), "records.json"))
	h := buildHandler(store, "http://127.0.0.1:1")

	body := bytes.NewBufferString(`{"external_ref":"inv-1","amount_cents":5000,"currency":"INR"}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/records", body)
	req.Header.Set("Authorization", "Bearer tok-tenant-a")
	req.Header.Set("Idempotency-Key", "k-1")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", w.Code)
	}

	var rec Record
	if err := json.Unmarshal(w.Body.Bytes(), &rec); err != nil {
		t.Fatal(err)
	}

	// Tenant B must not read Tenant A's record
	reqB := httptest.NewRequest(http.MethodGet, "/v1/records/"+rec.ID, nil)
	reqB.Header.Set("Authorization", "Bearer tok-tenant-b")
	wB := httptest.NewRecorder()
	h.ServeHTTP(wB, reqB)
	if wB.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for cross-tenant read, got %d", wB.Code)
	}
}
