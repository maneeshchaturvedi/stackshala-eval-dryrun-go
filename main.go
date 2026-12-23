package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const maxBodyBytes = 1 << 20 // 1 MiB

type Record struct {
	ID          string `json:"id"`
	TenantID    string `json:"tenant_id"`
	ExternalRef string `json:"external_ref"`
	AmountCents int64  `json:"amount_cents"`
	Currency    string `json:"currency"`
}

type Store struct {
	mu      sync.Mutex
	path    string
	records map[string]Record
	// Intentional realistic bug for dry-run verification:
	// Idempotency keys are only held in process memory, not persisted to disk.
	memIdem map[string]string
}

func newStore(path string) *Store {
	s := &Store{
		path:    path,
		records: map[string]Record{},
		memIdem: map[string]string{},
	}
	if raw, err := os.ReadFile(path); err == nil {
		_ = json.Unmarshal(raw, &s.records)
	}
	return s
}

func (s *Store) saveLocked() error {
	raw, err := json.Marshal(s.records)
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func tenantFromRequest(r *http.Request) (string, bool) {
	auth := r.Header.Get("Authorization")
	if !strings.HasPrefix(auth, "Bearer tok-") {
		return "", false
	}
	t := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer tok-"))
	return t, t != ""
}

func buildHandler(store *Store, legacyBase string) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})

	mux.HandleFunc("/v1/records", func(w http.ResponseWriter, r *http.Request) {
		tenant, ok := tenantFromRequest(r)
		if !ok {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}

		switch r.Method {
		case http.MethodGet:
			store.mu.Lock()
			list := make([]Record, 0)
			for _, rec := range store.records {
				if rec.TenantID == tenant {
					list = append(list, rec)
				}
			}
			store.mu.Unlock()
			writeJSON(w, http.StatusOK, map[string]any{"records": list})

		case http.MethodPost:
			if r.ContentLength > maxBodyBytes {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "payload_too_large"})
				return
			}
			body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
			if err != nil || len(body) > maxBodyBytes {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "payload_too_large"})
				return
			}
			var req struct {
				ExternalRef string `json:"external_ref"`
				AmountCents int64  `json:"amount_cents"`
				Currency    string `json:"currency"`
			}
			if err := json.Unmarshal(body, &req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
				return
			}

			idem := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
			store.mu.Lock()
			defer store.mu.Unlock()
			if idem != "" {
				cacheKey := tenant + ":" + idem
				if existingID, found := store.memIdem[cacheKey]; found {
					if rec, ok := store.records[existingID]; ok {
						writeJSON(w, http.StatusOK, rec)
						return
					}
				}
			}

			id := fmt.Sprintf("rec-%d", time.Now().UnixNano())
			rec := Record{
				ID:          id,
				TenantID:    tenant,
				ExternalRef: req.ExternalRef,
				AmountCents: req.AmountCents,
				Currency:    req.Currency,
			}
			store.records[id] = rec
			if idem != "" {
				store.memIdem[tenant+":"+idem] = id
			}
			if err := store.saveLocked(); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "storage_failed"})
				return
			}
			writeJSON(w, http.StatusCreated, rec)

		default:
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		}
	})

	mux.HandleFunc("/v1/records/", func(w http.ResponseWriter, r *http.Request) {
		tenant, ok := tenantFromRequest(r)
		if !ok {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/v1/records/")
		store.mu.Lock()
		rec, exists := store.records[id]
		store.mu.Unlock()
		if !exists || rec.TenantID != tenant {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
			return
		}
		writeJSON(w, http.StatusOK, rec)
	})

	mux.HandleFunc("/v1/sync", func(w http.ResponseWriter, r *http.Request) {
		if _, ok := tenantFromRequest(r); !ok {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		var req struct {
			OrderID string `json:"order_id"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, maxBodyBytes)).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
			return
		}
		if req.OrderID == "" {
			req.OrderID = "ord-1001"
		}

		// Bounded total deadline (2.5s) across up to 3 attempts so upstream stalls never hang workers.
		ctx, cancel := context.WithTimeout(r.Context(), 2500*time.Millisecond)
		defer cancel()

		client := &http.Client{Timeout: 900 * time.Millisecond}
		url := strings.TrimRight(legacyBase, "/") + "/orders/" + req.OrderID

		var lastStatus int
		var lastErr error
		for attempt := 0; attempt < 3; attempt++ {
			httpReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			resp, err := client.Do(httpReq)
			if err != nil {
				lastErr = err
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					break
				}
				time.Sleep(50 * time.Millisecond)
				continue
			}
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
			_ = resp.Body.Close()
			lastStatus = resp.StatusCode
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				var order any
				_ = json.Unmarshal(raw, &order)
				writeJSON(w, http.StatusOK, map[string]any{"synced": true, "order": order})
				return
			}
			if resp.StatusCode == 502 || resp.StatusCode == 503 || resp.StatusCode == 504 {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": "upstream_rejected"})
			return
		}
		if lastErr != nil {
			writeJSON(w, http.StatusGatewayTimeout, map[string]string{"error": "upstream_timeout"})
			return
		}
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": "upstream_unavailable", "status": lastStatus})
	})

	return mux
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	legacyBase := os.Getenv("LEGACY_API_URL")
	if legacyBase == "" {
		legacyBase = "http://127.0.0.1:18081"
	}
	stateDir := os.Getenv("STATE_DIR")
	if stateDir == "" {
		stateDir = os.TempDir()
	}
	store := newStore(filepath.Join(stateDir, "eval-dryrun-go-records.json"))
	srv := &http.Server{
		Addr:              "127.0.0.1:" + port,
		Handler:           buildHandler(store, legacyBase),
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(os.Stderr, "server error: %v\n", err)
		os.Exit(1)
	}
}
