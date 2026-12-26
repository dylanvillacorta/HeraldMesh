package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newMockTarget(validToken string, allowHealth bool) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/health" && allowHealth:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		case r.Method == http.MethodPost && r.URL.Path == "/notify":
			if r.Header.Get("Authorization") != "Bearer "+validToken {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"sent"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}

func TestRunSmokeOK(t *testing.T) {
	const tok = "nt_valido_prueba"
	worker := newMockTarget(tok, false)
	defer worker.Close()
	n1 := newMockTarget(tok, true)
	defer n1.Close()
	n2 := newMockTarget(tok, true)
	defer n2.Close()

	results, err := runSmoke(context.Background(), smokeConfig{
		workerURL: worker.URL,
		nodes:     []string{n1.URL, n2.URL},
		token:     tok,
		timeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("runSmoke devolvió error: %v", err)
	}
	if len(results) == 0 {
		t.Fatal("sin resultados")
	}
	for _, r := range results {
		if !r.OK {
			t.Fatalf("comprobación falló inesperadamente: %+v", r)
		}
	}
}

func TestRunSmokeDetectsExposedAPI(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/notify" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer bad.Close()

	results, err := runSmoke(context.Background(), smokeConfig{
		workerURL: bad.URL,
		timeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("runSmoke error: %v", err)
	}
	var sawFail bool
	for _, r := range results {
		if !r.OK && strings.Contains(r.Name, "/api") {
			sawFail = true
		}
	}
	if !sawFail {
		t.Fatalf("esperaba fallo en /api expuesto, obtuvo: %+v", results)
	}
}
