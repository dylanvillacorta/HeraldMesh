package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

func TestPublicHandlerHealthAndNotFound(t *testing.T) {
	h := newPublicHandler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /health: se esperaba 200, se obtuvo %d", rec.Code)
	}
	if rec.Body.String() != "ok" {
		t.Fatalf("GET /health: cuerpo inesperado %q", rec.Body.String())
	}

	for _, target := range []string{"/", "/api", "/api/setup", "/notify"} {
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("GET %s: se esperaba 404, se obtuvo %d", target, rec.Code)
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("GET %s: se esperaba cuerpo vacío, se obtuvo %q", target, rec.Body.String())
		}
	}
}

func TestAdminHandlerUnbuiltAndBuiltPanel(t *testing.T) {
	unbuilt := newAdminHandler(fstest.MapFS{
		".gitkeep": &fstest.MapFile{Data: nil},
	})
	rec := httptest.NewRecorder()
	unbuilt.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("panel sin compilar: se esperaba 200, se obtuvo %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "no está compilado") {
		t.Fatalf("panel sin compilar: texto inesperado %q", rec.Body.String())
	}

	built := newAdminHandler(fstest.MapFS{
		"index.html": &fstest.MapFile{Data: []byte("<html>ok</html>")},
		"app.js":     &fstest.MapFile{Data: []byte("console.log('ok')")},
	})
	rec = httptest.NewRecorder()
	built.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app.js", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "console.log") {
		t.Fatalf("recurso estático: estado=%d cuerpo=%q", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	built.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/clientes", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "<html>ok</html>" {
		t.Fatalf("fallback SPA: estado=%d cuerpo=%q", rec.Code, rec.Body.String())
	}
}

func TestRunVersionAndHealth(t *testing.T) {
	var stdout, stderr bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	if err := run(context.Background(), []string{"version"}, &stdout, &stderr, logger); err != nil {
		t.Fatalf("version devolvió error: %v", err)
	}
	if strings.TrimSpace(stdout.String()) != version {
		t.Fatalf("version: se esperaba %q, se obtuvo %q", version, stdout.String())
	}

	srv := httptest.NewServer(newPublicHandler())
	defer srv.Close()

	if err := run(context.Background(), []string{"health", "-url", srv.URL + "/health"}, &stdout, &stderr, logger); err != nil {
		t.Fatalf("health sobre 200 devolvió error: %v", err)
	}
	if err := run(context.Background(), []string{"health", "-url", srv.URL + "/nope"}, &stdout, &stderr, logger); err == nil {
		t.Fatal("health sobre 404 debería devolver error")
	}
}
