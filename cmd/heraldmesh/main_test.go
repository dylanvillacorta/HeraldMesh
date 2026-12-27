package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

type output struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func TestVersion(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), []string{"version"}, &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	if out.String() != version+"\n" {
		t.Errorf("versión = %q", out.String())
	}
}

func TestArguments(t *testing.T) {
	for _, args := range [][]string{
		{"otro"}, {"serve", "-nada"}, {"serve", "sobra"}, {"-public", ":0", "sobra"}, {"health", "sobra"}, {""},
	} {
		err := run(t.Context(), args, io.Discard, io.Discard)
		if err == nil || errors.Is(err, flag.ErrHelp) {
			t.Errorf("%q: error = %v", args, err)
		}
	}
	var help bytes.Buffer
	if err := run(t.Context(), []string{"serve", "-h"}, io.Discard, &help); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("-h: %v", err)
	}
	// contratos.md 5, P9: valores por defecto.
	for _, want := range []string{":8080", "127.0.0.1:8081", "./data"} {
		if !strings.Contains(help.String(), want) {
			t.Errorf("la ayuda no muestra %q", want)
		}
	}
}

func TestHealth(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
	defer srv.Close()
	if err := run(t.Context(), []string{"health", "-url", srv.URL}, io.Discard, io.Discard); err != nil {
		t.Errorf("con 200: %v", err)
	}
	status = http.StatusServiceUnavailable
	if err := run(t.Context(), []string{"health", "-url", srv.URL}, io.Discard, io.Discard); err == nil {
		t.Error("con 503 no devolvió error")
	}
	if err := run(t.Context(), []string{"health", "-url", "http://" + freeAddr(t)}, io.Discard, io.Discard); err == nil {
		t.Error("sin servidor no devolvió error")
	}
}

// contratos.md 5, S6, G1: con la carpeta vacía arranca, imprime el código, atiende y se apaga sin error.
func TestServe(t *testing.T) {
	public, admin := freeAddr(t), freeAddr(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var out output
	result := make(chan error, 1)
	go func() {
		// Sin subcomando equivale a serve.
		result <- run(ctx, []string{"-public", public, "-admin", admin, "-data", filepath.Join(t.TempDir(), "data")}, &out, io.Discard)
	}()

	deadline := time.Now().Add(10 * time.Second)
	for run(ctx, []string{"health", "-url", "http://" + public + "/health"}, io.Discard, io.Discard) != nil {
		select {
		case err := <-result:
			t.Fatalf("serve terminó: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("no atiende /health")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !regexp.MustCompile(`"msg":"codigo de configuracion","setup_code":"[A-Z2-9]{4}-[A-Z2-9]{4}"`).MatchString(out.String()) {
		t.Errorf("falta el código inicial: %s", out.String())
	}
	resp, err := http.Get("http://" + admin + "/api/setup")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"configured":false`) {
		t.Errorf("/api/setup: %d %s", resp.StatusCode, body)
	}

	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Errorf("serve = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve no terminó")
	}
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if !json.Valid([]byte(line)) {
			t.Errorf("línea de registro que no es JSON: %s", line)
		}
	}
}

// S7: con la base pero sin cluster.key no arranca.
func TestServeWithoutKey(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "heraldmesh.db"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	err := run(t.Context(), []string{"serve", "-public", "127.0.0.1:0", "-admin", "127.0.0.1:0", "-data", dir}, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "cluster.key") {
		t.Errorf("error = %v", err)
	}
}
