package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestExtractSetupCodeStrictMsg(t *testing.T) {
	if code, ok := extractSetupCode(`{"setup_code":"ABCD-EFGH"}`); ok {
		t.Fatalf("extractSetupCode aceptó línea sin msg='codigo de configuracion': %q", code)
	}
	if code, ok := extractSetupCode(`{"msg":"otro","setup_code":"ABCD-EFGH"}`); ok {
		t.Fatalf("extractSetupCode aceptó línea con msg distinto: %q", code)
	}
	code, ok := extractSetupCode(`{"time":"2026-12-26T00:00:00Z","msg":"codigo de configuracion","setup_code":"WXYZ-2345"}`)
	if !ok || code != "WXYZ-2345" {
		t.Fatalf("extractSetupCode falló en línea válida: ok=%v code=%q", ok, code)
	}
}

func TestSyncVectorsRejectEveryFieldTamper(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "sync-vectors.json"))
	if err != nil {
		t.Fatalf("leer sync-vectors.json: %v", err)
	}
	var v syncVectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("parsear sync-vectors.json: %v", err)
	}
	kN1, err := hex.DecodeString(v.SyncKeyN1Hex)
	if err != nil {
		t.Fatalf("hex: %v", err)
	}

	flipBase64 := func(s string) string {
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			t.Fatalf("decode base64: %v", err)
		}
		b[0] ^= 0x01
		return base64.StdEncoding.EncodeToString(b)
	}

	cases := []struct {
		name   string
		mutate func(*SyncEnvelope)
	}{
		{"v", func(e *SyncEnvelope) { e.V = 2 }},
		{"key_id", func(e *SyncEnvelope) { e.KeyID = "0" + e.KeyID[1:] }},
		{"from", func(e *SyncEnvelope) { e.From = "n9" }},
		{"to", func(e *SyncEnvelope) { e.To = "n9" }},
		{"ts", func(e *SyncEnvelope) { e.TS++ }},
		{"id", func(e *SyncEnvelope) { e.ID = "f" + e.ID[1:] }},
		{"nonce", func(e *SyncEnvelope) { e.Nonce = flipBase64(e.Nonce) }},
		{"data", func(e *SyncEnvelope) { e.Data = flipBase64(e.Data) }},
	}
	for _, tc := range cases {
		env := v.RequestEnvelope
		tc.mutate(&env)
		if _, err := openEnvelope(kN1, "req", env); err == nil {
			t.Fatalf("openEnvelope aceptó alteración en campo %s", tc.name)
		}
	}
}

func TestStartWorkerProcessWithSpaces(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("sin node en el PATH: el paso Worker de scripts/verify.ps1 ejecuta esta prueba")
	}
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("abs repoRoot: %v", err)
	}
	tmpDir := filepath.Join(t.TempDir(), "carpeta con espacios")
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	workerFile := filepath.Join(tmpDir, "mi worker.mjs")
	code := `export default { async fetch() { return new Response(null, { status: 404 }); } };`
	if err := os.WriteFile(workerFile, []byte(code), 0o644); err != nil {
		t.Fatalf("write worker: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	url, stop, err := startWorkerProcess(ctx, repoRoot, workerFile, `{"n1":"http://127.0.0.1:9991","n2":"http://127.0.0.1:9992"}`)
	if err != nil {
		t.Fatalf("startWorkerProcess con espacios falló: %v", err)
	}
	defer stop()
	if !strings.HasPrefix(url, "http://127.0.0.1:") {
		t.Fatalf("URL inesperada: %q", url)
	}
}

func TestRawHTTPRequestPreservesPath(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	gotLines := make(chan string, 4)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				line, _ := br.ReadString('\n')
				gotLines <- strings.TrimSpace(line)
				_, _ = c.Write([]byte("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))
			}(conn)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	baseURL := "http://" + ln.Addr().String()
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/../notify"},
		{http.MethodPost, "//api"},
		{http.MethodGet, "/API"},
	} {
		st, body, err := rawHTTPRequest(ctx, baseURL, tc.method, tc.path, 3*time.Second)
		if err != nil {
			t.Fatalf("rawHTTPRequest %s %s: %v", tc.method, tc.path, err)
		}
		if st != http.StatusNotFound || len(body) != 0 {
			t.Fatalf("respuesta inesperada: %d %q", st, string(body))
		}
		want := tc.method + " " + tc.path + " HTTP/1.1"
		if got := <-gotLines; got != want {
			t.Fatalf("línea enviada=%q, esperaba=%q", got, want)
		}
	}
}

func TestHeadersEqualExceptDate(t *testing.T) {
	a := http.Header{"Date": {"Mon, 01 Jan 2026 00:00:00 GMT"}, "Content-Length": {"0"}}
	b := http.Header{"Date": {"Tue, 02 Jan 2026 00:00:00 GMT"}, "Content-Length": {"0"}}
	if !headersEqualExceptDate(a, b) {
		t.Fatal("cabeceras que solo difieren en Date deben ser iguales")
	}
	c := http.Header{"Content-Length": {"0"}, "X-Extra": {"1"}}
	if headersEqualExceptDate(a, c) {
		t.Fatal("detectó como iguales cabeceras con X-Extra en lugar de Date")
	}
}

func TestNotifyRegistersSecretsAndCheckLogs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"sent"}`))
	}))
	defer srv.Close()

	reg := &secretRegistry{}
	c := newAPIClient(srv.URL)
	c.secrets = reg
	if _, _, _, err := c.notify(context.Background(), "nt_secret_tok", "idemp-secret-1", map[string]any{
		"title":   "titulo-secreto-1",
		"message": "mensaje-secreto-1",
	}); err != nil {
		t.Fatalf("notify: %v", err)
	}
	all := reg.all()
	for _, want := range []string{"nt_secret_tok", "idemp-secret-1", "titulo-secreto-1", "mensaje-secreto-1"} {
		if !slices.Contains(all, want) {
			t.Fatalf("faltó secreto %q en registro: %v", want, all)
		}
	}
	if err := checkLogsForSecrets(map[string]string{"A1/n1": `{"msg":"ok"}`}, all); err != nil {
		t.Fatalf("log limpio rechazado: %v", err)
	}
	if err := checkLogsForSecrets(map[string]string{"A1/n1": `{"msg":"mensaje-secreto-1"}`}, all); err == nil {
		t.Fatal("no detectó secreto filtrado en log")
	}
}

func TestConfigsEqual(t *testing.T) {
	makeSrv := func(clients, dests, routes string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/clients":
				_, _ = w.Write([]byte(clients))
			case "/api/destinations":
				_, _ = w.Write([]byte(dests))
			case "/api/routes":
				_, _ = w.Write([]byte(routes))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
	}
	s1 := makeSrv(`{"clients":[{"id":"cl_1","name":"Uno"}]}`, `{"destinations":[{"id":"ds_1"}]}`, `{"routes":[{"id":"rt_1"}]}`)
	defer s1.Close()
	s2 := makeSrv(`{"clients":[{"name":"Uno","id":"cl_1"}]}`, `{"destinations":[{"id":"ds_1"}]}`, `{"routes":[{"id":"rt_1"}]}`)
	defer s2.Close()
	s3 := makeSrv(`{"clients":[{"id":"cl_1","name":"Dos"}]}`, `{"destinations":[{"id":"ds_1"}]}`, `{"routes":[{"id":"rt_1"}]}`)
	defer s3.Close()

	if eq, err := configsEqual(context.Background(), newAPIClient(s1.URL), newAPIClient(s2.URL)); err != nil || !eq {
		t.Fatalf("configuraciones equivalentes rechazadas: eq=%v err=%v", eq, err)
	}
	if eq, err := configsEqual(context.Background(), newAPIClient(s1.URL), newAPIClient(s3.URL)); err != nil || eq {
		t.Fatalf("configuraciones distintas aceptadas: eq=%v err=%v", eq, err)
	}
}
