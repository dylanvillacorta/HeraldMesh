package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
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
