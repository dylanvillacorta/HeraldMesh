package adminapi

import (
	"net/http"
	"strings"
	"testing"
	"testing/fstest"
)

func TestPanelFiles(t *testing.T) {
	t.Parallel()
	n := startUnconfigured(t, "n1")
	n.panel = fstest.MapFS{
		"index.html":                  {Data: []byte("<!doctype html><title>HeraldMesh</title>")},
		"favicon.svg":                 {Data: []byte("<svg/>")},
		".gitkeep":                    {Data: nil},
		"assets/index-DiwrgTda.js":    {Data: []byte("console.log(1)")},
		"assets/index-B-_x9Zk2.css":   {Data: []byte("body{}")},
		"assets/letra-D1wrgTda.woff2": {Data: []byte("wOF2")},
		"assets/sin-huella.js":        {Data: []byte("1")},
		"assets/dato.raro":            {Data: []byte("1")},
	}
	n.serve()
	const (
		immutable  = "public, max-age=31536000, immutable"
		revalidate = "no-cache"
		never      = "no-store"
		index      = "<!doctype html><title>HeraldMesh</title>"
	)
	for _, tc := range []struct {
		path        string
		status      int
		cache       string
		contentType string
		body        string
	}{
		{"/", 200, never, "text/html; charset=utf-8", index},
		{"/index.html", 200, never, "text/html; charset=utf-8", index},
		// Una ruta sin archivo es una pantalla del panel.
		{"/clientes", 200, never, "text/html; charset=utf-8", index},
		{"/clientes/cl_1/", 200, never, "text/html; charset=utf-8", index},
		{"/apis", 200, never, "text/html; charset=utf-8", index},
		{"/favicon.svg", 200, revalidate, "image/svg+xml", "<svg/>"},
		{"/assets/index-DiwrgTda.js", 200, immutable, "text/javascript; charset=utf-8", "console.log(1)"},
		{"/assets/index-B-_x9Zk2.css", 200, immutable, "text/css; charset=utf-8", "body{}"},
		{"/assets/letra-D1wrgTda.woff2", 200, immutable, "font/woff2", "wOF2"},
		{"/assets/sin-huella.js", 200, revalidate, "text/javascript; charset=utf-8", "1"},
		{"/assets/dato.raro", 200, revalidate, "application/octet-stream", "1"},
		// contratos.md 2: sin archivo siempre es index.html, también en la carpeta de recursos; sin
		// caché, para que no quede guardado con el nombre de un script de otra versión.
		{"/assets/index-VIEJO123.js", 200, never, "text/html; charset=utf-8", index},
		{"/assets/", 200, never, "text/html; charset=utf-8", index},
		{"/assets", 200, never, "text/html; charset=utf-8", index},
		// Ni archivos ocultos ni salir de la carpeta.
		{"/.gitkeep", 200, never, "text/html; charset=utf-8", index},
		{"/../panel_test.go", 200, never, "text/html; charset=utf-8", index},
		{"/%2e%2e/%2e%2e/go.mod", 200, never, "text/html; charset=utf-8", index},
	} {
		res := n.do("GET", tc.path, nil)
		if res.status != tc.status || string(res.body) != tc.body {
			t.Errorf("%s: %d %q", tc.path, res.status, res.body)
		}
		if got := res.header.Get("Cache-Control"); got != tc.cache {
			t.Errorf("%s: Cache-Control %q, se esperaba %q", tc.path, got, tc.cache)
		}
		if got := res.header.Get("Content-Type"); got != tc.contentType {
			t.Errorf("%s: Content-Type %q, se esperaba %q", tc.path, got, tc.contentType)
		}
	}

	head := n.do("HEAD", "/assets/index-DiwrgTda.js", nil)
	if head.status != http.StatusOK || len(head.body) != 0 || head.header.Get("Content-Length") != "14" {
		t.Errorf("HEAD: %d %q %v", head.status, head.body, head.header)
	}
	if res := n.do("POST", "/", nil); res.status != http.StatusMethodNotAllowed || res.header.Get("Allow") != "GET, HEAD" {
		t.Errorf("POST: %d %v", res.status, res.header)
	}
}

func TestPanelNotBuilt(t *testing.T) {
	t.Parallel()
	n := startUnconfigured(t, "n1")
	for name, files := range map[string]fstest.MapFS{"nil": nil, "solo .gitkeep": {".gitkeep": {}}} {
		if files == nil {
			n.panel = nil
		} else {
			n.panel = files
		}
		n.serve()
		res := n.do("GET", "/", nil)
		if res.status != http.StatusOK || !strings.Contains(string(res.body), "no está compilado") || res.header.Get("Cache-Control") != "no-store" {
			t.Errorf("%s: %d %q", name, res.status, res.body)
		}
	}
}
