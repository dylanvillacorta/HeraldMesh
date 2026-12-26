package adminapi

import (
	"bytes"
	"io"
	"io/fs"
	"net/http"
	"path"
	"regexp"
	"strings"
	"time"
)

const (
	panelAssetsDir = "assets"
	panelIndex     = "index.html"
)

// fingerprinted reconoce los nombres que genera Vite: index-DiwrgTda.js.
var fingerprinted = regexp.MustCompile(`-[A-Za-z0-9_-]{8}\.[A-Za-z0-9]+$`)

// Tipos fijos: mime.TypeByExtension consulta el registro de Windows, que puede
// dar text/plain para .js, y con nosniff el navegador no lo ejecutaría.
var contentTypes = map[string]string{
	".css":   "text/css; charset=utf-8",
	".html":  "text/html; charset=utf-8",
	".ico":   "image/x-icon",
	".jpg":   "image/jpeg",
	".js":    "text/javascript; charset=utf-8",
	".json":  "application/json; charset=utf-8",
	".mjs":   "text/javascript; charset=utf-8",
	".png":   "image/png",
	".svg":   "image/svg+xml",
	".txt":   "text/plain; charset=utf-8",
	".webp":  "image/webp",
	".woff2": "font/woff2",
}

// panel sirve los archivos compilados del panel. Una ruta sin archivo devuelve
// index.html, salvo en la carpeta de recursos: ahí, un HTML con código 200
// ocultaría que la versión cambió y se guardaría como si fuera un script.
type panel struct {
	files fs.FS
}

func newPanel(files fs.FS) *panel {
	return &panel{files: files}
}

func (p *panel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	name := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
	if data, ok := p.read(name); ok {
		p.serve(w, r, name, data)
		return
	}
	if name == panelAssetsDir || strings.HasPrefix(name, panelAssetsDir+"/") {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "No encontrado")
		return
	}
	data, ok := p.read(panelIndex)
	if !ok {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = io.WriteString(w, "El panel no está compilado.")
		return
	}
	p.serve(w, r, panelIndex, data)
}

func (p *panel) read(name string) ([]byte, bool) {
	// Los archivos ocultos, como .gitkeep, no forman parte del panel.
	if p.files == nil || !fs.ValidPath(name) || strings.HasPrefix(path.Base(name), ".") {
		return nil, false
	}
	info, err := fs.Stat(p.files, name)
	if err != nil || !info.Mode().IsRegular() {
		return nil, false
	}
	data, err := fs.ReadFile(p.files, name)
	return data, err == nil
}

func (p *panel) serve(w http.ResponseWriter, r *http.Request, name string, data []byte) {
	contentType, ok := contentTypes[strings.ToLower(path.Ext(name))]
	if !ok {
		contentType = "application/octet-stream"
	}
	w.Header().Set("Content-Type", contentType)
	switch {
	case name == panelIndex:
		w.Header().Set("Cache-Control", "no-store")
	case strings.HasPrefix(name, panelAssetsDir+"/") && fingerprinted.MatchString(name):
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	default:
		w.Header().Set("Cache-Control", "no-cache")
	}
	http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(data))
}
