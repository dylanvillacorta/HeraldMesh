package main

import (
	"encoding/json"
	"html/template"
	"net/http"
	"strings"
)

type controlHandler struct {
	state *fakeState
}

func newControlMux(state *fakeState) *http.ServeMux {
	h := &controlHandler{state: state}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /{$}", h.handleIndex)
	mux.HandleFunc("GET /messages", h.handleListMessages)
	mux.HandleFunc("DELETE /messages", h.handleClearMessages)
	mux.HandleFunc("GET /behavior", h.handleListBehavior)
	mux.HandleFunc("POST /behavior", h.handleSetBehavior)
	mux.HandleFunc("PUT /behavior", h.handleSetBehavior)
	mux.HandleFunc("DELETE /behavior", h.handleClearBehavior)
	return mux
}

func (h *controlHandler) handleListMessages(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	msgs := h.state.listMessages(q.Get("channel"), q.Get("credential"), q.Get("target"))
	writeJSON(w, http.StatusOK, map[string]any{"messages": msgs})
}

func (h *controlHandler) handleClearMessages(w http.ResponseWriter, r *http.Request) {
	h.state.clearMessages()
	writeJSON(w, http.StatusOK, map[string]any{"cleared": true})
}

func (h *controlHandler) handleListBehavior(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"rules": h.state.listRules()})
}

func (h *controlHandler) handleSetBehavior(w http.ResponseWriter, r *http.Request) {
	var rule BehaviorRule
	if err := json.NewDecoder(r.Body).Decode(&rule); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "JSON inválido"})
		return
	}
	rule.Mode = strings.TrimSpace(rule.Mode)
	if !ValidModes[rule.Mode] {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "modo no soportado"})
		return
	}
	if rule.RetryAfter < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "retry_after inválido"})
		return
	}
	if rule.SMTPCode != 0 && (rule.SMTPCode < 400 || rule.SMTPCode > 599) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "smtp_code debe estar entre 400 y 599"})
		return
	}
	saved := h.state.setRule(rule)
	writeJSON(w, http.StatusOK, map[string]any{"rule": saved})
}

func (h *controlHandler) handleClearBehavior(w http.ResponseWriter, r *http.Request) {
	h.state.clearRules()
	writeJSON(w, http.StatusOK, map[string]any{"cleared": true})
}

var indexTmpl = template.Must(template.New("index").Parse(`<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>HeraldMesh · Canales falsos</title>
<style>
  body { font-family: system-ui, sans-serif; margin: 2rem; color: #1f2937; background: #f9fafb; }
  h1 { margin-bottom: 0.25rem; }
  .meta { color: #6b7280; margin-bottom: 1.5rem; }
  table { width: 100%; border-collapse: collapse; background: #fff; box-shadow: 0 1px 2px rgba(0,0,0,.05); }
  th, td { padding: 0.6rem 0.75rem; border-bottom: 1px solid #e5e7eb; text-align: left; vertical-align: top; }
  th { background: #f3f4f6; font-weight: 600; font-size: 0.85rem; }
  pre { margin: 0; white-space: pre-wrap; font-family: inherit; }
  .empty { padding: 1.5rem; color: #6b7280; background: #fff; border: 1px solid #e5e7eb; }
  .pill { display: inline-block; padding: 0.1rem 0.45rem; border-radius: 999px; font-size: 0.75rem; background: #e0e7ff; color: #3730a3; }
</style>
</head>
<body>
<h1>Canales falsos de HeraldMesh</h1>
<p class="meta">Mensajes recibidos: {{len .Messages}} · Reglas activas: {{len .Rules}}</p>
{{if .Messages}}
<table>
  <thead>
    <tr><th>#</th><th>Hora (UTC)</th><th>Canal</th><th>Destino</th><th>Asunto</th><th>Texto</th></tr>
  </thead>
  <tbody>
  {{range .Messages}}
    <tr>
      <td>{{.ID}}</td>
      <td>{{.ReceivedAt.Format "2006-01-02 15:04:05"}}</td>
      <td><span class="pill">{{.Channel}}</span>{{if .Security}} <small>{{.Security}}</small>{{end}}</td>
      <td>{{.Target}}</td>
      <td>{{.Subject}}</td>
      <td><pre>{{.Text}}</pre></td>
    </tr>
  {{end}}
  </tbody>
</table>
{{else}}
<div class="empty">Aún no se ha recibido ningún mensaje.</div>
{{end}}
</body>
</html>`))

func (h *controlHandler) handleIndex(w http.ResponseWriter, r *http.Request) {
	data := struct {
		Messages []RecordedMessage
		Rules    []BehaviorRule
	}{
		Messages: h.state.listMessages("", "", ""),
		Rules:    h.state.listRules(),
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_ = indexTmpl.Execute(w, data)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
