package adminapi

import (
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"
)

// contentSecurityPolicy solo permite el propio origen (P6).
const contentSecurityPolicy = "default-src 'self'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'; object-src 'none'"

type server struct {
	opts     Options
	logger   *slog.Logger
	now      func() time.Time
	sessions *sessionStore
	logins   loginLimiter
	panel    *panel

	// configMu evita que dos peticiones simultáneas pasen a la vez la
	// comprobación de nombre repetido o calculen las mismas rutas.
	configMu sync.Mutex
}

func newServer(opts Options) *server {
	s := &server{opts: opts, logger: opts.Logger, now: opts.Now}
	if s.logger == nil {
		s.logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if s.now == nil {
		s.now = time.Now
	}
	s.sessions = newSessionStore(s.now, s.logger)
	s.panel = newPanel(opts.Panel)
	return s
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Content-Security-Policy", contentSecurityPolicy)
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "no-referrer")

	isAPI := r.URL.Path == "/api" || strings.HasPrefix(r.URL.Path, "/api/")
	if isAPI {
		h.Set("Cache-Control", "no-store")
	}
	// P4: antes que nada, también en /api/setup y /api/login.
	if !allowedHost(r.Host) {
		s.writeError(w, r, "", errBadHost)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead && !sameOrigin(r) {
		s.writeError(w, r, "", errBadOrigin)
		return
	}
	if isAPI {
		s.serveAPI(w, r)
		return
	}
	s.panel.ServeHTTP(w, r)
}

// allowedHost indica si Host es localhost o una IP literal (P4). Un nombre puede ser de una página ajena
// que lo haga apuntar al panel; el navegador la trataría como el mismo origen, también al leer.
func allowedHost(hostport string) bool {
	host, _ := splitHostPort(hostport, "")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	_, err := netip.ParseAddr(host)
	return err == nil
}

// sameOrigin comprueba que haya una única cabecera Origin con el mismo host y
// puerto que Host (P4). El puerto omitido es el del esquema del origen.
func sameOrigin(r *http.Request) bool {
	values := r.Header.Values("Origin")
	if len(values) != 1 {
		return false
	}
	u, err := url.Parse(values[0])
	if err != nil || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
		return false
	}
	var defaultPort string
	switch u.Scheme {
	case "http":
		defaultPort = "80"
	case "https":
		defaultPort = "443"
	default:
		return false
	}
	originHost, originPort := splitHostPort(u.Host, defaultPort)
	host, port := splitHostPort(r.Host, defaultPort)
	return originHost != "" && strings.EqualFold(originHost, host) && originPort == port
}

func splitHostPort(hostport, defaultPort string) (host, port string) {
	if h, p, err := net.SplitHostPort(hostport); err == nil {
		if p == "" {
			p = defaultPort
		}
		return h, p
	}
	return strings.Trim(hostport, "[]"), defaultPort
}

// configured indica si el nodo ya pasó el asistente, aunque aún esté arrancando.
func (s *server) configured(rt *Runtime) bool {
	return rt != nil || s.opts.Setup == nil || s.opts.Setup.IsConfigured()
}

func (s *server) runtime() *Runtime {
	if s.opts.Runtime == nil {
		return nil
	}
	return s.opts.Runtime()
}
