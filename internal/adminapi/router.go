package adminapi

import (
	"encoding/json"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// request es una petición ya resuelta: ruta, parámetros, nodo y sesión.
type request struct {
	*http.Request
	rt        *Runtime
	params    []string
	sessionID string
	username  string
}

type access int

const (
	// accessSession exige un nodo configurado y una sesión vigente.
	accessSession access = iota
	// accessLogin exige un nodo configurado, sin sesión.
	accessLogin
	// accessSetup se atiende siempre.
	accessSetup
)

type route struct {
	method  string
	pattern string
	access  access
	handle  func(*server, http.ResponseWriter, *request) error
}

// routes es la tabla de contratos.md 2; «*» es un parámetro. No se usa
// http.ServeMux porque redirige rutas y responde 405 en texto.
var routes = []route{
	{http.MethodGet, "setup", accessSetup, (*server).getSetup},
	{http.MethodPost, "setup", accessSetup, (*server).postSetup},
	{http.MethodPost, "login", accessLogin, (*server).postLogin},
	{http.MethodGet, "session", accessSession, (*server).getSession},
	{http.MethodPost, "logout", accessSession, (*server).postLogout},

	{http.MethodGet, "clients", accessSession, (*server).listClients},
	{http.MethodPost, "clients", accessSession, (*server).createClient},
	{http.MethodGet, "clients/*", accessSession, (*server).getClient},
	{http.MethodPatch, "clients/*", accessSession, (*server).patchClient},
	{http.MethodDelete, "clients/*", accessSession, (*server).deleteClient},
	{http.MethodGet, "clients/*/tokens", accessSession, (*server).listTokens},
	{http.MethodPost, "clients/*/tokens", accessSession, (*server).createToken},
	{http.MethodPatch, "clients/*/tokens/*", accessSession, (*server).patchToken},
	{http.MethodDelete, "clients/*/tokens/*", accessSession, (*server).deleteToken},

	{http.MethodGet, "destinations", accessSession, (*server).listDestinations},
	{http.MethodPost, "destinations", accessSession, (*server).createDestination},
	{http.MethodGet, "destinations/*", accessSession, (*server).getDestination},
	{http.MethodPatch, "destinations/*", accessSession, (*server).patchDestination},
	{http.MethodDelete, "destinations/*", accessSession, (*server).deleteDestination},
	{http.MethodPost, "destinations/*/test", accessSession, (*server).testDestination},

	{http.MethodGet, "routes", accessSession, (*server).listRoutes},
	{http.MethodPut, "routes", accessSession, (*server).putRoutes},
	{http.MethodDelete, "routes/*", accessSession, (*server).deleteRoute},

	{http.MethodGet, "messages", accessSession, (*server).listMessages},
	{http.MethodGet, "messages/*", accessSession, (*server).getMessage},
	{http.MethodPost, "messages/*/retry", accessSession, (*server).retryMessage},

	{http.MethodGet, "cluster", accessSession, (*server).getCluster},
	{http.MethodPost, "cluster/nodes", accessSession, (*server).inviteNode},
	{http.MethodPatch, "cluster/nodes/*", accessSession, (*server).patchNode},
	{http.MethodDelete, "cluster/nodes/*", accessSession, (*server).removeNode},
	{http.MethodDelete, "cluster/invites/*", accessSession, (*server).deleteInvite},
	{http.MethodDelete, "cluster/conflicts/*", accessSession, (*server).deleteConflict},
	{http.MethodPost, "cluster/rejoin", accessSession, (*server).rejoinCluster},
	{http.MethodPut, "cluster/settings", accessSession, (*server).putSettings},
}

// findRoute resuelve la ruta sobre la forma escapada, para que un %2F dentro de
// un parámetro no se confunda con un separador.
func findRoute(r *http.Request) (*route, []string) {
	method := r.Method
	if method == http.MethodHead {
		method = http.MethodGet
	}
	escaped, ok := strings.CutPrefix(r.URL.EscapedPath(), "/api/")
	if !ok {
		return nil, nil
	}
	segments := strings.Split(escaped, "/")
	for i, seg := range segments {
		plain, err := url.PathUnescape(seg)
		if err != nil || plain == "" {
			return nil, nil
		}
		segments[i] = plain
	}
	for i := range routes {
		if routes[i].method != method {
			continue
		}
		if params, ok := matchPattern(routes[i].pattern, segments); ok {
			return &routes[i], params
		}
	}
	return nil, nil
}

func matchPattern(pattern string, segments []string) (params []string, ok bool) {
	parts := strings.Split(pattern, "/")
	if len(parts) != len(segments) {
		return nil, false
	}
	for i, part := range parts {
		if part == "*" {
			params = append(params, segments[i])
		} else if part != segments[i] {
			return nil, false
		}
	}
	return params, true
}

func (s *server) serveAPI(w http.ResponseWriter, r *http.Request) {
	rt, params := findRoute(r)
	pattern := ""
	if rt != nil {
		pattern = "/api/" + rt.pattern
	}
	defer func() {
		cause := recover()
		if cause == nil {
			return
		}
		if cause == http.ErrAbortHandler {
			panic(cause)
		}
		// El valor del pánico puede llevar datos de la petición: solo se registra dónde fue (G2).
		s.logger.Error("pánico en la API privada", "route", pattern, "stack", string(debug.Stack()))
		s.writeError(w, r, pattern, errInternal)
	}()
	if err := s.dispatch(w, r, rt, params); err != nil {
		s.writeError(w, r, pattern, err)
	}
}

// dispatch aplica el orden de contratos.md 2: nodo sin configurar, sesión y, por
// último, si la ruta existe.
func (s *server) dispatch(w http.ResponseWriter, r *http.Request, rt *route, params []string) error {
	req := &request{Request: r, rt: s.runtime(), params: params}
	if rt != nil && rt.access == accessSetup {
		return rt.handle(s, w, req)
	}
	if !s.configured(req.rt) {
		return errNotConfigured
	}
	if req.rt == nil {
		return errStarting
	}
	if rt != nil && rt.access == accessLogin {
		return rt.handle(s, w, req)
	}
	if !s.authenticate(req) {
		return errUnauthorized
	}
	if rt == nil {
		return notFound("Esa ruta de la API no existe.")
	}
	return rt.handle(s, w, req)
}

// authenticate comprueba la sesión y que su administrador siga existiendo.
func (s *server) authenticate(req *request) bool {
	cookie, err := req.Cookie(sessionCookieName)
	if err != nil {
		return false
	}
	adminID, ok := s.sessions.lookup(req.rt.Store, cookie.Value)
	if !ok {
		return false
	}
	rec, ok := req.rt.State.Snapshot().Record(model.KindAdmin, adminID)
	if !ok || rec.Deleted {
		return false
	}
	var admin model.AdminData
	if err := json.Unmarshal(rec.Data, &admin); err != nil {
		return false
	}
	req.sessionID = cookie.Value
	req.username = admin.Username
	return true
}
