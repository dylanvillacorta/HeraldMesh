package adminapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/setup"
)

// path rellena los parámetros de una ruta de la tabla.
func (rt route) path(params ...string) string {
	out := "/api/" + rt.pattern
	for _, p := range params {
		out = strings.Replace(out, "*", p, 1)
	}
	return strings.ReplaceAll(out, "*", "x")
}

// Toda ruta con sesión responde 401 sin ella, exista o no el recurso.
func TestEveryRouteNeedsSession(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	open := map[string]bool{"GET setup": true, "POST setup": true, "POST login": true}
	for _, rt := range routes {
		if isOpen := rt.access != accessSession; isOpen != open[rt.method+" "+rt.pattern] {
			t.Errorf("%s %s: acceso %d", rt.method, rt.pattern, rt.access)
		}
		if rt.access == accessSession {
			n.do(rt.method, rt.path(), object{}, noSession).wantError(http.StatusUnauthorized, "unauthorized", "")
		}
	}
	// Una ruta desconocida no se distingue de una conocida sin sesión.
	n.do("GET", "/api/no-existe", nil, noSession).wantError(http.StatusUnauthorized, "unauthorized", "")
	n.do("GET", "/api", nil, noSession).wantError(http.StatusUnauthorized, "unauthorized", "")
}

func TestUnconfiguredNode_S6(t *testing.T) {
	t.Parallel()
	n := startUnconfigured(t, "n1")
	for _, rt := range routes {
		if rt.access != accessSetup {
			n.do(rt.method, rt.path(), object{}).wantError(http.StatusConflict, "not_configured", "")
		}
	}
	n.do("GET", "/api/no-existe", nil).wantError(http.StatusConflict, "not_configured", "")
}

// P4: sin un Origin propio, ninguna escritura llega a su manejador.
func TestOrigin_P4(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	for _, rt := range routes {
		if rt.method == http.MethodGet {
			continue
		}
		n.do(rt.method, rt.path(), object{}, noOrigin).wantError(http.StatusForbidden, "bad_origin", "")
		n.do(rt.method, rt.path(), object{}, func(c *call) { c.header.Set("Origin", "http://malo.test") }).
			wantError(http.StatusForbidden, "bad_origin", "")
	}
	n.do("POST", "/index.html", nil, noOrigin).wantError(http.StatusForbidden, "bad_origin", "")
	n.do("POST", "/api/no-existe", nil, noOrigin).wantError(http.StatusForbidden, "bad_origin", "")
	// Leer no lo exige.
	n.do("GET", "/api/session", nil).want(http.StatusOK)

	for _, tc := range []struct {
		host   string
		origin []string
		want   bool
	}{
		{"n1.test:8081", []string{"http://n1.test:8081"}, true},
		{"N1.test:8081", []string{"http://n1.TEST:8081"}, true},
		{"n1.test", []string{"https://n1.test"}, true},
		{"n1.test:443", []string{"https://n1.test"}, true},
		{"n1.test", []string{"http://n1.test:80"}, true},
		{"[::1]:8081", []string{"http://[::1]:8081"}, true},
		{"[::1]", []string{"http://[::1]"}, true},
		{"n1.test:8081", []string{"http://n1.test"}, false},
		{"n1.test:8081", []string{"http://n1.test:8082"}, false},
		{"n1.test", []string{"http://n1.test:443"}, false},
		{"n1.test:8081", []string{"http://n1.test.malo.com:8081"}, false},
		{"n1.test:8081", []string{"http://malo.com@n1.test:8081"}, false},
		{"n1.test:8081", []string{"http://n1.test:8081/ruta"}, false},
		{"n1.test:8081", []string{"n1.test:8081"}, false},
		{"n1.test:8081", []string{"ftp://n1.test:8081"}, false},
		{"n1.test:8081", []string{"null"}, false},
		{"n1.test:8081", []string{""}, false},
		{"n1.test:8081", nil, false},
		{"n1.test:8081", []string{"http://n1.test:8081", "http://malo.com"}, false},
		{"", []string{"http://"}, false},
	} {
		r := httptest.NewRequest("POST", "/api/login", nil)
		r.Host = tc.host
		r.Header["Origin"] = tc.origin
		if got := sameOrigin(r); got != tc.want {
			t.Errorf("Host %q y Origin %q: %v", tc.host, tc.origin, got)
		}
	}
}

// P4: con un nombre que no sea localhost no se atiende nada, tampoco al leer: así una página ajena no
// puede hacer que su dominio apunte al panel.
func TestHost_P4(t *testing.T) {
	t.Parallel()
	const bad = "panel.malo.com:8081"
	withHost := func(host string) callOption {
		return func(c *call) {
			c.host = host
			if c.header.Get("Origin") != "" {
				c.header.Set("Origin", "http://"+host)
			}
		}
	}
	n := startNode(t, "n1")
	for _, rt := range routes {
		n.do(rt.method, rt.path(), object{}, withHost(bad)).wantError(http.StatusForbidden, "bad_origin", "")
	}
	for _, path := range []string{"/", "/index.html", "/assets/no-existe.js", "/api", "/api/no-existe"} {
		for _, method := range []string{"GET", "HEAD", "OPTIONS", "POST"} {
			n.do(method, path, nil, withHost(bad)).wantError(http.StatusForbidden, "bad_origin", "")
		}
	}

	for host, want := range map[string]int{
		"localhost": 200, "LocalHost:8081": 200, "127.0.0.1": 200, "127.0.0.1:8081": 200, "10.0.0.7:80": 200,
		"[::1]": 200, "[::1]:8081": 200, "[fd00::7]:8081": 200,
		"": 403, ":8081": 403, "panel": 403, "localhost.malo.com": 403, "malo.localhost:8081": 403,
		"127.0.0.1.malo.com:8081": 403, "127.0.0.1.nip.io": 403, "[malo.com]:8081": 403, "127.0.0.1@malo.com": 403,
	} {
		if got := n.do("GET", "/api/session", nil, withHost(host)); got.status != want {
			t.Errorf("Host %q: código %d, se esperaba %d", host, got.status, want)
		}
	}

	// Se rechaza antes de contar el intento: si no, cualquier página podría bloquear el acceso.
	login := object{"username": testUser, "password": "contraseña equivocada"}
	for range 2 * maxFailedLogins {
		n.do("POST", "/api/login", login, noSession, withHost(bad)).wantError(http.StatusForbidden, "bad_origin", "")
	}
	n.login()

	u := startUnconfigured(t, "n1")
	code := u.setup.CurrentCode()
	for range 2 * setup.MaxFailedCodeAttempts {
		u.do("POST", "/api/setup", object{"code": "MALO-0000", "mode": "create"}, withHost(bad)).
			wantError(http.StatusForbidden, "bad_origin", "")
	}
	if u.setup.CurrentCode() != code {
		t.Error("los intentos desde otro nombre cambiaron el código")
	}
}

func TestUnknownRoutes(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	client := n.newClient("Servidores")
	for _, tc := range [][2]string{
		{"GET", "/api"},
		{"GET", "/api/"},
		{"GET", "/api/no-existe"},
		{"GET", "/api/clients/"},
		{"GET", "/api//clients"},
		{"GET", "/api/clients/" + client + "/"},
		{"GET", "/api/clients/" + client + "/otra"},
		{"GET", "/api/clients%2F" + client},
		{"GET", "/api/./clients"},
		{"PUT", "/api/clients/" + client},
		{"GET", "/api/logout"},
		{"DELETE", "/api/setup"},
		{"OPTIONS", "/api/clients"},
	} {
		n.do(tc[0], tc[1], nil).wantError(http.StatusNotFound, "not_found", "")
	}
	// HEAD se atiende como GET.
	n.do("HEAD", "/api/clients", nil).want(http.StatusOK)
}

// fixture son los recursos que necesitan las rutas con parámetros.
type fixture struct{ client, token, destination, route string }

func (n *testNode) fixture() fixture {
	n.t.Helper()
	var f fixture
	f.client = n.newClient("Servidores")
	f.token = n.newToken(f.client)
	f.destination = n.newTelegram("Guardia")
	f.route = n.setRoutes(f.token, "alertas", f.destination)[0]["id"].(string)
	return f
}

// Un cuerpo ilegible o con un campo de otro tipo es 400; un valor inválido, 422.
func TestInvalidBodies(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	f := n.fixture()
	for _, tc := range []struct {
		method, path string
		wrongTypes   []string
	}{
		{"POST", "/api/login", []string{`{"username":1}`, `{"password":["x"]}`}},
		{"POST", "/api/clients", []string{`{"name":7}`, `{"name":{}}`}},
		{"PATCH", "/api/clients/" + f.client, []string{`{"name":true}`, `{"enabled":"sí"}`, `{"enabled":1}`}},
		{"POST", "/api/clients/" + f.client + "/tokens", []string{`{"rate_limit":"60"}`, `{"rate_limit":1.5}`, `{"rate_limit":99999999999999999999}`}},
		{"PATCH", "/api/clients/" + f.client + "/tokens/" + f.token, []string{`{"rate_limit":"60"}`, `{"enabled":0}`}},
		{"POST", "/api/destinations", []string{
			`{"name":1,"type":"telegram"}`, `{"type":3}`, `{"type":"telegram","config":"x"}`, `{"type":"telegram","config":[]}`,
			`{"type":"telegram","config":{"chat_id":-1001234}}`, `{"type":"email","config":{"port":"587"}}`,
			`{"type":"email","config":{"to":"a@ejemplo.com"}}`, `{"type":"telegram","secrets":{"bot_token":1}}`, `{"type":"telegram","secrets":"x"}`,
		}},
		{"PATCH", "/api/destinations/" + f.destination, []string{
			`{"name":1}`, `{"enabled":"no"}`, `{"config":3}`, `{"config":{"chat_id":5}}`, `{"secrets":{"bot_token":false}}`, `{"type":1}`,
		}},
		{"PUT", "/api/routes", []string{`{"token_id":1}`, `{"category":1}`, `{"destination_ids":"x"}`, `{"destination_ids":[1]}`}},
		{"POST", "/api/cluster/nodes", []string{`{"id":2}`, `{"url":2}`, `{"rejoin":"sí"}`}},
		{"PATCH", "/api/cluster/nodes/n1", []string{`{"url":2}`, `{"enabled":"no"}`}},
		{"POST", "/api/cluster/rejoin", []string{`{"invite":3}`}},
		{"PUT", "/api/cluster/settings", []string{`{"history_days":"30"}`, `{"history_days":1.5}`}},
	} {
		malformed := []string{"", "   ", "{", `{"a":1}{"b":2}`, "[]", "null", `"texto"`, "7", "{\"name\":\"\xff\"}", `{"relleno":"` + strings.Repeat("a", maxBodyBytes) + `"}`}
		for _, body := range append(malformed, tc.wrongTypes...) {
			n.do(tc.method, tc.path, body).wantError(http.StatusBadRequest, "invalid_json", "")
		}
	}

	un := startUnconfigured(t, "n2")
	for _, body := range []string{"", "[]", `{"code":1}`, `{"password":1}`, `{"url":1}`, `{"relleno":"` + strings.Repeat("a", maxBodyBytes) + `"}`} {
		un.do("POST", "/api/setup", body).wantError(http.StatusBadRequest, "invalid_json", "")
	}
	// Los campos que no conoce se ignoran, y el tamaño máximo es exacto.
	head, tail := `{"name":"Justo","relleno":"`, `"}`
	n.do("POST", "/api/clients", head+strings.Repeat("a", maxBodyBytes-len(head)-len(tail))+tail).want(http.StatusCreated)
}

// S3: en solo lectura se puede entrar y ver, y cada escritura lo dice.
func TestReadOnlyNode_S3(t *testing.T) {
	t.Parallel()
	first := startNode(t, "n1")
	f := first.fixture()
	conflict := first.newConflict("Servidores A")
	old := first.rt()
	old.Cluster.Stop()
	kr := must(keyring.LoadFile(first.dir + "/" + keyring.FileName))
	local, ok, err := old.Store.LoadLocal()
	if err != nil || !ok {
		t.Fatal("sin identidad local", err)
	}
	priv := must(kr.Decrypt("local", local.PrivateKeyEnc))
	if err := old.Store.Close(); err != nil {
		t.Fatal(err)
	}

	n := newTestNode(t, "n1")
	n.dir = first.dir
	st := n.openStore(kr, true)
	node := n.newCluster(kr, priv, st, must(st.LoadRecords()))
	node.Cluster.Start(t.Context())
	n.setup = must(setup.New(setup.Options{DataDir: n.dir, Logger: n.logger, Now: n.clock.Now, Configured: true}))
	n.run(node)
	n.serve()
	n.login()
	n.do("GET", "/api/session", nil).want(http.StatusOK)

	if got := pluck(t, n.do("GET", "/api/clients", nil).want(http.StatusOK).object()["clients"], "name"); len(got) != 1 {
		t.Fatalf("clientes %v", got)
	}
	status := n.do("GET", "/api/cluster", nil).want(http.StatusOK).object()
	disk := status["disk"].(object)
	if disk["ok"] != false || disk["read_only"] != true || disk["error"] == nil {
		t.Errorf("disco %v", disk)
	}
	if codes := pluck(t, status["warnings"], "code"); len(codes) != 1 || codes[0] != "read_only" {
		t.Errorf("avisos %v", codes)
	}

	for _, tc := range []struct {
		method, path string
		body         any
	}{
		{"POST", "/api/clients", object{"name": "Nuevo"}},
		{"PATCH", "/api/clients/" + f.client, object{"name": "Otro"}},
		{"DELETE", "/api/clients/" + f.client, nil},
		{"POST", "/api/clients/" + f.client + "/tokens", object{}},
		{"PATCH", "/api/clients/" + f.client + "/tokens/" + f.token, object{"enabled": false}},
		{"DELETE", "/api/clients/" + f.client + "/tokens/" + f.token, nil},
		{"POST", "/api/destinations", telegramBody("Otro")},
		{"PATCH", "/api/destinations/" + f.destination, object{"enabled": false}},
		{"DELETE", "/api/destinations/" + f.destination, nil},
		{"PUT", "/api/routes", object{"token_id": f.token, "category": "alertas", "destination_ids": []string{}}},
		{"DELETE", "/api/routes/" + f.route, nil},
		{"POST", "/api/cluster/nodes", object{"id": "n2", "url": "https://n2.test"}},
		{"PATCH", "/api/cluster/nodes/n1", object{"enabled": false}},
		{"DELETE", "/api/cluster/nodes/n2", nil},
		{"DELETE", "/api/cluster/conflicts/" + conflict, nil},
		{"POST", "/api/cluster/rejoin", object{"invite": "hm1_x"}},
		{"PUT", "/api/cluster/settings", object{"history_days": 7}},
	} {
		n.do(tc.method, tc.path, tc.body).wantError(http.StatusConflict, "read_only", "")
	}
	n.do("POST", "/api/destinations/"+f.destination+"/test", nil).want(http.StatusOK)
	n.do("POST", "/api/logout", nil).want(http.StatusNoContent)
	n.do("GET", "/api/session", nil).wantError(http.StatusUnauthorized, "unauthorized", "")
}

// R9: si el disco falla, el error lo dice y no cambia nada en memoria.
func TestStorageFailure_R9(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	f := n.fixture()
	n.invite("n3")
	conflict := n.newConflict("Servidores A")
	before := map[string]string{}
	views := []string{"/api/clients", "/api/destinations", "/api/routes"}
	for _, view := range views {
		before[view] = string(n.do("GET", view, nil).want(http.StatusOK).body)
	}
	for _, table := range []string{"nodes", "clients", "tokens", "destinations", "routes", "local", "invites", "conflicts"} {
		n.failWrites(table)
	}
	for _, tc := range []struct {
		method, path string
		body         any
	}{
		{"POST", "/api/clients", object{"name": "Nuevo"}},
		{"PATCH", "/api/clients/" + f.client, object{"name": "Otro"}},
		{"DELETE", "/api/clients/" + f.client, nil},
		{"POST", "/api/clients/" + f.client + "/tokens", object{}},
		{"PATCH", "/api/clients/" + f.client + "/tokens/" + f.token, object{"enabled": false}},
		{"DELETE", "/api/clients/" + f.client + "/tokens/" + f.token, nil},
		{"POST", "/api/destinations", telegramBody("Otro")},
		{"PATCH", "/api/destinations/" + f.destination, object{"enabled": false}},
		{"DELETE", "/api/destinations/" + f.destination, nil},
		{"PUT", "/api/routes", object{"token_id": f.token, "category": "alertas", "destination_ids": []string{}}},
		{"DELETE", "/api/routes/" + f.route, nil},
		{"POST", "/api/cluster/nodes", object{"id": "n2", "url": "https://n2.test"}},
		{"PATCH", "/api/cluster/nodes/n1", object{"enabled": false}},
		{"DELETE", "/api/cluster/invites/n3", nil},
		{"DELETE", "/api/cluster/conflicts/" + conflict, nil},
		{"PUT", "/api/cluster/settings", object{"history_days": 7}},
	} {
		n.do(tc.method, tc.path, tc.body).wantError(http.StatusInsufficientStorage, "storage_failed", "")
	}
	for _, view := range views {
		if after := string(n.do("GET", view, nil).want(http.StatusOK).body); after != before[view] {
			t.Errorf("%s cambió sin poder guardarse:\n%s\n%s", view, before[view], after)
		}
	}
	status := n.do("GET", "/api/cluster", nil).want(http.StatusOK).object()
	if status["settings"].(object)["history_days"] != float64(model.DefaultHistoryDays) {
		t.Errorf("ajustes %v", status["settings"])
	}
	if len(objects(t, status["invites"])) != 1 || len(objects(t, status["conflicts"])) != 1 {
		t.Errorf("invitaciones %v y conflictos %v", status["invites"], status["conflicts"])
	}
	if !strings.Contains(n.logs.String(), `"route":"/api/clients/*/tokens/*"`) {
		t.Error("el fallo de disco no quedó registrado por su ruta")
	}
}

// Un fallo inesperado responde 500 en JSON sin contar qué pasó.
func TestInternalError(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	rt := *n.rt()
	defer n.running.Store(n.rt())

	broken := rt
	broken.Engine = nil
	n.running.Store(&broken)
	n.do("GET", "/api/cluster", nil).wantError(http.StatusInternalServerError, "internal", "")
	if !strings.Contains(n.logs.String(), "getCluster") {
		t.Error("el pánico no dejó rastro en el registro")
	}

	n.running.Store(&rt)
	if err := rt.Store.Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/api/messages", "/api/messages/0123"} {
		res := n.do("GET", path, nil).wantError(http.StatusInternalServerError, "internal", "")
		if strings.Contains(string(res.body), "sql") {
			t.Errorf("%s cuenta el fallo interno: %s", path, res.body)
		}
	}
	n.do("POST", "/api/messages/0123/retry", nil).wantError(http.StatusInternalServerError, "internal", "")
	n.do("DELETE", "/api/cluster/conflicts/x", nil).wantError(http.StatusInternalServerError, "internal", "")
}
