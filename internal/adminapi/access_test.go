package adminapi

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/setup"
)

func TestSetupCreate(t *testing.T) {
	t.Parallel()
	n := startUnconfigured(t, "n1")
	if got := n.do("GET", "/api/setup", nil).want(http.StatusOK).object(); len(got) != 1 || got["configured"] != false {
		t.Fatalf("estado inicial %v", got)
	}

	valid := func(changes object) object {
		body := object{
			"code": n.setup.CurrentCode(), "mode": "create", "username": testUser, "password": testPassword,
			"node_id": "n1", "url": "https://n1.test/",
		}
		for k, v := range changes {
			body[k] = v
		}
		return body
	}
	for _, tc := range []struct {
		name   string
		change object
		status int
		code   string
		field  string
	}{
		{"código equivocado", object{"code": "AAAA-AAAA"}, 401, "invalid_setup_code", "code"},
		{"sin código", object{"code": nil}, 401, "invalid_setup_code", "code"},
		{"modo desconocido", object{"mode": "otro"}, 422, "validation", "mode"},
		{"modo desconocido y código equivocado", object{"mode": "otro", "code": "AAAA-AAAA"}, 401, "invalid_setup_code", "code"},
		{"sin usuario", object{"username": " "}, 422, "validation", "username"},
		{"usuario largo", object{"username": strings.Repeat("a", 65)}, 422, "validation", "username"},
		{"contraseña corta", object{"password": "once letras"}, 422, "validation", "password"},
		{"contraseña larga", object{"password": strings.Repeat("a", 129)}, 422, "validation", "password"},
		{"nombre de nodo inválido", object{"node_id": "N_1"}, 422, "validation", "node_id"},
		{"dirección con ruta", object{"url": "https://n1.test/panel"}, 422, "validation", "url"},
		{"http hacia un dominio público", object{"url": "http://n1.ejemplo.com"}, 422, "validation", "url"},
	} {
		n.do("POST", "/api/setup", valid(tc.change)).wantError(tc.status, tc.code, tc.field)
	}

	// Entrega única de cluster.key.
	res := n.do("POST", "/api/setup", valid(nil), deliversSecret).want(http.StatusCreated)
	body := res.object()
	wantKeys(t, body, "node_id", "username", "key_file")
	keyFile := body["key_file"].(object)
	wantKeys(t, keyFile, "name", "content")
	onDisk, err := os.ReadFile(filepath.Join(n.dir, keyring.FileName))
	if err != nil {
		t.Fatal(err)
	}
	if body["node_id"] != "n1" || body["username"] != testUser || keyFile["name"] != "heraldmesh-n1-cluster.key" {
		t.Fatalf("respuesta %v", body)
	}
	if keyFile["content"] != string(onDisk) {
		t.Fatal("key_file.content no es el contenido exacto de cluster.key")
	}
	node, ok := n.rt().State.Snapshot().NodeByID("n1")
	if !ok || node.Data.URL == nil || *node.Data.URL != "https://n1.test" {
		t.Fatalf("nodo guardado %+v", node.Data)
	}

	// La cookie del asistente ya es una sesión válida.
	n.useCookie(res)
	n.do("GET", "/api/session", nil).want(http.StatusOK)
	if got := n.do("GET", "/api/setup", nil).want(http.StatusOK).object(); got["configured"] != true {
		t.Fatalf("estado final %v", got)
	}
	n.do("POST", "/api/setup", valid(nil)).wantError(http.StatusConflict, "already_configured", "")

	// La contraseña guardada con los parámetros de P2 sirve para entrar.
	n.do("POST", "/api/login", object{"username": testUser, "password": testPassword}, noSession).want(http.StatusOK)
	n.do("POST", "/api/login", object{"username": testUser, "password": "otra contraseña"}, noSession).
		wantError(http.StatusUnauthorized, "invalid_credentials", "")
}

func TestSetupCreateWithoutURL(t *testing.T) {
	t.Parallel()
	n := startUnconfigured(t, "n1")
	n.do("POST", "/api/setup", object{
		"code": strings.ToLower(n.setup.CurrentCode()), "mode": "create", "username": testUser,
		"password": testPassword, "node_id": "n1", "url": nil,
	}, deliversSecret).want(http.StatusCreated)
	node, ok := n.rt().State.Snapshot().NodeByID("n1")
	if !ok || node.Data.URL != nil {
		t.Fatalf("nodo guardado %+v", node.Data)
	}
}

// P1: tras diez fallos el código anterior deja de valer.
func TestSetupCodeRotates_P1(t *testing.T) {
	t.Parallel()
	n := startUnconfigured(t, "n1")
	old := n.setup.CurrentCode()
	attempt := func(code string) reply {
		return n.do("POST", "/api/setup", object{"code": code, "mode": "create"})
	}
	for range setup.MaxFailedCodeAttempts {
		attempt("AAAA-AAAA").wantError(http.StatusUnauthorized, "invalid_setup_code", "code")
	}
	attempt(old).wantError(http.StatusUnauthorized, "invalid_setup_code", "code")
	attempt(n.setup.CurrentCode()).wantError(http.StatusUnprocessableEntity, "validation", "username")
}

func TestSetupStorageFailure(t *testing.T) {
	t.Parallel()
	n := newTestNode(t, "n1")
	// Un archivo donde debería estar la carpeta de datos.
	n.dir = filepath.Join(n.dir, "datos")
	if err := os.WriteFile(n.dir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	n.setup = must(setup.New(setup.Options{DataDir: n.dir, Logger: n.logger, Now: n.clock.Now, HTTPClient: n.net.client()}))
	n.serve()
	res := n.do("POST", "/api/setup", object{
		"code": n.setup.CurrentCode(), "mode": "create", "username": testUser, "password": testPassword, "node_id": "n1",
	}).wantError(http.StatusInsufficientStorage, "storage_failed", "")
	if strings.Contains(string(res.body), filepath.Base(filepath.Dir(n.dir))) {
		t.Errorf("la respuesta revela rutas del servidor: %s", res.body)
	}
	if got := n.do("GET", "/api/setup", nil).want(http.StatusOK).object(); got["configured"] != false {
		t.Fatal("un fallo de disco dejó el nodo configurado")
	}
}

func TestSetupJoin(t *testing.T) {
	t.Parallel()
	nw := newNetwork(newClock())
	n1 := startNode(t, "n1", onNetwork(nw))
	n2 := startUnconfigured(t, "n2", onNetwork(nw))
	invite := n1.invite("n2")
	n2.addLogSecrets(invite)
	join := func(code string, options ...callOption) reply {
		return n2.do("POST", "/api/setup", object{"code": n2.setup.CurrentCode(), "mode": "join", "invite": code}, options...)
	}

	n2.do("POST", "/api/setup", object{"code": "AAAA-AAAA", "mode": "join", "invite": invite}).
		wantError(http.StatusUnauthorized, "invalid_setup_code", "code")
	for _, bad := range []string{"", "hm1_", "hm1_%%%", "otra cosa", invite[:len(invite)-6]} {
		join(bad).wantError(http.StatusUnprocessableEntity, "invalid_invite", "invite")
	}
	// Un código bien escrito que el nodo que invita ya no reconoce.
	stale := invite
	invite = n1.invite("n2")
	n2.addLogSecrets(invite)
	join(stale).wantError(http.StatusUnprocessableEntity, "join_failed", "")
	// El nodo que invita no responde.
	inviter := n1.rt().Cluster
	nw.set("n1.test", nil)
	join(invite).wantError(http.StatusUnprocessableEntity, "join_failed", "")
	nw.set("n1.test", inviter)

	res := join(" " + invite + "\n").want(http.StatusOK)
	wantJSON(t, res.object(), `{"node_id":"n2","nodes":["n1","n2"]}`)
	if len(res.header.Values("Set-Cookie")) != 0 {
		t.Error("unirse no debe iniciar sesión")
	}
	join(invite).wantError(http.StatusConflict, "already_configured", "")

	// Se entra con el usuario del clúster, y la sesión de n1 no vale en n2 (P3).
	n2.do("GET", "/api/session", nil, withCookie(n1.cookie)).wantError(http.StatusUnauthorized, "unauthorized", "")
	n2.login()
	wantJSON(t, n2.do("GET", "/api/session", nil).want(http.StatusOK).object(), `{"username":"operador","node_id":"n2"}`)
}

// Entre el final del asistente y el arranque del nodo hay un instante sin Runtime.
func TestConfiguredButStarting(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	rt := n.running.Swap(nil)
	defer n.running.Store(rt)
	if got := n.do("GET", "/api/setup", nil).want(http.StatusOK).object(); got["configured"] != true {
		t.Fatalf("estado %v", got)
	}
	n.do("GET", "/api/clients", nil).wantError(http.StatusInternalServerError, "internal", "")
	n.do("POST", "/api/login", object{"username": testUser, "password": testPassword}).
		wantError(http.StatusInternalServerError, "internal", "")
	n.do("POST", "/api/setup", object{"code": "AAAA-AAAA", "mode": "create"}).
		wantError(http.StatusConflict, "already_configured", "")
}

func TestLogin(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	res := n.do("POST", "/api/login", object{"username": " " + testUser + " ", "password": testPassword}, noSession).want(http.StatusOK)
	wantJSON(t, res.object(), `{"username":"operador","node_id":"n1"}`)
	c := res.sessionCookie()
	n.addSecrets(c.Value)
	if !c.HttpOnly || c.SameSite != http.SameSiteStrictMode || c.Path != "/" || c.MaxAge != 0 || !c.Expires.IsZero() {
		t.Errorf("P3: cookie %+v", c)
	}
	if again := n.do("POST", "/api/login", object{"username": testUser, "password": testPassword}, noSession).sessionCookie(); again.Value == c.Value {
		t.Error("P3: dos inicios de sesión comparten ID")
	}

	wrongPassword := n.do("POST", "/api/login", object{"username": testUser, "password": "no es esta clave"}, noSession).
		wantError(http.StatusUnauthorized, "invalid_credentials", "")
	wrongUser := n.do("POST", "/api/login", object{"username": "nadie", "password": testPassword}, noSession).
		wantError(http.StatusUnauthorized, "invalid_credentials", "")
	if string(wrongPassword.body) != string(wrongUser.body) {
		t.Error("P5: la respuesta distingue un usuario inexistente de una contraseña errónea")
	}
	if len(wrongUser.header.Values("Set-Cookie")) != 0 {
		t.Error("un inicio de sesión fallido entrega cookie")
	}
	n.do("POST", "/api/login", object{}, noSession).wantError(http.StatusUnauthorized, "invalid_credentials", "")
}

// P5: diez fallos por minuto en el nodo; después, 429 con Retry-After.
func TestLoginBruteForce_P5(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	good := object{"username": testUser, "password": testPassword}
	bad := object{"username": testUser, "password": "no es esta clave"}
	for i := range maxFailedLogins {
		// Los aciertos no cuentan como fallos ni los borran.
		n.do("POST", "/api/login", good, noSession).want(http.StatusOK)
		n.do("POST", "/api/login", bad, noSession).wantError(http.StatusUnauthorized, "invalid_credentials", "")
		if i == 0 {
			n.clock.Advance(20 * time.Second)
		}
	}
	res := n.do("POST", "/api/login", good, noSession).wantError(http.StatusTooManyRequests, "rate_limited", "")
	if got := res.header.Get("Retry-After"); got != "40" {
		t.Errorf("Retry-After = %q, se esperaba 40", got)
	}
	// La sesión que ya estaba abierta sigue valiendo.
	n.do("GET", "/api/session", nil).want(http.StatusOK)

	n.clock.Advance(39 * time.Second)
	n.do("POST", "/api/login", good, noSession).wantError(http.StatusTooManyRequests, "rate_limited", "")
	n.clock.Advance(time.Second)
	n.do("POST", "/api/login", bad, noSession).wantError(http.StatusUnauthorized, "invalid_credentials", "")
	n.do("POST", "/api/login", good, noSession).wantError(http.StatusTooManyRequests, "rate_limited", "")
	n.clock.Advance(time.Minute)
	n.do("POST", "/api/login", good, noSession).want(http.StatusOK)
}

// P5: los intentos en curso también cuentan; si no, una ráfaga simultánea
// pasaría entera antes del primer fallo.
func TestLoginBurst_P5(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	const attempts = 60
	codes := make(chan int, attempts)
	var wg sync.WaitGroup
	for range attempts {
		wg.Go(func() {
			codes <- n.do("POST", "/api/login", object{"username": testUser, "password": "no es esta clave"}, noSession).status
		})
	}
	wg.Wait()
	close(codes)
	total := map[int]int{}
	for code := range codes {
		total[code]++
	}
	if total[http.StatusUnauthorized] != maxFailedLogins || total[http.StatusTooManyRequests] != attempts-maxFailedLogins {
		t.Fatalf("respuestas %v", total)
	}
}

func TestLoginLimiter(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	var l loginLimiter
	for range maxFailedLogins {
		if _, ok := l.begin(now); !ok {
			t.Fatal("rechazó un intento dentro del límite")
		}
	}
	if wait, ok := l.begin(now); ok || wait != 1 {
		t.Fatalf("con diez en curso: espera %d, permitido %v", wait, ok)
	}
	l.end(now, false)
	if _, ok := l.begin(now); !ok {
		t.Fatal("un acierto no devolvió su sitio")
	}
	for range maxFailedLogins {
		l.end(now, true)
	}
	if wait, ok := l.begin(now.Add(500 * time.Millisecond)); ok || wait != 60 {
		t.Fatalf("tras diez fallos: espera %d, permitido %v", wait, ok)
	}
	// Un reloj que retrocede no alarga el bloqueo.
	if _, ok := l.begin(now.Add(-time.Hour)); !ok {
		t.Fatal("el bloqueo dura más de un minuto si el reloj retrocede")
	}
}

// P5: sin t.Parallel, para que otras pruebas no alteren los tiempos.
func TestUnknownUserTakesAsLong_P5(t *testing.T) {
	n := startNode(t, "n1")
	hash := must(setup.HashPassword(testPassword))
	fastest := func(fn func()) time.Duration {
		best := time.Hour
		for range 2 {
			start := time.Now()
			fn()
			best = min(best, time.Since(start))
		}
		return best
	}
	real := fastest(func() { _, _ = setup.VerifyPassword("no es esta clave", hash) })
	unknown := fastest(func() {
		n.do("POST", "/api/login", object{"username": "nadie", "password": "no es esta clave"}, noSession).
			wantError(http.StatusUnauthorized, "invalid_credentials", "")
	})
	if unknown < real/3 {
		t.Errorf("un usuario inexistente tarda %v y una contraseña errónea %v", unknown, real)
	}
}

func TestSession_P3(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	wantJSON(t, n.do("GET", "/api/session", nil).want(http.StatusOK).object(), `{"username":"operador","node_id":"n1"}`)

	for name, option := range map[string]callOption{
		"sin cookie":        noSession,
		"cookie vacía":      withCookie(""),
		"cookie inventada":  withCookie(strings.Repeat("A", 43)),
		"cookie deforme":    withCookie("' OR 1=1 --"),
		"hash en vez de ID": withCookie(hashSessionID(n.cookie)),
	} {
		t.Log(name)
		n.do("GET", "/api/session", nil, option).wantError(http.StatusUnauthorized, "unauthorized", "")
	}

	if got := n.count(`SELECT COUNT(*) FROM sessions WHERE id_hash = ?`, hashSessionID(n.cookie)); got != 1 {
		t.Errorf("la sesión no está en SQLite por su hash (%d filas)", got)
	}
	if got := n.count(`SELECT COUNT(*) FROM sessions WHERE id_hash = ?`, n.cookie); got != 0 {
		t.Error("SQLite guarda el ID de sesión sin hash")
	}

	// Sobrevive a un reinicio y no se alarga con el uso.
	n.serve()
	n.clock.Advance(sessionTTL - time.Second)
	n.do("GET", "/api/session", nil).want(http.StatusOK)
	n.clock.Advance(time.Second)
	n.do("GET", "/api/session", nil).wantError(http.StatusUnauthorized, "unauthorized", "")
	n.serve()
	n.do("GET", "/api/session", nil).wantError(http.StatusUnauthorized, "unauthorized", "")
}

func TestLogout(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	other := n.cookie
	n.login()
	res := n.do("POST", "/api/logout", nil).want(http.StatusNoContent)
	if c := res.sessionCookie(); c.Value != "" || c.MaxAge >= 0 || c.Path != "/" || !c.HttpOnly || c.SameSite != http.SameSiteStrictMode {
		t.Errorf("la cookie no se borra: %+v", c)
	}
	n.do("GET", "/api/session", nil).wantError(http.StatusUnauthorized, "unauthorized", "")
	n.do("POST", "/api/logout", nil).wantError(http.StatusUnauthorized, "unauthorized", "")
	n.serve()
	n.do("GET", "/api/session", nil).wantError(http.StatusUnauthorized, "unauthorized", "")
	// Cerrar una sesión no cierra las demás.
	n.do("GET", "/api/session", nil, withCookie(other)).want(http.StatusOK)
}

// P3: si el disco falla, la sesión vive en memoria; y una sesión cerrada no
// vuelve a valer aunque su fila siga en SQLite.
func TestSessionsWhenDiskFails_P3(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	saved := n.cookie
	n.failWrites("sessions")

	n.login()
	inMemory := n.cookie
	n.do("GET", "/api/session", nil).want(http.StatusOK)
	if got := n.count(`SELECT COUNT(*) FROM sessions`); got != 1 {
		t.Fatalf("%d sesiones en disco, se esperaba solo la anterior", got)
	}

	n.do("POST", "/api/logout", nil, withCookie(saved)).want(http.StatusNoContent)
	n.do("GET", "/api/session", nil, withCookie(saved)).wantError(http.StatusUnauthorized, "unauthorized", "")
	n.do("GET", "/api/session", nil, withCookie(inMemory)).want(http.StatusOK)

	n.restoreWrites("sessions")
	n.login()
	if got := n.count(`SELECT COUNT(*) FROM sessions WHERE id_hash = ?`, hashSessionID(saved)); got != 0 {
		t.Error("la sesión cerrada sigue en SQLite cuando el disco ya se recuperó")
	}
}

func TestSessionOfDeletedAdmin(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	st := n.rt().State
	admin, ok := st.Snapshot().AdminByUsername(testUser)
	if !ok {
		t.Fatal("sin administrador")
	}
	if _, err := st.PutLocal(model.KindAdmin, admin.Record.ID, admin.Data, true); err != nil {
		t.Fatal(err)
	}
	n.do("GET", "/api/session", nil).wantError(http.StatusUnauthorized, "unauthorized", "")
	n.do("POST", "/api/login", object{"username": testUser, "password": testPassword}, noSession).
		wantError(http.StatusUnauthorized, "invalid_credentials", "")
}

// Un administrador borrado desde otro nodo pierde todas sus sesiones en el acto: las abiertas y las
// que solo están en SQLite tras un reinicio.
func TestSessionOfAdminDeletedElsewhere(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	first := n.cookie
	n.login()
	st := n.rt().State
	admin, _ := st.Snapshot().AdminByUsername(testUser)
	remote := admin.Record.Clone()
	remote.Version, remote.NodeID, remote.Deleted = remote.Version+1, "n2", true
	remote.Lineage = model.AppendLineage(remote.Lineage, model.LineageEntry{Version: remote.Version, NodeID: "n2"})
	remote = must(model.SanitizeTombstone(remote))
	if _, _, _, err := st.ApplyRemote([]model.Record{remote}); err != nil {
		t.Fatal(err)
	}
	check := func(when string) {
		t.Helper()
		for _, cookie := range []string{first, n.cookie} {
			t.Log(when)
			n.do("GET", "/api/session", nil, withCookie(cookie)).wantError(http.StatusUnauthorized, "unauthorized", "")
			n.do("POST", "/api/clients", object{"name": "Intruso"}, withCookie(cookie)).wantError(http.StatusUnauthorized, "unauthorized", "")
		}
	}
	check("en caliente")
	n.serve()
	check("tras reiniciar")
	if len(st.Snapshot().Clients()) != 0 {
		t.Error("una sesión sin administrador cambió la configuración")
	}
}

// Una cookie puesta de antemano en el navegador nunca se convierte en sesión.
func TestSessionFixation_P3(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	planted := strings.Repeat("A", 43)
	res := n.do("POST", "/api/login", object{"username": testUser, "password": testPassword}, withCookie(planted)).want(http.StatusOK)
	n.addSecrets(res.sessionCookie().Value)
	if res.sessionCookie().Value == planted {
		t.Error("el inicio de sesión conserva el ID que traía el navegador")
	}
	n.do("GET", "/api/session", nil, withCookie(planted)).wantError(http.StatusUnauthorized, "unauthorized", "")
}
