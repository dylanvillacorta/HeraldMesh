package adminapi

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"golang.org/x/crypto/argon2"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/cluster"
	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/setup"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

const (
	panelHost    = "panel.test:8081"
	panelOrigin  = "http://" + panelHost
	testUser     = "operador"
	testPassword = "una contraseña larga"
	testBotToken = "123456789:AAHfiqksKZ8WmR2zSjiQ7_v4TPcG8bGx9Zk"
	testSMTPPass = "clave-smtp-secreta"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock {
	return &clock{t: time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)}
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// network une varios nodos en memoria: nada sale a la red.
type network struct {
	clock *clock
	mu    sync.Mutex
	hosts map[string]http.Handler
}

func newNetwork(c *clock) *network {
	return &network{clock: c, hosts: make(map[string]http.Handler)}
}

func (nw *network) set(host string, h http.Handler) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.hosts[host] = h
}

func (nw *network) RoundTrip(req *http.Request) (*http.Response, error) {
	nw.mu.Lock()
	h := nw.hosts[req.URL.Hostname()]
	nw.mu.Unlock()
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	if h == nil {
		return nil, errors.New("conexión rechazada")
	}
	rec := httptest.NewRecorder()
	rec.Header().Set("Date", nw.clock.Now().UTC().Format(http.TimeFormat))
	if req.URL.Path == "/health" {
		rec.WriteHeader(http.StatusOK)
	} else {
		h.ServeHTTP(rec, req)
	}
	return rec.Result(), nil
}

func (nw *network) client() *http.Client { return &http.Client{Transport: nw} }

// fakeSender sustituye a los canales reales.
type fakeSender struct {
	mu    sync.Mutex
	fn    func(channel.Request) error
	calls []channel.Request
}

func (f *fakeSender) Send(_ context.Context, req channel.Request) error {
	f.mu.Lock()
	f.calls = append(f.calls, req)
	fn := f.fn
	f.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(req)
}

func (f *fakeSender) respond(fn func(channel.Request) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fn = fn
}

func (f *fakeSender) seen() []channel.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// testNode es un nodo con sus componentes reales y el manejador bajo prueba.
type testNode struct {
	t       *testing.T
	id      string
	dir     string
	clock   *clock
	net     *network
	logs    *logBuffer
	logger  *slog.Logger
	sender  *fakeSender
	setup   *setup.Service
	panel   fs.FS
	running atomic.Pointer[Runtime]
	handler http.Handler
	cookie  string

	conflicts int

	secretsMu   sync.Mutex
	secrets     []string // ni en respuestas ni en registros
	logsSecrets []string // solo prohibidos en registros (G2)
}

type nodeOption func(*testNode)

func onNetwork(nw *network) nodeOption {
	return func(n *testNode) { n.net, n.clock = nw, nw.clock }
}

func newTestNode(t *testing.T, id string, options ...nodeOption) *testNode {
	t.Helper()
	n := &testNode{
		t:      t,
		id:     id,
		dir:    t.TempDir(),
		clock:  newClock(),
		logs:   &logBuffer{},
		sender: &fakeSender{},
		panel: fstest.MapFS{
			"index.html":               {Data: []byte("<!doctype html><title>HeraldMesh</title>")},
			"assets/index-DiwrgTda.js": {Data: []byte("console.log(1)")},
		},
	}
	for _, option := range options {
		option(n)
	}
	if n.net == nil {
		n.net = newNetwork(n.clock)
	}
	n.logger = slog.New(slog.NewJSONHandler(n.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	t.Cleanup(n.checkLogs)
	return n
}

// checkLogs vale para todas las pruebas: ningún registro lleva secretos (G2).
func (n *testNode) checkLogs() {
	n.secretsMu.Lock()
	forbidden := slices.Concat(n.secrets, n.logsSecrets)
	n.secretsMu.Unlock()
	logs := n.logs.String()
	for _, secret := range forbidden {
		if strings.Contains(logs, secret) {
			n.t.Errorf("G2: el registro de %s contiene %q", n.id, secret)
		}
	}
	if n.t.Failed() && testing.Verbose() {
		n.t.Logf("registro de %s:\n%s", n.id, logs)
	}
}

func (n *testNode) addSecrets(values ...string) {
	n.secretsMu.Lock()
	defer n.secretsMu.Unlock()
	n.secrets = append(n.secrets, values...)
}

func (n *testNode) addLogSecrets(values ...string) {
	n.secretsMu.Lock()
	defer n.secretsMu.Unlock()
	n.logsSecrets = append(n.logsSecrets, values...)
}

func (n *testNode) rt() *Runtime {
	n.t.Helper()
	rt := n.running.Load()
	if rt == nil {
		n.t.Fatalf("%s no está en marcha", n.id)
	}
	return rt
}

// serve crea un manejador nuevo, como tras reiniciar el proceso: sin sesiones ni
// intentos en memoria.
func (n *testNode) serve() {
	n.handler = New(Options{
		Setup:   n.setup,
		Runtime: n.running.Load,
		Panel:   n.panel,
		Logger:  n.logger,
		Now:     n.clock.Now,
	})
}

// run arranca el motor y publica el nodo, como hace el arranque del proceso.
func (n *testNode) run(node setup.ConfiguredNode) {
	n.addSecrets(
		base64.StdEncoding.EncodeToString(node.Keyring.CurrentKey()),
		base64.StdEncoding.EncodeToString(node.PrivateKey),
	)
	engine := delivery.New(delivery.Options{
		SelfNodeID:  node.NodeID,
		State:       node.State,
		Store:       node.Store,
		Sender:      n.sender,
		Logger:      n.logger,
		Now:         n.clock.Now,
		NotifyWait:  20 * time.Millisecond,
		Operational: node.Cluster.IsOperational,
	})
	if err := engine.Start(context.Background()); err != nil {
		n.t.Errorf("arrancar el motor: %v", err)
	}
	n.net.set(node.NodeID+".test", node.Cluster)
	n.running.Store(&Runtime{
		NodeID: node.NodeID, State: node.State, Store: node.Store, Engine: engine, Cluster: node.Cluster,
	})
	n.t.Cleanup(func() {
		n.net.set(node.NodeID+".test", nil)
		node.Cluster.Stop()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = engine.Shutdown(ctx)
		_ = node.Store.Close()
	})
}

// cheapHash usa Argon2id con un coste mínimo: VerifyPassword lee los parámetros
// del propio hash y así cada inicio de sesión no cuesta 64 MB.
func cheapHash(password string) string {
	salt := []byte("sal-de-la-prueba")
	key := argon2.IDKey([]byte(password), salt, 1, 8, 1, 32)
	return fmt.Sprintf("$argon2id$v=%d$m=8,t=1,p=1$%s$%s", argon2.Version,
		base64.RawStdEncoding.EncodeToString(salt), base64.RawStdEncoding.EncodeToString(key))
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func (n *testNode) openStore(kr *keyring.Keyring, readOnly bool) *store.Store {
	n.t.Helper()
	st, err := store.Open(store.Options{
		Path: n.dbPath(), Keyring: kr, ReadOnly: readOnly, Logger: n.logger, Now: n.clock.Now,
		RetryInterval: 20 * time.Millisecond,
	})
	if err != nil {
		n.t.Fatal(err)
	}
	return st
}

func (n *testNode) newCluster(kr *keyring.Keyring, priv []byte, st *store.Store, records []model.Record) setup.ConfiguredNode {
	n.t.Helper()
	cfg := state.New(n.id, st, records, n.clock.Now)
	cl, err := cluster.New(cluster.Options{
		NodeID: n.id, Keyring: kr, KeyPath: filepath.Join(n.dir, keyring.FileName), PrivateKey: priv,
		State: cfg, Store: st, HTTPClient: n.net.client(), Logger: n.logger, Now: n.clock.Now,
		RotateRetryInterval: 20 * time.Millisecond, NotifyTimeout: 200 * time.Millisecond,
	})
	if err != nil {
		n.t.Fatal(err)
	}
	return setup.ConfiguredNode{NodeID: n.id, Keyring: kr, Store: st, State: cfg, Cluster: cl, PrivateKey: priv}
}

func (n *testNode) dbPath() string { return filepath.Join(n.dir, store.DBFileName) }

// startNode deja un nodo configurado, con un administrador y la sesión iniciada.
// No pasa por setup.Create para no pagar un Argon2id completo en cada prueba.
func startNode(t *testing.T, id string, options ...nodeOption) *testNode {
	t.Helper()
	n := newTestNode(t, id, options...)
	kr := must(keyring.New(1, id, must(keyring.GenerateClusterKey()), nil))
	if err := kr.SaveFile(filepath.Join(n.dir, keyring.FileName)); err != nil {
		t.Fatal(err)
	}
	priv, pub, err := keyring.GenerateNodeKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	st := n.openStore(kr, false)
	if err := st.SaveLocal(model.LocalState{
		NodeID: id, PrivateKeyEnc: must(kr.Encrypt("local", priv)), HistoryDays: model.DefaultHistoryDays,
	}); err != nil {
		t.Fatal(err)
	}
	node := n.newCluster(kr, priv, st, nil)
	url := "https://" + id + ".test"
	put(t, node.State, model.KindNode, id, model.NodeData{
		URL: &url, PublicKey: base64.StdEncoding.EncodeToString(pub), Enabled: true,
	})
	hash := cheapHash(testPassword)
	put(t, node.State, model.KindAdmin, must(model.GenerateID(model.KindAdmin)), model.AdminData{
		Username: testUser, PasswordHash: hash,
	})
	n.addSecrets(testPassword, hash, testBotToken, testSMTPPass)
	node.Cluster.Start(context.Background())
	n.setup = must(setup.New(setup.Options{DataDir: n.dir, Logger: n.logger, Now: n.clock.Now, Configured: true}))
	n.run(node)
	n.serve()
	n.login()
	return n
}

// startUnconfigured deja un nodo en el asistente (S6), con el servicio real.
func startUnconfigured(t *testing.T, id string, options ...nodeOption) *testNode {
	t.Helper()
	n := newTestNode(t, id, options...)
	n.setup = must(setup.New(setup.Options{
		DataDir: n.dir, Logger: n.logger, Now: n.clock.Now, HTTPClient: n.net.client(), OnConfigured: n.run,
	}))
	n.addSecrets(testPassword)
	n.serve()
	return n
}

func put(t *testing.T, st *state.State, kind model.Kind, id string, data any) model.Record {
	t.Helper()
	rec, err := st.PutLocal(kind, id, data, false)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func (n *testNode) login() {
	n.t.Helper()
	res := n.do("POST", "/api/login", map[string]any{"username": testUser, "password": testPassword}, noSession)
	res.want(http.StatusOK)
	n.useCookie(res)
}

func (n *testNode) useCookie(res reply) {
	n.t.Helper()
	c := res.sessionCookie()
	n.cookie = c.Value
	n.addSecrets(c.Value)
}

// sql ejecuta una orden sobre la base del nodo desde otra conexión.
func (n *testNode) sql(query string) {
	n.t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(n.dbPath())+"?_pragma=busy_timeout(5000)")
	if err != nil {
		n.t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(query); err != nil {
		n.t.Fatalf("%s: %v", query, err)
	}
}

func (n *testNode) count(query string, args ...any) int {
	n.t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(n.dbPath())+"?_pragma=busy_timeout(5000)")
	if err != nil {
		n.t.Fatal(err)
	}
	defer db.Close()
	var total int
	if err := db.QueryRow(query, args...).Scan(&total); err != nil {
		n.t.Fatalf("%s: %v", query, err)
	}
	return total
}

// failWrites hace que SQLite rechace toda escritura en una tabla, como un disco lleno.
func (n *testNode) failWrites(table string) {
	n.t.Helper()
	for _, op := range []string{"INSERT", "UPDATE", "DELETE"} {
		n.sql(fmt.Sprintf(`CREATE TRIGGER falla_%s_%s BEFORE %s ON %s BEGIN SELECT RAISE(ABORT, 'disco lleno'); END`, table, op, op, table))
	}
}

func (n *testNode) restoreWrites(table string) {
	n.t.Helper()
	for _, op := range []string{"INSERT", "UPDATE", "DELETE"} {
		n.sql(fmt.Sprintf(`DROP TRIGGER falla_%s_%s`, table, op))
	}
}

type call struct {
	header  http.Header
	host    string
	reveals bool
	closed  bool
}

type callOption func(*call)

func noSession(c *call) { c.header.Del("Cookie") }
func noOrigin(c *call)  { c.header.Del("Origin") }

// deliversSecret marca las tres respuestas que entregan un secreto por única vez.
func deliversSecret(c *call) { c.reveals = true }

// browserClosed cancela la petición, como si se cerrara el navegador a mitad.
func browserClosed(c *call) { c.closed = true }

func withCookie(value string) callOption {
	return func(c *call) { c.header.Set("Cookie", sessionCookieName+"="+value) }
}

type reply struct {
	t      *testing.T
	name   string
	status int
	header http.Header
	body   []byte
}

// do envía una petición como lo haría el panel. body puede ser nil, texto en
// bruto o un valor que se serializa. En cada respuesta comprueba las cabeceras de
// P6 y que no salga ningún secreto conocido.
func (n *testNode) do(method, target string, body any, options ...callOption) reply {
	n.t.Helper()
	var reader io.Reader = http.NoBody
	switch b := body.(type) {
	case nil:
	case string:
		reader = strings.NewReader(b)
	default:
		raw, err := json.Marshal(b)
		if err != nil {
			n.t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	c := call{header: http.Header{}, host: panelHost}
	if method != http.MethodGet && method != http.MethodHead {
		c.header.Set("Origin", panelOrigin)
		c.header.Set("Content-Type", "application/json")
	}
	if n.cookie != "" {
		c.header.Set("Cookie", sessionCookieName+"="+n.cookie)
	}
	for _, option := range options {
		option(&c)
	}
	req := httptest.NewRequest(method, target, reader)
	req.Header, req.Host = c.header, c.host
	if c.closed {
		ctx, cancel := context.WithCancel(req.Context())
		cancel()
		req = req.WithContext(ctx)
	}
	rec := httptest.NewRecorder()
	n.handler.ServeHTTP(rec, req)
	res := reply{t: n.t, name: method + " " + target, status: rec.Code, header: rec.Result().Header, body: rec.Body.Bytes()}

	for name, want := range map[string]string{
		"Content-Security-Policy": contentSecurityPolicy,
		"X-Content-Type-Options":  "nosniff",
		"X-Frame-Options":         "DENY",
		"Referrer-Policy":         "no-referrer",
	} {
		if got := res.header.Get(name); got != want {
			n.t.Errorf("P6: %s: %s = %q, se esperaba %q", res.name, name, got, want)
		}
	}
	if strings.HasPrefix(target, "/api") {
		if got := res.header.Get("Cache-Control"); got != "no-store" {
			n.t.Errorf("P6: %s: Cache-Control = %q", res.name, got)
		}
	}
	if !c.reveals {
		n.secretsMu.Lock()
		secrets := slices.Clone(n.secrets)
		n.secretsMu.Unlock()
		for _, secret := range secrets {
			if bytes.Contains(res.body, []byte(secret)) {
				n.t.Errorf("P7: %s entrega el secreto %q", res.name, secret)
			}
		}
	}
	return res
}

func (r reply) want(status int) reply {
	r.t.Helper()
	if r.status != status {
		r.t.Fatalf("%s: código %d, se esperaba %d: %s", r.name, r.status, status, r.body)
	}
	if status == http.StatusNoContent {
		if len(r.body) != 0 {
			r.t.Fatalf("%s: 204 con cuerpo %q", r.name, r.body)
		}
		return r
	}
	if ct := r.header.Get("Content-Type"); ct != "application/json; charset=utf-8" {
		r.t.Fatalf("%s: Content-Type %q", r.name, ct)
	}
	return r
}

// wantError comprueba la forma exacta de los errores: field es null si no aplica.
func (r reply) wantError(status int, code, field string) reply {
	r.t.Helper()
	r.want(status)
	var body map[string]map[string]any
	if err := json.Unmarshal(r.body, &body); err != nil {
		r.t.Fatalf("%s: error ilegible %s", r.name, r.body)
	}
	detail := body["error"]
	wantKeys(r.t, detail, "code", "message", "field")
	if len(body) != 1 || detail["code"] != code {
		r.t.Fatalf("%s: se esperaba el error %s: %s", r.name, code, r.body)
	}
	if msg, _ := detail["message"].(string); msg == "" {
		r.t.Fatalf("%s: error sin mensaje: %s", r.name, r.body)
	}
	var wantField any
	if field != "" {
		wantField = field
	}
	if detail["field"] != wantField {
		r.t.Fatalf("%s: field = %v, se esperaba %v: %s", r.name, detail["field"], wantField, r.body)
	}
	return r
}

type object = map[string]any

func (r reply) object() object {
	r.t.Helper()
	var out object
	if err := json.Unmarshal(r.body, &out); err != nil {
		r.t.Fatalf("%s: %v: %s", r.name, err, r.body)
	}
	return out
}

func (r reply) sessionCookie() *http.Cookie {
	r.t.Helper()
	res := http.Response{Header: r.header}
	for _, c := range res.Cookies() {
		if c.Name == sessionCookieName {
			return c
		}
	}
	r.t.Fatalf("%s: sin cookie %s", r.name, sessionCookieName)
	return nil
}

func wantKeys(t *testing.T, obj object, keys ...string) {
	t.Helper()
	var got []string
	for key := range obj {
		got = append(got, key)
	}
	slices.Sort(got)
	slices.Sort(keys)
	if !slices.Equal(got, keys) {
		t.Fatalf("campos %v, se esperaban %v", got, keys)
	}
}

// wantJSON compara un valor ya decodificado con su JSON esperado.
func wantJSON(t *testing.T, got any, want string) {
	t.Helper()
	var decoded any
	if err := json.Unmarshal([]byte(want), &decoded); err != nil {
		t.Fatalf("JSON esperado inválido: %v", err)
	}
	a, b := must(json.Marshal(got)), must(json.Marshal(decoded))
	if !bytes.Equal(a, b) {
		t.Fatalf("se obtuvo %s\nse esperaba %s", a, b)
	}
}

func objects(t *testing.T, v any) []object {
	t.Helper()
	list, ok := v.([]any)
	if !ok {
		t.Fatalf("se esperaba una lista y no %v", v)
	}
	out := make([]object, 0, len(list))
	for _, item := range list {
		out = append(out, item.(object))
	}
	return out
}

func pluck(t *testing.T, v any, key string) []string {
	t.Helper()
	out := []string{}
	for _, obj := range objects(t, v) {
		out = append(out, fmt.Sprint(obj[key]))
	}
	return out
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("no se cumplió a tiempo: %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (n *testNode) newClient(name string) string {
	n.t.Helper()
	return n.do("POST", "/api/clients", object{"name": name}).want(http.StatusCreated).object()["id"].(string)
}

func (n *testNode) newToken(clientID string) string {
	n.t.Helper()
	body := n.do("POST", "/api/clients/"+clientID+"/tokens", object{}, deliversSecret).want(http.StatusCreated).object()
	n.addSecrets(body["secret"].(string))
	return body["token"].(object)["id"].(string)
}

func (n *testNode) newTelegram(name string) string {
	n.t.Helper()
	return n.do("POST", "/api/destinations", telegramBody(name)).want(http.StatusCreated).object()["id"].(string)
}

func (n *testNode) setRoutes(tokenID, category string, destinations ...string) []object {
	n.t.Helper()
	if destinations == nil {
		destinations = []string{}
	}
	return objects(n.t, n.do("PUT", "/api/routes", object{
		"token_id": tokenID, "category": category, "destination_ids": destinations,
	}).want(http.StatusOK).object()["routes"])
}

func (n *testNode) invite(id string) string {
	n.t.Helper()
	code := n.do("POST", "/api/cluster/nodes", object{"id": id, "url": "https://" + id + ".test", "rejoin": true}, deliversSecret).
		want(http.StatusCreated).object()["code"].(string)
	n.addSecrets(code)
	return code
}

func telegramBody(name string) object {
	return object{
		"name": name, "type": "telegram",
		"config": object{"chat_id": "-1001234"}, "secrets": object{"bot_token": testBotToken},
	}
}

// newConflict deja un cambio descartado en la lista (R8) y devuelve su ID.
func (n *testNode) newConflict(name string) string {
	n.t.Helper()
	n.conflicts++
	id := fmt.Sprintf("conflicto-%d", n.conflicts)
	if err := n.rt().Store.SaveConflict(model.Conflict{
		ID: id, Kind: model.KindClient, RecordID: must(model.GenerateID(model.KindClient)), Name: "Servidores",
		WinnerNode: "n2", WinnerVersion: 3, LoserNode: "n1", LoserVersion: 3,
		Discarded:  object{"name": name, "enabled": true},
		DetectedAt: model.FormatTime(n.clock.Now()),
	}); err != nil {
		n.t.Fatal(err)
	}
	return id
}

func jsonText(v any) string { return string(must(json.Marshal(v))) }

// joinNode une otro nodo real a través de su asistente y entra en él.
func joinNode(t *testing.T, inviter *testNode, id string) *testNode {
	t.Helper()
	n := startUnconfigured(t, id, onNetwork(inviter.net))
	invite := inviter.invite(id)
	n.addSecrets(invite)
	n.do("POST", "/api/setup", object{"code": n.setup.CurrentCode(), "mode": "join", "invite": invite}).want(http.StatusOK)
	n.login()
	return n
}
