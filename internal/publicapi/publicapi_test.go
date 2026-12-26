package publicapi

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
)

// fakeEngine responde lo que indique result y guarda lo que recibió.
type fakeEngine struct {
	mu     sync.Mutex
	calls  []delivery.AcceptInput
	result func(in delivery.AcceptInput) delivery.NotifyResult
}

func (f *fakeEngine) AcceptAndWait(_ context.Context, in delivery.AcceptInput) delivery.NotifyResult {
	f.mu.Lock()
	f.calls = append(f.calls, in)
	f.mu.Unlock()
	if f.result != nil {
		return f.result(in)
	}
	return delivery.NotifyResult{
		HTTPStatus: 200, ID: model.MessageID(in.TokenID, in.IdempotencyKey), IdempotencyKey: in.IdempotencyKey,
		Status: "sent", Sent: 1,
	}
}

func (f *fakeEngine) seen() []delivery.AcceptInput {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]delivery.AcceptInput(nil), f.calls...)
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// logBuffer es un registro que escriben las goroutines del servidor y lee la prueba.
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

type fixture struct {
	t           *testing.T
	clock       *clock
	engine      *fakeEngine
	state       *state.State
	handler     http.Handler
	logs        *logBuffer
	token       string
	tokenID     string
	clientID    string
	operational bool
	configured  bool
	sync        http.Handler
}

func newFixture(t *testing.T, adjust ...func(*Options)) *fixture {
	t.Helper()
	f := &fixture{
		t:           t,
		clock:       &clock{t: time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)},
		engine:      &fakeEngine{},
		logs:        &logBuffer{},
		operational: true,
		configured:  true,
	}
	f.sync = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(w, r.Body)
	})
	f.state = state.New("alpha", nil, nil, f.clock.Now)
	f.clientID = newID(t, model.KindClient)
	if _, err := f.state.PutLocal(model.KindClient, f.clientID, model.ClientData{Name: "cliente", Enabled: true}, false); err != nil {
		t.Fatal(err)
	}
	f.tokenID, f.token = f.addToken(600, true)

	rt := &Runtime{
		State:       f.state,
		Engine:      f.engine,
		Sync:        http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { f.sync.ServeHTTP(w, r) }),
		Operational: func() bool { return f.operational },
	}
	opts := Options{
		Runtime: func() *Runtime {
			if !f.configured {
				return nil
			}
			return rt
		},
		Logger: slog.New(slog.NewJSONHandler(f.logs, nil)),
		Now:    f.clock.Now,
	}
	for _, fn := range adjust {
		fn(&opts)
	}
	f.handler = New(opts)
	return f
}

func newID(t *testing.T, kind model.Kind) string {
	t.Helper()
	id, err := model.GenerateID(kind)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (f *fixture) addToken(limit int, enabled bool) (id, secret string) {
	f.t.Helper()
	id = newID(f.t, model.KindToken)
	secret, prefix, hash, err := model.GenerateTokenSecret()
	if err != nil {
		f.t.Fatal(err)
	}
	_, err = f.state.PutLocal(model.KindToken, id, model.TokenData{
		ClientID: f.clientID, Hash: hash, Prefix: prefix, RateLimit: limit, Enabled: enabled,
	}, false)
	if err != nil {
		f.t.Fatal(err)
	}
	return id, secret
}

type reqOption func(*http.Request)

func withToken(token string) reqOption {
	return func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+token) }
}

func withHeader(name string, values ...string) reqOption {
	return func(r *http.Request) { r.Header[http.CanonicalHeaderKey(name)] = values }
}

func (f *fixture) notify(body string, opts ...reqOption) *httptest.ResponseRecorder {
	f.t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/notify", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+f.token)
	for _, o := range opts {
		o(r)
	}
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	return w
}

func wantError(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("estado = %d, se esperaba %d (cuerpo %s)", w.Code, status, w.Body)
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	var got map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("cuerpo no es JSON: %v", err)
	}
	if got["error"] != code {
		t.Errorf("error = %v, se esperaba %q", got["error"], code)
	}
	if msg, _ := got["message"].(string); msg == "" {
		t.Error("falta el mensaje en español")
	}
	if len(got) != 2 {
		t.Errorf("campos de más en el error: %v", got)
	}
}

const okBody = `{"title":"T","message":"hola","category":"avisos"}`

// contratos.md 1: filas de la tabla de respuestas que produce el motor.
func TestNotifyEngineResponses(t *testing.T) {
	cases := []struct {
		name       string
		res        delivery.NotifyResult
		wantBody   string
		retryAfter string
	}{
		{"200 enviado", delivery.NotifyResult{HTTPStatus: 200, ID: "m", IdempotencyKey: "k", Status: "sent", Sent: 2},
			`{"id":"m","idempotency_key":"k","status":"sent","sent":2,"failed":0,"pending":0}`, ""},
		{"202 aceptado", delivery.NotifyResult{HTTPStatus: 202, ID: "m", IdempotencyKey: "k", Status: "accepted", Sent: 1, Pending: 1},
			`{"id":"m","idempotency_key":"k","status":"accepted","sent":1,"failed":0,"pending":1}`, ""},
		{"422 todos rechazados", delivery.NotifyResult{HTTPStatus: 422, ID: "m", IdempotencyKey: "k", Status: "failed", Failed: 2},
			`{"id":"m","idempotency_key":"k","status":"failed","sent":0,"failed":2,"pending":0}`, ""},
		{"422 parcial", delivery.NotifyResult{HTTPStatus: 422, ID: "m", IdempotencyKey: "k", Status: "partial", Sent: 1, Failed: 1},
			`{"id":"m","idempotency_key":"k","status":"partial","sent":1,"failed":1,"pending":0}`, ""},
		{"503 sin garantía", delivery.NotifyResult{HTTPStatus: 503, ID: "m", IdempotencyKey: "k", Status: "pending", Pending: 1},
			`{"id":"m","idempotency_key":"k","status":"pending","sent":0,"failed":0,"pending":1}`, "5"},
		{"409 conflicto", delivery.NotifyResult{HTTPStatus: 409, ID: "m", ErrorCode: "idempotency_conflict", ErrorMessage: "otra"},
			`{"error":"idempotency_conflict","message":"otra"}`, ""},
		{"422 sin destinos", delivery.NotifyResult{HTTPStatus: 422, ID: "m", ErrorCode: "no_destinations", ErrorMessage: "no hay"},
			`{"error":"no_destinations","message":"no hay"}`, ""},
		{"503 cola llena", delivery.NotifyResult{HTTPStatus: 503, ID: "m", ErrorCode: "queue_full", ErrorMessage: "llena"},
			`{"error":"queue_full","message":"llena"}`, ""},
		{"503 apagándose", delivery.NotifyResult{HTTPStatus: 503, ID: "m", ErrorCode: "unavailable", ErrorMessage: "se apaga"},
			`{"error":"unavailable","message":"se apaga"}`, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.engine.result = func(delivery.AcceptInput) delivery.NotifyResult { return tc.res }
			w := f.notify(okBody, withHeader("Idempotency-Key", "k"))
			if w.Code != tc.res.HTTPStatus {
				t.Errorf("estado = %d, se esperaba %d", w.Code, tc.res.HTTPStatus)
			}
			if got := w.Body.String(); got != tc.wantBody {
				t.Errorf("cuerpo = %s\nse esperaba %s", got, tc.wantBody)
			}
			if got := w.Header().Get("Retry-After"); got != tc.retryAfter {
				t.Errorf("Retry-After = %q, se esperaba %q", got, tc.retryAfter)
			}
			if got := w.Header().Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q", got)
			}
		})
	}
}

// M2, M3: errores 400 y 413 del contrato, con sus casos límite.
func TestNotifyInputErrors(t *testing.T) {
	padded := func(size int) string {
		head, tail := `{"message":"hola","x":"`, `"}`
		return head + strings.Repeat("a", size-len(head)-len(tail)) + tail
	}
	cases := []struct {
		name   string
		body   string
		opts   []reqOption
		status int
		code   string // vacío si debe llegar al motor
	}{
		{"mínimo", `{"message":"hola"}`, nil, 200, ""},
		{"campos desconocidos", `{"message":"hola","extra":{"a":[1,2]}}`, nil, 200, ""},
		{"null equivale a ausente", `{"message":"hola","title":null,"category":null}`, nil, 200, ""},
		{"espacios alrededor", " \r\n\t{\"message\":\"hola\"}\n ", nil, 200, ""},
		{"65536 bytes exactos", padded(MaxNotifyBodyBytes), nil, 200, ""},
		{"65537 bytes", padded(MaxNotifyBodyBytes + 1), nil, 413, "body_too_large"},
		{"65537 bytes sin longitud", padded(MaxNotifyBodyBytes + 1), []reqOption{func(r *http.Request) { r.ContentLength = -1 }}, 413, "body_too_large"},
		{"título de 256 caracteres", `{"message":"m","title":"` + strings.Repeat("ñ", 256) + `"}`, nil, 200, ""},
		{"título de 257", `{"message":"m","title":"` + strings.Repeat("ñ", 257) + `"}`, nil, 400, "invalid_message"},
		{"categoría de 64", `{"message":"m","category":"` + strings.Repeat("ñ", 64) + `"}`, nil, 200, ""},
		{"categoría de 65", `{"message":"m","category":"` + strings.Repeat("ñ", 65) + `"}`, nil, 400, "invalid_message"},
		{"sin message", `{"title":"T"}`, nil, 400, "invalid_message"},
		{"message null", `{"message":null}`, nil, 400, "invalid_message"},
		{"message solo espacios", `{"message":" \n\t "}`, nil, 400, "invalid_message"},
		{"mayúsculas en el campo", `{"Message":"hola"}`, nil, 400, "invalid_message"},
		{"cuerpo vacío", ``, nil, 400, "invalid_json"},
		{"JSON cortado", `{"message":"hola"`, nil, 400, "invalid_json"},
		{"contenido tras el objeto", `{"message":"hola"} {}`, nil, 400, "invalid_json"},
		{"basura tras el objeto", `{"message":"hola"}x`, nil, 400, "invalid_json"},
		{"lista", `[{"message":"hola"}]`, nil, 400, "invalid_json"},
		{"null", `null`, nil, 400, "invalid_json"},
		{"message numérico", `{"message":5}`, nil, 400, "invalid_json"},
		{"title objeto", `{"message":"m","title":{}}`, nil, 400, "invalid_json"},
		{"category booleana", `{"message":"m","category":true}`, nil, 400, "invalid_json"},
		{"UTF-8 inválido", "{\"message\":\"\xff\xfe\"}", nil, 400, "invalid_json"},
		{"clave de 255", okBody, []reqOption{withHeader("Idempotency-Key", strings.Repeat("k", 255))}, 200, ""},
		{"clave de 256", okBody, []reqOption{withHeader("Idempotency-Key", strings.Repeat("k", 256))}, 400, "invalid_idempotency_key"},
		{"clave vacía", okBody, []reqOption{withHeader("Idempotency-Key", "")}, 400, "invalid_idempotency_key"},
		{"clave con espacio", okBody, []reqOption{withHeader("Idempotency-Key", "a b")}, 400, "invalid_idempotency_key"},
		{"clave no ASCII", okBody, []reqOption{withHeader("Idempotency-Key", "añ")}, 400, "invalid_idempotency_key"},
		{"clave repetida", okBody, []reqOption{withHeader("Idempotency-Key", "a", "b")}, 400, "invalid_idempotency_key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			w := f.notify(tc.body, tc.opts...)
			if tc.code == "" {
				if w.Code != tc.status || len(f.engine.seen()) != 1 {
					t.Fatalf("estado = %d, llamadas al motor = %d, cuerpo = %s", w.Code, len(f.engine.seen()), w.Body)
				}
				return
			}
			wantError(t, w, tc.status, tc.code)
			if n := len(f.engine.seen()); n != 0 {
				t.Errorf("el motor recibió %d mensajes de una petición inválida", n)
			}
		})
	}
}

// M2, M3: los datos llegan al motor tal como se enviaron y la clave se genera si falta.
func TestNotifyPassesInput(t *testing.T) {
	f := newFixture(t)
	f.notify(`{"title":" T ","message":" hola\n","category":"c","message":" última\n"}`, withHeader("Idempotency-Key", "clave~1"))
	f.notify(okBody)
	f.notify(okBody)
	calls := f.engine.seen()
	if len(calls) != 3 {
		t.Fatalf("llamadas = %d", len(calls))
	}
	want := delivery.AcceptInput{TokenID: f.tokenID, IdempotencyKey: "clave~1", Title: " T ", Message: " última\n", Category: "c"}
	if calls[0] != want {
		t.Errorf("entrada = %+v\nse esperaba %+v", calls[0], want)
	}
	a, b := calls[1].IdempotencyKey, calls[2].IdempotencyKey
	if a == b || model.ValidateIdempotencyKey(a) != nil || model.ValidateIdempotencyKey(b) != nil {
		t.Errorf("claves generadas no válidas: %q y %q", a, b)
	}
}

// contratos.md 1: 401 con WWW-Authenticate para todo token que no sirve.
func TestNotifyUnauthorized(t *testing.T) {
	f := newFixture(t)
	_, disabled := f.addToken(60, false)
	cases := map[string]reqOption{
		"sin cabecera":       func(r *http.Request) { r.Header.Del("Authorization") },
		"cabecera vacía":     withHeader("Authorization", ""),
		"solo el esquema":    withHeader("Authorization", "Bearer"),
		"token vacío":        withHeader("Authorization", "Bearer  "),
		"otro esquema":       withHeader("Authorization", "Basic "+f.token),
		"token desconocido":  withToken("nt_desconocido"),
		"token desactivado":  withToken(disabled),
		"token con espacios": withToken(f.token + " x"),
		"dos cabeceras":      withHeader("Authorization", "Bearer "+f.token, "Bearer "+f.token),
	}
	for name, opt := range cases {
		t.Run(name, func(t *testing.T) {
			w := f.notify(okBody, opt)
			wantError(t, w, 401, "unauthorized")
			if got := w.Header().Get("WWW-Authenticate"); got != "Bearer" {
				t.Errorf("WWW-Authenticate = %q", got)
			}
		})
	}
	if w := f.notify(okBody, withHeader("Authorization", "bearer "+f.token)); w.Code != 200 {
		t.Errorf("el esquema no distingue mayúsculas: estado = %d", w.Code)
	}
}

// M1: cada comprobación gana a todas las que vienen después.
func TestNotifyCheckOrder(t *testing.T) {
	f := newFixture(t)
	huge := strings.Repeat("x", MaxNotifyBodyBytes+1)
	badToken := withToken("nt_malo")
	badKey := withHeader("Idempotency-Key", "a b")
	_, limited := f.addToken(1, true)
	useLimited := withToken(limited)

	f.operational = false
	r := httptest.NewRequest(http.MethodGet, "/notify", nil)
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	if w.Code != 405 || w.Header().Get("Allow") != "POST" || w.Body.Len() != 0 {
		t.Errorf("método antes que nodo operativo: %d %v %q", w.Code, w.Header(), w.Body)
	}
	wantError(t, f.notify(huge, badToken, badKey), 503, "unavailable")

	f.operational = true
	wantError(t, f.notify(huge, badToken, badKey), 401, "unauthorized")

	if w := f.notify(okBody, useLimited); w.Code != 200 {
		t.Fatalf("primer mensaje: %d", w.Code)
	}
	wantError(t, f.notify(huge, useLimited, badKey), 429, "rate_limited")
	wantError(t, f.notify(huge, badKey), 413, "body_too_large")
	wantError(t, f.notify(`{`, badKey), 400, "invalid_json")
	wantError(t, f.notify(`{"message":""}`, badKey), 400, "invalid_message")
	wantError(t, f.notify(okBody, badKey), 400, "invalid_idempotency_key")
	if n := len(f.engine.seen()); n != 1 {
		t.Errorf("el motor recibió %d mensajes, se esperaba 1", n)
	}
}

// S6, N15, N16: sin configurar o no operativo responde 503, y vuelve a aceptar sin reiniciar.
func TestNotifyFollowsRuntime(t *testing.T) {
	f := newFixture(t)
	f.configured = false
	wantError(t, f.notify(okBody), 503, "unavailable")
	f.configured, f.operational = true, false
	wantError(t, f.notify(okBody), 503, "unavailable")
	f.operational = true
	if w := f.notify(okBody); w.Code != 200 {
		t.Errorf("operativo otra vez: estado = %d", w.Code)
	}
}

// contratos.md 1: otro método en /notify es 405.
func TestNotifyMethods(t *testing.T) {
	f := newFixture(t)
	for _, m := range []string{"GET", "HEAD", "PUT", "PATCH", "DELETE", "OPTIONS"} {
		r := httptest.NewRequest(m, "/notify", nil)
		w := httptest.NewRecorder()
		f.handler.ServeHTTP(w, r)
		if w.Code != 405 || w.Header().Get("Allow") != "POST" {
			t.Errorf("%s: %d, Allow %q", m, w.Code, w.Header().Get("Allow"))
		}
	}
}

// M11: capacidad igual al límite, reposición continua, Retry-After entero y cubos independientes.
func TestTokenRateLimit(t *testing.T) {
	f := newFixture(t)
	_, secret := f.addToken(3, true)
	three := withToken(secret)
	for i := range 3 {
		if w := f.notify(okBody, three); w.Code != 200 {
			t.Fatalf("mensaje %d: %d", i, w.Code)
		}
	}
	w := f.notify(okBody, three)
	wantError(t, w, 429, "rate_limited")
	if got := w.Header().Get("Retry-After"); got != "20" {
		t.Errorf("Retry-After = %q, se esperaba 20", got)
	}
	if w := f.notify(okBody); w.Code != 200 {
		t.Errorf("otro token quedó limitado: %d", w.Code)
	}

	f.clock.Advance(19500 * time.Millisecond)
	w = f.notify(okBody, three)
	wantError(t, w, 429, "rate_limited")
	if got := w.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, se esperaba 1", got)
	}
	f.clock.Advance(500 * time.Millisecond)
	if w := f.notify(okBody, three); w.Code != 200 {
		t.Errorf("tras 20 s debe haber una ficha: %d", w.Code)
	}
	wantError(t, f.notify(okBody, three), 429, "rate_limited")
}

// M11: el límite del token se lee en cada petición.
func TestTokenRateLimitChange(t *testing.T) {
	f := newFixture(t)
	id, secret := f.addToken(1, true)
	if w := f.notify(okBody, withToken(secret)); w.Code != 200 {
		t.Fatal(w.Code)
	}
	wantError(t, f.notify(okBody, withToken(secret)), 429, "rate_limited")
	_, err := f.state.PutLocal(model.KindToken, id, model.TokenData{
		ClientID: f.clientID, Hash: model.HashToken(secret), Prefix: secret[:7], RateLimit: 6000, Enabled: true,
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	f.clock.Advance(10 * time.Millisecond)
	if w := f.notify(okBody, withToken(secret)); w.Code != 200 {
		t.Errorf("con el límite nuevo una ficha tarda 10 ms: %d", w.Code)
	}
}

// M12: 60 inválidos por minuto en todo el nodo; los válidos no se ven afectados.
func TestInvalidTokenLimit(t *testing.T) {
	f := newFixture(t)
	for i := range 60 {
		wantError(t, f.notify(okBody, withToken("nt_malo"+strconv.Itoa(i))), 401, "unauthorized")
	}
	w := f.notify(okBody, withToken("nt_otro"))
	wantError(t, w, 429, "rate_limited")
	if got := w.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q", got)
	}
	if w := f.notify(okBody); w.Code != 200 {
		t.Errorf("token válido: %d", w.Code)
	}
	f.clock.Advance(time.Minute)
	wantError(t, f.notify(okBody, withToken("nt_otro")), 401, "unauthorized")
}

func TestRateLimiterMemoryAndClock(t *testing.T) {
	l := newRateLimiter()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range 100 {
		l.allow(strconv.Itoa(i), 60, now)
	}
	now = now.Add(2 * time.Minute)
	l.allow("x", 60, now)
	if len(l.fullAt) != 1 {
		t.Errorf("quedan %d cubos, se esperaba 1", len(l.fullAt))
	}
	// Un reloj que retrocede no bloquea el token más de un minuto.
	ok, wait := l.allow("x", 1, now.Add(-24*time.Hour))
	if ok || wait > time.Minute {
		t.Errorf("tras retroceder el reloj: %v, espera %v", ok, wait)
	}
	for _, limit := range []int{1, 7, 59, 6000} {
		l := newRateLimiter()
		for i := range limit {
			if ok, _ := l.allow("k", limit, now); !ok {
				t.Fatalf("límite %d: rechazó el mensaje %d", limit, i+1)
			}
		}
		ok, wait := l.allow("k", limit, now)
		if ok {
			t.Errorf("límite %d: aceptó uno de más", limit)
		}
		if s := retryAfterSeconds(wait); s < 1 || s > 60 {
			t.Errorf("límite %d: Retry-After %d", limit, s)
		}
	}
}

// contratos.md 1: /health responde siempre, también sin configurar (S6).
func TestHealth(t *testing.T) {
	f := newFixture(t)
	f.configured = false
	for _, method := range []string{"GET", "HEAD"} {
		w := httptest.NewRecorder()
		f.handler.ServeHTTP(w, httptest.NewRequest(method, "/health", nil))
		if w.Code != 200 || w.Body.String() != "ok" || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
			t.Errorf("%s /health: %d %q %v", method, w.Code, w.Body, w.Header())
		}
	}
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, httptest.NewRequest("POST", "/health", nil))
	if w.Code != 404 || w.Body.Len() != 0 {
		t.Errorf("POST /health: %d %q", w.Code, w.Body)
	}
}

// contratos.md 1: /sync se delega entero; sin configurar o con otro método, 404 sin cuerpo.
func TestSyncRoute(t *testing.T) {
	f := newFixture(t)
	do := func(method string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		f.handler.ServeHTTP(w, httptest.NewRequest(method, "/sync", strings.NewReader("sobre")))
		return w
	}
	if w := do("POST"); w.Code != 200 || w.Body.String() != "sobre" {
		t.Errorf("POST /sync: %d %q", w.Code, w.Body)
	}
	// N16: un nodo que no acepta mensajes sigue atendiendo a los demás.
	f.operational = false
	if w := do("POST"); w.Code != 200 {
		t.Errorf("POST /sync no operativo: %d", w.Code)
	}
	if w := do("GET"); w.Code != 404 || w.Body.Len() != 0 {
		t.Errorf("GET /sync: %d %q", w.Code, w.Body)
	}
	f.configured = false
	if w := do("POST"); w.Code != 404 || w.Body.Len() != 0 {
		t.Errorf("POST /sync sin configurar: %d %q", w.Code, w.Body)
	}
}

// rawRequest envía una petición sin que el cliente de Go normalice la ruta.
func rawRequest(t *testing.T, addr, request string) (*http.Response, string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("respuesta de %q: %v", request, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, string(body)
}

// contratos.md 1: cualquier otra ruta es 404 sin cuerpo, sin redirecciones ni normalización.
func TestUnknownPaths(t *testing.T) {
	f := newFixture(t)
	srv := httptest.NewServer(f.handler)
	defer srv.Close()
	addr := srv.Listener.Addr().String()
	for _, path := range []string{
		"/", "/api/login", "/index.html", "//", "//notify", "/notify/", "/notify//", "//sync", "/sync/",
		"/./notify", "/x/../notify", "/x/../sync", "/health/", "//health", "/health/../health", "/Notify", "/NOTIFY",
		"/Sync", "/HEALTH", "/%6Eotify", "/notify%2F", "/notify%20", "/sync%00", "/notify;a=1", "/.", "/..",
	} {
		for _, method := range []string{"GET", "POST"} {
			resp, body := rawRequest(t, addr, fmt.Sprintf("%s %s HTTP/1.1\r\nHost: n\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", method, path))
			if resp.StatusCode != 404 || body != "" || resp.Header.Get("Location") != "" {
				t.Errorf("%s %s: %d, cuerpo %q, Location %q", method, path, resp.StatusCode, body, resp.Header.Get("Location"))
			}
		}
	}
	if resp, _ := rawRequest(t, addr, "GET /health?x=1 HTTP/1.1\r\nHost: n\r\nConnection: close\r\n\r\n"); resp.StatusCode != 200 {
		t.Errorf("/health con consulta: %d", resp.StatusCode)
	}
}

// Un fallo inesperado no tumba el proceso, no se filtra y no parece un rechazo de clave.
func TestPanicRecovery(t *testing.T) {
	f := newFixture(t)
	f.engine.result = func(in delivery.AcceptInput) delivery.NotifyResult { panic("dato " + in.Message) }
	wantError(t, f.notify(`{"message":"contenido-secreto"}`), 503, "unavailable")

	f.sync = http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		var m map[string]int
		m["x"] = 1
	})
	srv := httptest.NewUnstartedServer(f.handler)
	srv.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	srv.Start()
	defer srv.Close()
	if resp, err := http.Post(srv.URL+"/sync", "application/json", strings.NewReader("{}")); err == nil {
		resp.Body.Close()
		t.Errorf("/sync respondió %d tras un fallo; debía cortar la conexión", resp.StatusCode)
	}

	logs := f.logs.String()
	if !strings.Contains(logs, "fallo inesperado") || !strings.Contains(logs, "assignment to entry in nil map") {
		t.Errorf("faltan los fallos en el registro: %s", logs)
	}
	if strings.Contains(logs, "contenido-secreto") {
		t.Error("el registro contiene el mensaje")
	}
}

// G2: el registro lleva ID y estado, y nada de lo que envió el cliente.
func TestLogsHaveNoSecrets(t *testing.T) {
	f := newFixture(t)
	key := "clave-privada-77"
	f.notify(`{"title":"titulo-privado","message":"mensaje-privado","category":"c"}`, withHeader("Idempotency-Key", key))
	f.notify(`{"message":5,"title":"titulo-privado"}`, withHeader("Idempotency-Key", key))
	f.notify(okBody, withToken("nt_token-malo"))
	logs := f.logs.String()
	for _, secret := range []string{f.token, key, "titulo-privado", "mensaje-privado", "nt_token-malo"} {
		if strings.Contains(logs, secret) {
			t.Errorf("el registro contiene %q", secret)
		}
	}
	for _, want := range []string{model.MessageID(f.tokenID, key), f.tokenID, `"status":"sent"`, "duration_ms"} {
		if !strings.Contains(logs, want) {
			t.Errorf("falta %q en el registro: %s", want, logs)
		}
	}
}

// M2: un cuerpo cortado o comprimido es 400 y nunca llega al motor, aunque su comienzo sea válido.
func TestNotifyBrokenBodies(t *testing.T) {
	f := newFixture(t)
	srv := httptest.NewServer(f.handler)
	defer srv.Close()
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write([]byte(okBody))
	_ = zw.Close()

	for name, tc := range map[string]struct{ headers, body string }{
		"cortado":               {fmt.Sprintf("Content-Length: %d\r\n", len(okBody)+20), okBody},
		"fragmentado y cortado": {"Transfer-Encoding: chunked\r\n", fmt.Sprintf("%x\r\n%s\r\n", len(okBody), okBody)},
		"comprimido":            {fmt.Sprintf("Content-Encoding: gzip\r\nContent-Length: %d\r\n", gz.Len()), gz.String()},
	} {
		conn, err := net.Dial("tcp", srv.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		fmt.Fprintf(conn, "POST /notify HTTP/1.1\r\nHost: n\r\nAuthorization: Bearer %s\r\n%s\r\n%s", f.token, tc.headers, tc.body)
		_ = conn.(*net.TCPConn).CloseWrite()
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = conn.Close()
		if resp.StatusCode != 400 || !strings.Contains(string(body), `"invalid_json"`) {
			t.Errorf("%s: %d %s", name, resp.StatusCode, body)
		}
	}
	if n := len(f.engine.seen()); n != 0 {
		t.Errorf("el motor recibió %d mensajes", n)
	}
}
