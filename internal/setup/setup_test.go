package setup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestSetupCodeAndRotation_P1(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))

	svc, err := New(Options{
		DataDir: t.TempDir(),
		Logger:  logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	code1 := svc.CurrentCode()
	if !regexp.MustCompile(`^[ABCDEFGHJKMNPQRSTUVWXYZ23456789]{4}-[ABCDEFGHJKMNPQRSTUVWXYZ23456789]{4}$`).MatchString(code1) {
		t.Fatalf("formato de código inicial inválido: %q", code1)
	}
	if !strings.Contains(buf.String(), `"msg":"codigo de configuracion"`) || !strings.Contains(buf.String(), code1) {
		t.Fatalf("P1: el log debe contener el código inicial: %s", buf.String())
	}

	// 9 fallos no rotan el código.
	for range 9 {
		if svc.ValidateCode("WRONG-CODE") {
			t.Fatal("código erróneo no debe validarse")
		}
	}
	if svc.CurrentCode() != code1 {
		t.Fatal("el código no debe rotar antes de 10 fallos")
	}

	// El 10.º fallo rota el código y lo imprime en el log.
	if svc.ValidateCode("WRONG-CODE") {
		t.Fatal("código erróneo no debe validarse")
	}
	code2 := svc.CurrentCode()
	if code2 == code1 {
		t.Fatal("P1: tras 10 fallos el código debe cambiar")
	}
	if !strings.Contains(buf.String(), code2) {
		t.Fatalf("P1: el log debe imprimir el código nuevo tras rotar")
	}
	if !svc.ValidateCode(strings.ToLower(code2)) {
		t.Fatal("ValidateCode debería aceptar minúsculas normalizadas")
	}
}

func TestPasswordPolicyAndArgon2id_P2(t *testing.T) {
	t.Parallel()
	if err := ValidatePassword("short"); !errors.Is(err, ErrInvalidPassword) {
		t.Fatalf("P2: contraseña corta debe fallar, obtuve %v", err)
	}
	if err := ValidatePassword(strings.Repeat("a", 129)); !errors.Is(err, ErrInvalidPassword) {
		t.Fatalf("P2: contraseña >128 chars debe fallar, obtuve %v", err)
	}

	hash, err := HashPassword("correct-horse-battery-staple")
	if err != nil {
		t.Fatalf("HashPassword: %v", err)
	}
	if !strings.HasPrefix(hash, "$argon2id$v=19$m=65536,t=3,p=1$") {
		t.Fatalf("P2: parámetros Argon2id inesperados en hash %s", hash)
	}
	ok, err := VerifyPassword("correct-horse-battery-staple", hash)
	if err != nil || !ok {
		t.Fatalf("VerifyPassword correcta falló: ok=%v err=%v", ok, err)
	}
	ok, err = VerifyPassword("wrong-password-value", hash)
	if err != nil || ok {
		t.Fatalf("VerifyPassword incorrecta no debe coincidir: ok=%v err=%v", ok, err)
	}
	// DummyVerify no entra en pánico y ejecuta el mismo costo.
	DummyVerify("anything")
}

func TestCreateAndJoinClusterWithoutRestart(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	handlers := make(map[string]http.Handler)
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			mu.Lock()
			h := handlers[req.URL.Hostname()]
			mu.Unlock()
			if h == nil {
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
			}
			rec := httptest.NewRecorder()
			rec.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
			h.ServeHTTP(rec, req)
			return rec.Result(), nil
		}),
	}

	var buf1, buf2 bytes.Buffer
	var conf1, conf2 ConfiguredNode

	// Crear nodo n1.
	svc1, err := New(Options{
		DataDir:    t.TempDir(),
		Logger:     slog.New(slog.NewJSONHandler(&buf1, nil)),
		HTTPClient: client,
		OnConfigured: func(n ConfiguredNode) {
			conf1 = n
			mu.Lock()
			handlers["n1"] = n.Cluster
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	u1 := "https://n1"
	res1, err := svc1.Create(context.Background(), CreateRequest{
		Code:     svc1.CurrentCode(),
		Username: "dylan",
		Password: "super-secret-password-123",
		NodeID:   "n1",
		URL:      &u1,
	})
	if err != nil {
		t.Fatalf("Create n1: %v", err)
	}
	defer func() {
		conf1.Cluster.Stop()
		_ = conf1.Store.Close()
	}()
	if !svc1.IsConfigured() {
		t.Fatal("svc1 debe quedar configurado sin reiniciar")
	}
	if res1.KeyFile.Name != "heraldmesh-n1-cluster.key" {
		t.Fatalf("nombre de key_file inesperado: %s", res1.KeyFile.Name)
	}
	var kf keyring.KeyFile
	if err := json.Unmarshal([]byte(res1.KeyFile.Content), &kf); err != nil || kf.Epoch != 1 {
		t.Fatalf("key_file inválido: err=%v kf=%+v", err, kf)
	}
	// Crear una segunda vez falla.
	if _, err := svc1.Create(context.Background(), CreateRequest{}); !errors.Is(err, ErrAlreadyConfigured) {
		t.Fatalf("esperaba ErrAlreadyConfigured, obtuve %v", err)
	}

	// Invitar a n2 desde n1.
	inv, err := conf1.Cluster.CreateInvite("n2", "https://n2", false)
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}

	// Unir nodo n2.
	svc2, err := New(Options{
		DataDir:    t.TempDir(),
		Logger:     slog.New(slog.NewJSONHandler(&buf2, nil)),
		HTTPClient: client,
		OnConfigured: func(n ConfiguredNode) {
			conf2 = n
			mu.Lock()
			handlers["n2"] = n.Cluster
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	res2, err := svc2.Join(context.Background(), JoinRequest{
		Code:   svc2.CurrentCode(),
		Invite: inv.Code,
	})
	if err != nil {
		t.Fatalf("Join n2: %v", err)
	}
	defer func() {
		conf2.Cluster.Stop()
		_ = conf2.Store.Close()
	}()
	if res2.NodeID != "n2" || len(res2.Nodes) != 2 {
		t.Fatalf("Join n2 resultado inesperado: %+v", res2)
	}
	if !svc2.IsConfigured() {
		t.Fatal("svc2 debe quedar configurado sin reiniciar")
	}
	if !conf1.Cluster.IsOperational() || !conf2.Cluster.IsOperational() {
		t.Fatal("ambos nodos deben quedar operativos sin reiniciar")
	}
	// G2: los logs no deben contener la contraseña ni el código de invitación.
	if strings.Contains(buf1.String(), "super-secret-password-123") || strings.Contains(buf2.String(), inv.Code) {
		t.Fatal("G2: los logs contienen datos sensibles")
	}
}
