package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/setup"
)

const (
	testPassword = "contraseña-de-prueba-91"
	testBotToken = "123456789:AAbot-token-de-prueba-secreto-xyz"
)

// logBuffer guarda el registro de un nodo; lo escriben varias goroutines.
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

// fakeSender hace de canal externo. respond decide el resultado; sin él, todo se envía.
type fakeSender struct {
	mu      sync.Mutex
	sent    []channel.Request
	respond func(ctx context.Context, req channel.Request) error
}

func (s *fakeSender) Send(ctx context.Context, req channel.Request) error {
	s.mu.Lock()
	respond := s.respond
	s.mu.Unlock()
	if respond != nil {
		if err := respond(ctx, req); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.sent = append(s.sent, req)
	s.mu.Unlock()
	return nil
}

func (s *fakeSender) setRespond(fn func(ctx context.Context, req channel.Request) error) {
	s.mu.Lock()
	s.respond = fn
	s.mu.Unlock()
}

// count devuelve cuántas veces se envió un texto.
func (s *fakeSender) count(message string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.sent {
		if r.Message == message {
			n++
		}
	}
	return n
}

// hang deja el envío esperando hasta que se cancele, como un canal que no contesta.
func hang(ctx context.Context, _ channel.Request) error {
	<-ctx.Done()
	return &channel.SendError{Kind: channel.ErrorTemporary, Message: "sin respuesta"}
}

func failTemporary(context.Context, channel.Request) error {
	return &channel.SendError{Kind: channel.ErrorTemporary, Message: "caído"}
}

// network es la salida a la red de un nodo; se puede cortar como si se cayera la máquina.
type network struct {
	base http.RoundTripper
	down atomic.Bool
}

func (n *network) RoundTrip(r *http.Request) (*http.Response, error) {
	if n.down.Load() {
		return nil, errors.New("red caída")
	}
	return n.base.RoundTrip(r)
}

type testNode struct {
	t      *testing.T
	dir    string
	opts   Options
	app    *App
	sender *fakeSender
	net    *network
	logs   *logBuffer

	budgets stopBudgets
}

// fastDelivery acorta los tiempos del motor para no esperar de verdad en las pruebas.
func fastDelivery() delivery.Options {
	return delivery.Options{
		NotifyWait:           600 * time.Millisecond,
		LeaseInterval:        60 * time.Millisecond,
		FailoverStep:         250 * time.Millisecond,
		CopyRetryInterval:    40 * time.Millisecond,
		DoneRetryInterval:    40 * time.Millisecond,
		FailoverStateTimeout: 200 * time.Millisecond,
		StartupStateTimeout:  300 * time.Millisecond,
		ShutdownWait:         200 * time.Millisecond,
	}
}

func newTestNode(t *testing.T, tweak ...func(*Options)) *testNode {
	t.Helper()
	client := newPeerClient()
	n := &testNode{
		t:      t,
		dir:    filepath.Join(t.TempDir(), "data"),
		sender: &fakeSender{},
		net:    &network{base: client.Transport},
		logs:   &logBuffer{},
	}
	client.Transport = n.net
	n.opts = Options{
		DataDir:    n.dir,
		PublicAddr: "127.0.0.1:0",
		AdminAddr:  "127.0.0.1:0",
		Panel:      fstest.MapFS{"index.html": {Data: []byte("<!doctype html>panel")}},
		Logger:     slog.New(slog.NewJSONHandler(n.logs, nil)),
		Sender:     n.sender,
		HTTPClient: client,
		Delivery:   fastDelivery(),
	}
	for _, fn := range tweak {
		fn(&n.opts)
	}
	t.Cleanup(func() {
		if n.app != nil {
			n.app.Shutdown()
		}
		if t.Failed() {
			t.Logf("registro de %s:\n%s", n.id(), n.logs)
		}
	})
	return n
}

func (n *testNode) start() *testNode {
	n.t.Helper()
	if err := n.tryStart(); err != nil {
		n.t.Fatalf("arrancar: %v", err)
	}
	return n
}

func (n *testNode) tryStart() error {
	a, err := New(n.opts)
	if err != nil {
		return err
	}
	if n.budgets != (stopBudgets{}) {
		a.budgets = n.budgets
	}
	if err := a.Start(); err != nil {
		return err
	}
	n.app = a
	// Un reinicio vuelve a escuchar en el mismo puerto: es la dirección que conocen los demás.
	n.opts.PublicAddr = a.PublicAddr()
	return nil
}

func (n *testNode) stop() {
	n.app.Shutdown()
	n.app = nil
}

// crash imita la caída de la máquina: nadie llega al nodo y el nodo no llega a nadie.
func (n *testNode) crash() {
	n.net.down.Store(true)
	n.sender.setRespond(hang)
	_ = n.app.public.srv.Close()
	_ = n.app.public.ln.Close()
}

func (n *testNode) id() string {
	if n.app == nil || n.app.Runtime() == nil {
		return "nodo"
	}
	return n.app.Runtime().NodeID
}

func (n *testNode) url() string { return "http://" + n.opts.PublicAddr }

// create completa el asistente para crear el clúster. El contexto se cancela al volver, como el de
// una petición HTTP.
func (n *testNode) create(nodeID string) setup.CreateResult {
	n.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	url := n.url()
	res, err := n.app.Setup().Create(ctx, setup.CreateRequest{
		Code: n.app.Setup().CurrentCode(), Username: "admin", Password: testPassword, NodeID: nodeID, URL: &url,
	})
	if err != nil {
		n.t.Fatalf("crear el clúster: %v", err)
	}
	return res
}

// join une un nodo sin configurar al clúster de n.
func (n *testNode) join(other *testNode, nodeID string) string {
	n.t.Helper()
	inv, err := n.app.Runtime().Cluster.CreateInvite(nodeID, other.url(), false)
	if err != nil {
		n.t.Fatalf("invitar a %s: %v", nodeID, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := other.app.Setup().Join(ctx, setup.JoinRequest{Code: other.app.Setup().CurrentCode(), Invite: inv.Code}); err != nil {
		n.t.Fatalf("unir a %s: %v", nodeID, err)
	}
	return inv.Code
}

// newCluster arranca y une los nodos alfa, beta y gamma, según cuántos se pidan.
func newCluster(t *testing.T, size int, tweak ...func(*Options)) []*testNode {
	t.Helper()
	names := []string{"alfa", "beta", "gamma"}
	nodes := make([]*testNode, size)
	for i := range nodes {
		nodes[i] = newTestNode(t, tweak...).start()
	}
	nodes[0].create(names[0])
	for i := 1; i < size; i++ {
		nodes[0].join(nodes[i], names[i])
	}
	for _, n := range nodes {
		eventually(t, "todos los nodos conocidos en "+n.id(), func() bool {
			return len(n.app.Runtime().State.Snapshot().EnabledNodes()) == size
		})
	}
	return nodes
}

func (n *testNode) put(kind model.Kind, id string, data any) string {
	n.t.Helper()
	if id == "" {
		var err error
		if id, err = model.GenerateID(kind); err != nil {
			n.t.Fatal(err)
		}
	}
	if _, err := n.app.Runtime().State.PutLocal(kind, id, data, false); err != nil {
		n.t.Fatalf("guardar %s: %v", kind, err)
	}
	return id
}

type credentials struct{ tokenID, secret, destinationID string }

// configure crea un cliente con su token, un destino y la ruta por defecto que los une.
func (n *testNode) configure() credentials {
	n.t.Helper()
	secret, prefix, hash, err := model.GenerateTokenSecret()
	if err != nil {
		n.t.Fatal(err)
	}
	client := n.put(model.KindClient, "", model.ClientData{Name: "Servidores", Enabled: true})
	c := credentials{secret: secret}
	c.tokenID = n.put(model.KindToken, "", model.TokenData{
		ClientID: client, Hash: hash, Prefix: prefix, RateLimit: 6000, Enabled: true,
	})
	c.destinationID = n.put(model.KindDestination, "", model.DestinationData{
		Name: "Guardia", Type: model.DestinationTelegram, Enabled: true,
		Config:  json.RawMessage(`{"chat_id":"-1001234"}`),
		Secrets: model.DestinationSecrets{BotToken: testBotToken},
	})
	n.put(model.KindRoute, "", model.RouteData{TokenID: c.tokenID, DestinationID: c.destinationID})
	return c
}

// waitConfig espera a que el nodo conozca el token y su ruta.
func (n *testNode) waitConfig(c credentials) {
	n.t.Helper()
	eventually(n.t, "configuración replicada en "+n.id(), func() bool {
		snap := n.app.Runtime().State.Snapshot()
		_, ok := snap.TokenByHash(model.HashToken(c.secret))
		return ok && len(snap.DestinationsFor(c.tokenID, "")) == 1
	})
}

type reply struct {
	status int
	header http.Header
	body   string

	ID             string `json:"id"`
	IdempotencyKey string `json:"idempotency_key"`
	Status         string `json:"status"`
	Error          string `json:"error"`
}

func (n *testNode) notify(token, key, message string) reply {
	n.t.Helper()
	body, _ := json.Marshal(map[string]string{"title": "titulo-de-prueba", "message": message})
	req, err := http.NewRequest(http.MethodPost, n.url()+"/notify", bytes.NewReader(body))
	if err != nil {
		n.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", key)
	return do(n.t, http.DefaultClient, req)
}

func do(t *testing.T, client *http.Client, req *http.Request) reply {
	t.Helper()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", req.Method, req.URL.Path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("leer respuesta de %s: %v", req.URL.Path, err)
	}
	r := reply{status: resp.StatusCode, header: resp.Header, body: string(raw)}
	_ = json.Unmarshal(raw, &r)
	return r
}

func wantStatus(t *testing.T, r reply, status int, detail string) {
	t.Helper()
	if r.status != status || (r.Status != detail && r.Error != detail) {
		t.Fatalf("respuesta = %d %s, se esperaba %d con %q", r.status, r.body, status, detail)
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("no ocurrió a tiempo: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (n *testNode) message(id string) (model.Message, bool) {
	n.t.Helper()
	m, ok, err := n.app.Runtime().Engine.GetMessage(id)
	if err != nil {
		n.t.Fatalf("leer mensaje: %v", err)
	}
	return m, ok
}

func mustNotContain(t *testing.T, logs string, secrets map[string]string) {
	t.Helper()
	for name, secret := range secrets {
		if secret == "" {
			t.Fatalf("falta el valor de %s", name)
		}
		if strings.Contains(logs, secret) {
			t.Errorf("el registro contiene %s", name)
		}
	}
}

func unique(prefix string) string { return fmt.Sprintf("%s-%d", prefix, uniqueSeq.Add(1)) }

var uniqueSeq atomic.Int64
