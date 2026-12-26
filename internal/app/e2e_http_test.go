package app

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/cookiejar"
	"strings"
	"testing"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// adminClient usa la API privada como el panel: con cookies y la cabecera Origin.
type adminClient struct {
	t    *testing.T
	base string
	http *http.Client
}

func (n *testNode) admin() *adminClient {
	n.t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		n.t.Fatal(err)
	}
	return &adminClient{t: n.t, base: "http://" + n.app.AdminAddr(), http: &http.Client{Jar: jar}}
}

func (c *adminClient) call(method, path string, body any, wantStatus int, out any) {
	c.t.Helper()
	var raw []byte
	if body != nil {
		var err error
		if raw, err = json.Marshal(body); err != nil {
			c.t.Fatal(err)
		}
	}
	req, err := http.NewRequest(method, c.base+path, bytes.NewReader(raw))
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Origin", c.base)
	r := do(c.t, c.http, req)
	if r.status != wantStatus {
		c.t.Fatalf("%s %s = %d %s, se esperaba %d", method, path, r.status, r.body, wantStatus)
	}
	if out != nil {
		if err := json.Unmarshal([]byte(r.body), out); err != nil {
			c.t.Fatalf("%s %s: %v en %s", method, path, err, r.body)
		}
	}
}

// Recorrido completo solo por HTTP: crear, invitar, unir, crear cliente, token, destino y ruta,
// notificar, apagar un nodo y relevarlo.
func TestFullJourneyOverHTTP(t *testing.T) {
	t.Parallel()
	a, b := newTestNode(t).start(), newTestNode(t).start()
	adminA, adminB := a.admin(), b.admin()

	var state struct {
		Configured bool `json:"configured"`
	}
	adminA.call("GET", "/api/setup", nil, 200, &state)
	if state.Configured {
		t.Fatal("el nodo vacío figura configurado")
	}
	var created struct {
		KeyFile struct{ Name, Content string } `json:"key_file"`
	}
	adminA.call("POST", "/api/setup", map[string]any{
		"mode": "create", "code": a.app.Setup().CurrentCode(), "username": "admin", "password": testPassword,
		"node_id": "alfa", "url": a.url(),
	}, 201, &created)
	if created.KeyFile.Content == "" {
		t.Error("falta la copia de la clave")
	}

	var invite struct {
		Code string `json:"code"`
	}
	adminA.call("POST", "/api/cluster/nodes", map[string]any{"id": "beta", "url": b.url(), "rejoin": false}, 201, &invite)
	adminB.call("POST", "/api/setup", map[string]any{
		"mode": "join", "code": b.app.Setup().CurrentCode(), "invite": invite.Code,
	}, 200, nil)
	adminB.call("POST", "/api/login", map[string]any{"username": "admin", "password": testPassword}, 200, nil)

	var client struct {
		ID string `json:"id"`
	}
	adminA.call("POST", "/api/clients", map[string]any{"name": "Servidores"}, 201, &client)
	var token struct {
		Token struct {
			ID string `json:"id"`
		} `json:"token"`
		Secret string `json:"secret"`
	}
	adminA.call("POST", "/api/clients/"+client.ID+"/tokens", map[string]any{"rate_limit": 600}, 201, &token)
	var dest struct {
		ID string `json:"id"`
	}
	adminA.call("POST", "/api/destinations", map[string]any{
		"name": "Guardia", "type": "telegram", "config": map[string]any{"chat_id": "-1001234"},
		"secrets": map[string]any{"bot_token": testBotToken},
	}, 201, &dest)
	adminA.call("PUT", "/api/routes", map[string]any{
		"token_id": token.Token.ID, "category": "", "destination_ids": []string{dest.ID},
	}, 200, nil)
	b.waitConfig(credentials{tokenID: token.Token.ID, secret: token.Secret})

	first := unique("por http")
	wantStatus(t, a.notify(token.Secret, unique("k"), first), 200, "sent")
	if a.sender.count(first) != 1 {
		t.Error("el mensaje no llegó al canal")
	}

	// alfa acepta, no puede enviar y se cae; beta termina el trabajo y lo muestra en su panel.
	a.sender.setRespond(hang)
	second := unique("relevado")
	r := a.notify(token.Secret, unique("k"), second)
	wantStatus(t, r, 202, "accepted")
	a.crash()
	eventually(t, "beta releva a alfa", func() bool { return b.sender.count(second) == 1 })
	var detail struct {
		Status, Owner, Message string
	}
	eventually(t, "beta lo muestra enviado", func() bool {
		adminB.call("GET", "/api/messages/"+r.ID, nil, 200, &detail)
		return detail.Status == string(model.MessageSent)
	})
	if detail.Owner != "beta" || detail.Message != second {
		t.Errorf("detalle = %+v", detail)
	}

	var status struct {
		Self  string
		Nodes []struct{ ID string }
		Queue struct{ Capacity int }
	}
	adminB.call("GET", "/api/cluster", nil, 200, &status)
	if status.Self != "beta" || len(status.Nodes) != 2 || status.Queue.Capacity == 0 {
		t.Errorf("clúster = %+v", status)
	}

	mustNotContain(t, a.logs.String()+b.logs.String(), map[string]string{
		"la contraseña": testPassword, "la invitación": invite.Code, "el token": token.Secret,
		"el token del bot": testBotToken, "el mensaje": second, "el título": "titulo-de-prueba",
		"cluster.key": strings.TrimSpace(created.KeyFile.Content),
	})
}
