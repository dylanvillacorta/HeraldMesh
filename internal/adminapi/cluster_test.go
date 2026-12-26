package adminapi

import (
	"encoding/base64"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/cluster"
	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func (n *testNode) status() object {
	n.t.Helper()
	return n.do("GET", "/api/cluster", nil).want(http.StatusOK).object()
}

// node devuelve un nodo de la pantalla de clúster.
func (n *testNode) node(id string) object {
	n.t.Helper()
	nodes := objects(n.t, n.status()["nodes"])
	i := slices.IndexFunc(nodes, func(o object) bool { return o["id"] == id })
	if i < 0 {
		n.t.Fatalf("%s no ve a %s: %v", n.id, id, nodes)
	}
	return nodes[i]
}

func TestClusterStatus(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	keyID := n.rt().Cluster.Status().KeyID
	wantJSON(t, n.status(), `{"self":"n1","epoch":1,"key_id":"`+keyID+`","state":"ok",
		"nodes":[{"id":"n1","url":"https://n1.test","enabled":true,"self":true,"status":"ok","last_ok_at":null,"last_error":null,
			"clock_skew_ms":0,"config_in_sync":true}],
		"invites":[],"conflicts":[],"warnings":[],"rotation":null,"queue":{"owned":0,"copies":0,"capacity":10000},
		"disk":{"ok":true,"read_only":false,"error":null},"settings":{"history_days":30}}`)
}

func TestInviteNode(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	got := n.do("POST", "/api/cluster/nodes", object{"id": " n2 ", "url": "https://n2.test/", "rejoin": false}, deliversSecret).
		want(http.StatusCreated).object()
	wantKeys(t, got, "node_id", "url", "code", "expires_at")
	code := got["code"].(string)
	expires := model.FormatTime(n.clock.Now().Add(15 * time.Minute))
	// Desde aquí, do comprueba que el código no vuelva a salir.
	n.addSecrets(code)
	if got["node_id"] != "n2" || got["url"] != "https://n2.test" || !strings.HasPrefix(code, "hm1_") || got["expires_at"] != expires {
		t.Errorf("invitación %v", got)
	}
	wantJSON(t, n.status()["invites"], `[{"node_id":"n2","url":"https://n2.test","expires_at":"`+expires+`"}]`)

	for _, tc := range []struct {
		body   object
		status int
		code   string
		field  string
	}{
		{object{}, 422, "validation", "id"},
		{object{"id": "N2", "url": "https://n2.test"}, 422, "validation", "id"},
		{object{"id": "-n2", "url": "https://n2.test"}, 422, "validation", "id"},
		{object{"id": strings.Repeat("a", 33), "url": "https://n2.test"}, 422, "validation", "id"},
		{object{"id": "n3"}, 422, "validation", "url"},
		{object{"id": "n3", "url": nil}, 422, "validation", "url"},
		{object{"id": "n3", "url": "n3.test"}, 422, "validation", "url"},
		{object{"id": "n3", "url": "http://n3.ejemplo.com"}, 422, "validation", "url"},
		{object{"id": "n1", "url": "https://n1.test"}, 409, "node_exists", ""},
		{object{"id": "n1", "url": "https://n1.test", "rejoin": true}, 409, "node_exists", ""},
	} {
		n.do("POST", "/api/cluster/nodes", tc.body).wantError(tc.status, tc.code, tc.field)
	}

	n.do("DELETE", "/api/cluster/invites/n2", nil).want(http.StatusNoContent)
	n.do("DELETE", "/api/cluster/invites/n2", nil).wantError(http.StatusNotFound, "not_found", "")
	wantJSON(t, n.status()["invites"], `[]`)
	// El código cancelado ya no sirve.
	joiner := startUnconfigured(t, "n2", onNetwork(n.net))
	joiner.do("POST", "/api/setup", object{"code": joiner.setup.CurrentCode(), "mode": "join", "invite": code}).
		wantError(http.StatusUnprocessableEntity, "join_failed", "")

	n.invite("n2")
	n.clock.Advance(15 * time.Minute)
	n.do("DELETE", "/api/cluster/invites/n2", nil).wantError(http.StatusNotFound, "not_found", "")
}

// N1: sin dirección pública no se puede invitar, y la pantalla lo avisa.
func TestInviteNeedsPublicURL_N1(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	n.do("PATCH", "/api/cluster/nodes/n1", object{"url": nil}).want(http.StatusOK)
	n.do("POST", "/api/cluster/nodes", object{"id": "n2", "url": "https://n2.test"}).
		wantError(http.StatusConflict, "public_url_required", "")
	warnings := objects(t, n.status()["warnings"])
	if len(warnings) != 1 {
		t.Fatalf("avisos %v", warnings)
	}
	wantKeys(t, warnings[0], "code", "severity", "node_id", "message")
	if warnings[0]["code"] != "no_public_url" || warnings[0]["node_id"] != "n1" {
		t.Errorf("aviso %v", warnings[0])
	}
}

func TestPatchNode(t *testing.T) {
	t.Parallel()
	n1 := startNode(t, "n1")
	n2 := joinNode(t, n1, "n2")

	got := n1.do("PATCH", "/api/cluster/nodes/n1", object{"url": "https://nuevo.test/"}).want(http.StatusOK).object()
	wantJSON(t, got, `{"id":"n1","url":"https://nuevo.test","enabled":true,"self":true,"status":"ok","last_ok_at":null,
		"last_error":null,"clock_skew_ms":0,"config_in_sync":true}`)
	// La forma para otro nodo es la misma, con lo que se sabe de él.
	other := n1.do("PATCH", "/api/cluster/nodes/n2", object{"enabled": false}).want(http.StatusOK).object()
	wantKeys(t, other, "id", "url", "enabled", "self", "status", "last_ok_at", "last_error", "clock_skew_ms", "config_in_sync")
	if other["id"] != "n2" || other["enabled"] != false || other["url"] != "https://n2.test" || other["self"] != false {
		t.Errorf("nodo %v", other)
	}
	// N16: el nodo deshabilitado lo sabe y sigue con su panel.
	eventually(t, "n2 se entera de que está deshabilitado", func() bool { return n2.status()["state"] == "disabled" })
	n2.do("PATCH", "/api/cluster/nodes/n2", object{"enabled": true}).want(http.StatusOK)
	if state := n2.status()["state"]; state != "ok" {
		t.Errorf("estado %v", state)
	}

	for _, body := range []object{{"url": ""}, {"url": nil}} {
		n1.do("PATCH", "/api/cluster/nodes/n1", object{"url": "https://n1.test"}).want(http.StatusOK)
		if got := n1.do("PATCH", "/api/cluster/nodes/n1", body).want(http.StatusOK).object(); got["url"] != nil {
			t.Errorf("con %v: %v", body, got)
		}
	}
	n1.do("PATCH", "/api/cluster/nodes/n1", object{"url": "https://n1.test"}).want(http.StatusOK)
	// url ausente la conserva.
	if got := n1.do("PATCH", "/api/cluster/nodes/n1", object{"enabled": nil}).want(http.StatusOK).object(); got["url"] != "https://n1.test" || got["enabled"] != true {
		t.Errorf("nodo %v", got)
	}
	n1.do("PATCH", "/api/cluster/nodes/n1", object{"url": "ftp://n1.test"}).wantError(http.StatusUnprocessableEntity, "validation", "url")
	n1.do("PATCH", "/api/cluster/nodes/n9", object{"enabled": false}).wantError(http.StatusNotFound, "not_found", "")
}

// N7, N8, N9 y N15: quitar un nodo, lo que ve él y su vuelta.
func TestRemoveAndRejoinNode(t *testing.T) {
	t.Parallel()
	n1 := startNode(t, "n1")
	n2 := joinNode(t, n1, "n2")
	// n3 no responde: la rotación queda pendiente de él.
	_, pub, err := keyring.GenerateNodeKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	url := "https://n3.test"
	put(t, n1.rt().State, model.KindNode, "n3", model.NodeData{URL: &url, PublicKey: base64.StdEncoding.EncodeToString(pub), Enabled: true})

	n1.do("DELETE", "/api/cluster/nodes/n1", nil).wantError(http.StatusConflict, "cannot_remove_self", "")
	n1.do("DELETE", "/api/cluster/nodes/n9", nil).wantError(http.StatusNotFound, "not_found", "")
	n1.do("POST", "/api/cluster/nodes", object{"id": "n2", "url": "https://n2.test"}).wantError(http.StatusConflict, "node_exists", "")

	got := n1.do("DELETE", "/api/cluster/nodes/n2", nil).want(http.StatusOK).object()
	wantJSON(t, got, `{"rotation":{"epoch":2,"pending":["n3"],"failed":[]}}`)
	status := n1.status()
	wantJSON(t, status["rotation"], `{"epoch":2,"pending":["n3"],"failed":[]}`)
	if ids := pluck(t, status["nodes"], "id"); !slices.Equal(ids, []string{"n1", "n3"}) || status["epoch"] != float64(2) {
		t.Errorf("nodos %v en la época %v", ids, status["epoch"])
	}
	n1.addSecrets(base64.StdEncoding.EncodeToString(n1.currentKey()))
	n1.do("DELETE", "/api/cluster/nodes/n2", nil).wantError(http.StatusNotFound, "not_found", "")

	// N15: el nodo retirado conserva su panel para poder volver, pero no toca los nodos.
	eventually(t, "n2 se entera de su retiro", func() bool { return n2.status()["state"] == "removed" })
	if codes := pluck(t, n2.status()["warnings"], "code"); !slices.Contains(codes, "removed") {
		t.Errorf("avisos %v", codes)
	}
	n2.do("POST", "/api/cluster/nodes", object{"id": "n4", "url": "https://n4.test"}).wantError(http.StatusConflict, "read_only", "")
	n2.do("DELETE", "/api/cluster/nodes/n1", nil).wantError(http.StatusConflict, "read_only", "")
	n2.do("PATCH", "/api/cluster/nodes/n2", object{"enabled": true}).wantError(http.StatusNotFound, "not_found", "")

	rejoin := func(code string) reply { return n2.do("POST", "/api/cluster/rejoin", object{"invite": code}) }
	for _, bad := range []any{nil, "", "hm1_x", n1.invite("n5")} {
		n2.do("POST", "/api/cluster/rejoin", object{"invite": bad}).wantError(http.StatusUnprocessableEntity, "invalid_invite", "invite")
	}
	// Un código bien copiado, pero de otro nodo: decir que se copió mal no ayudaría.
	if res := rejoin(n1.invite("n5")); !strings.Contains(string(res.body), "n5") || strings.Contains(string(res.body), "Cópialo entero") {
		t.Errorf("el error no explica que el código es de otro nodo: %s", res.body)
	}
	stale := n1.invite("n2")
	code := n1.invite("n2")
	n2.addSecrets(stale, code)
	rejoin(stale).wantError(http.StatusUnprocessableEntity, "join_failed", "")
	wantJSON(t, rejoin(" "+code+" ").want(http.StatusOK).object(), `{"node_id":"n2","nodes":["n1","n2","n3"]}`)
	n2.addSecrets(base64.StdEncoding.EncodeToString(n2.currentKey()))
	if got := n2.status(); got["state"] != "ok" || got["epoch"] != float64(2) {
		t.Errorf("tras volver: %v en la época %v", got["state"], got["epoch"])
	}
	rejoin(code).wantError(http.StatusUnprocessableEntity, "join_failed", "")

	// Y vuelven a compartir configuración.
	n2.newClient("Desde n2")
	eventually(t, "el cliente llega a n1", func() bool {
		return slices.Contains(pluck(t, n1.do("GET", "/api/clients", nil).want(http.StatusOK).object()["clients"], "name"), "Desde n2")
	})
	if n1.node("n2")["enabled"] != true {
		t.Error("n2 no quedó activo")
	}
}

// La invitación vale una sola vez y la clave nueva se entrega una sola vez:
// cerrar el navegador a mitad no puede dejar el trabajo a medias.
func TestClosedBrowserDoesNotInterrupt(t *testing.T) {
	t.Parallel()
	n1 := startNode(t, "n1")
	n2 := startUnconfigured(t, "n2", onNetwork(n1.net))
	n2.do("POST", "/api/setup", object{"code": n2.setup.CurrentCode(), "mode": "join", "invite": n1.invite("n2")}, browserClosed).
		want(http.StatusOK)
	n2.login()
	n1.do("DELETE", "/api/cluster/nodes/n2", nil, browserClosed).want(http.StatusOK)
	eventually(t, "n2 se entera de su retiro", func() bool { return n2.status()["state"] == "removed" })
	n2.do("POST", "/api/cluster/rejoin", object{"invite": n1.invite("n2")}, browserClosed).want(http.StatusOK)
	if state := n2.status()["state"]; state != "ok" {
		t.Errorf("estado %v", state)
	}
}

func (n *testNode) currentKey() []byte {
	n.t.Helper()
	return must(keyring.LoadFile(n.dir + "/" + keyring.FileName)).CurrentKey()
}

// N14: si el retiro no se puede guardar, la clave y los nodos quedan como estaban.
func TestRemoveNodeWithoutDisk(t *testing.T) {
	t.Parallel()
	n1 := startNode(t, "n1")
	joinNode(t, n1, "n2")
	n1.failWrites("nodes")
	n1.do("DELETE", "/api/cluster/nodes/n2", nil).wantError(http.StatusInsufficientStorage, "storage_failed", "")
	status := n1.status()
	if ids := pluck(t, status["nodes"], "id"); !slices.Equal(ids, []string{"n1", "n2"}) || status["epoch"] != float64(1) || status["rotation"] != nil {
		t.Errorf("estado tras el fallo: nodos %v, época %v, rotación %v", ids, status["epoch"], status["rotation"])
	}
}

func TestConflicts_R8(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	id, other := n.newConflict("Servidores A"), n.newConflict("Servidores B")
	conflicts := objects(t, n.status()["conflicts"])
	i := slices.IndexFunc(conflicts, func(c object) bool { return c["id"] == id })
	if len(conflicts) != 2 || i < 0 {
		t.Fatalf("conflictos %v", conflicts)
	}
	recordID := conflicts[i]["record_id"].(string)
	wantJSON(t, conflicts[i], `{"id":"`+id+`","kind":"client","record_id":"`+recordID+`","name":"Servidores","winner_node":"n2",
		"winner_version":3,"loser_node":"n1","loser_version":3,"discarded":{"name":"Servidores A","enabled":true},
		"detected_at":"`+model.FormatTime(n.clock.Now())+`"}`)
	n.do("DELETE", "/api/cluster/conflicts/"+id, nil).want(http.StatusNoContent)
	n.do("DELETE", "/api/cluster/conflicts/"+id, nil).wantError(http.StatusNotFound, "not_found", "")
	if got := pluck(t, n.status()["conflicts"], "id"); !slices.Equal(got, []string{other}) {
		t.Errorf("conflictos %v", got)
	}
}

// Una edición perdida de un destino se muestra en conflictos sin sus secretos.
func TestConflictHidesSecrets_R8(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	id := n.newTelegram("Guardia")
	st := n.rt().State
	base, _ := st.Snapshot().Record(model.KindDestination, id)
	n.do("PATCH", "/api/destinations/"+id, object{"name": "Aquí"}).want(http.StatusOK)

	remote := base.Clone()
	remote.Version, remote.NodeID = 9, "n2"
	remote.Data = []byte(`{"name":"Allí","type":"telegram","enabled":true,"config":{"chat_id":"1"},"secrets":{"bot_token":"987654321:otro-token-distinto-de-n2"}}`)
	n.addSecrets("987654321:otro-token-distinto-de-n2")
	if _, _, conflicts, err := st.ApplyRemote([]model.Record{remote}); err != nil || len(conflicts) != 1 {
		t.Fatalf("conflictos %v: %v", conflicts, err)
	}
	conflicts := objects(t, n.status()["conflicts"])
	if len(conflicts) != 1 || conflicts[0]["discarded"].(object)["name"] != "Aquí" {
		t.Fatalf("conflictos %v", conflicts)
	}
}

// S5: el historial es de cada nodo, entre 1 y 365 días.
func TestSettings_S5(t *testing.T) {
	t.Parallel()
	n1 := startNode(t, "n1")
	n2 := joinNode(t, n1, "n2")
	for _, days := range []int{1, 365, 7} {
		wantJSON(t, n1.do("PUT", "/api/cluster/settings", object{"history_days": days}).want(http.StatusOK).object(), jsonText(object{"history_days": days}))
	}
	wantJSON(t, n1.status()["settings"], `{"history_days":7}`)
	wantJSON(t, n2.status()["settings"], `{"history_days":30}`)
	if local, ok, err := n1.rt().Store.LoadLocal(); err != nil || !ok || local.HistoryDays != 7 {
		t.Errorf("ajuste guardado %+v: %v", local.HistoryDays, err)
	}
	for _, body := range []object{{}, {"history_days": nil}, {"history_days": 0}, {"history_days": -1}, {"history_days": 366}} {
		n1.do("PUT", "/api/cluster/settings", body).wantError(http.StatusUnprocessableEntity, "validation", "history_days")
	}
	wantJSON(t, n1.status()["settings"], `{"history_days":7}`)
}

// N14: con datos aún cifrados con la clave anterior, el fallo es de disco y no de la petición.
func TestWriteFailureMapping(t *testing.T) {
	t.Parallel()
	for err, want := range map[error]string{
		cluster.ErrReencryptPending:   "storage_failed",
		cluster.ErrNodeRemoved:        "read_only",
		cluster.ErrReadOnly:           "read_only",
		cluster.ErrPublicURLRequired:  "public_url_required",
		cluster.ErrNodeExists:         "node_exists",
		cluster.ErrCannotRemoveSelf:   "cannot_remove_self",
		cluster.ErrNodeNotFound:       "not_found",
		cluster.ErrInviteNotFound:     "not_found",
		http.ErrServerClosed:          "storage_failed",
		invalidField("name", "vacío"): "validation",
	} {
		if got := writeFailure(err).(*apiError); got.code != want {
			t.Errorf("%v: %s, se esperaba %s", err, got.code, want)
		}
	}
}
