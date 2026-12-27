package adminapi

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

const unknownID = "00000000000000000000000000000000"

func TestClients(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	wantJSON(t, n.do("GET", "/api/clients", nil).want(http.StatusOK).object(), `{"clients":[]}`)

	created := n.do("POST", "/api/clients", object{"name": "  Servidores  "}).want(http.StatusCreated).object()
	wantKeys(t, created, "id", "name", "enabled", "updated_at", "updated_by", "tokens")
	id := created["id"].(string)
	if model.ValidateID(model.KindClient, id) != nil {
		t.Errorf("R12: ID %q", id)
	}
	wantJSON(t, created, `{"id":"`+id+`","name":"Servidores","enabled":true,"updated_at":"`+model.FormatTime(n.clock.Now())+`","updated_by":"n1","tokens":[]}`)
	wantJSON(t, n.do("GET", "/api/clients/"+id, nil).want(http.StatusOK).object(), jsonText(created))

	// Por nombre, sin distinguir mayúsculas.
	n.newClient("impresora")
	n.newClient("Almacén")
	if got := pluck(t, n.do("GET", "/api/clients", nil).object()["clients"], "name"); !slices.Equal(got, []string{"Almacén", "impresora", "Servidores"}) {
		t.Errorf("orden %v", got)
	}

	for _, tc := range []struct {
		body   object
		status int
		code   string
	}{
		{object{}, 422, "validation"},
		{object{"name": nil}, 422, "validation"},
		{object{"name": "   "}, 422, "validation"},
		{object{"name": strings.Repeat("ñ", 81)}, 422, "validation"},
		{object{"name": "Servidores"}, 409, "duplicate"},
		{object{"name": " Servidores "}, 409, "duplicate"},
	} {
		n.do("POST", "/api/clients", tc.body).wantError(tc.status, tc.code, "name")
	}
	n.newClient(strings.Repeat("ñ", 80))
}

func TestPatchClient(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	id := n.newClient("Servidores")
	n.newClient("Impresora")
	path := "/api/clients/" + id
	version := func() int64 {
		cv, ok := n.rt().State.Snapshot().ClientByID(id)
		if !ok {
			t.Fatal("cliente perdido")
		}
		return cv.Record.Version
	}

	n.clock.Advance(time.Minute)
	got := n.do("PATCH", path, object{"name": " Equipos ", "enabled": false}).want(http.StatusOK).object()
	if got["name"] != "Equipos" || got["enabled"] != false || got["updated_at"] != model.FormatTime(n.clock.Now()) {
		t.Fatalf("cliente %v", got)
	}
	// Un campo ausente o null no cambia nada, y sin cambios no sube la versión.
	before := version()
	for _, body := range []object{{}, {"name": nil, "enabled": nil}, {"name": "Equipos"}, {"enabled": false}} {
		if got := n.do("PATCH", path, body).want(http.StatusOK).object(); got["name"] != "Equipos" || got["enabled"] != false {
			t.Fatalf("con %v: %v", body, got)
		}
	}
	if version() != before {
		t.Errorf("guardar lo mismo subió la versión de %d a %d", before, version())
	}
	if got := n.do("PATCH", path, object{"enabled": true}).want(http.StatusOK).object(); got["name"] != "Equipos" || got["enabled"] != true {
		t.Fatalf("cliente %v", got)
	}

	n.do("PATCH", path, object{"name": ""}).wantError(http.StatusUnprocessableEntity, "validation", "name")
	n.do("PATCH", path, object{"name": "Impresora"}).wantError(http.StatusConflict, "duplicate", "name")
	for _, missing := range []string{"cl_" + unknownID, "otra-cosa"} {
		n.do("GET", "/api/clients/"+missing, nil).wantError(http.StatusNotFound, "not_found", "")
		n.do("PATCH", "/api/clients/"+missing, object{"name": "X"}).wantError(http.StatusNotFound, "not_found", "")
		n.do("DELETE", "/api/clients/"+missing, nil).wantError(http.StatusNotFound, "not_found", "")
	}
}

// R7: borrar un cliente borra sus tokens y las rutas de estos.
func TestDeleteClient_R7(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	f := n.fixture()
	other := n.newClient("Otro")
	keep := n.newToken(other)
	n.setRoutes(keep, "", f.destination)

	n.do("DELETE", "/api/clients/"+f.client, nil).want(http.StatusNoContent)
	n.do("GET", "/api/clients/"+f.client, nil).wantError(http.StatusNotFound, "not_found", "")
	n.do("GET", "/api/clients/"+f.client+"/tokens", nil).wantError(http.StatusNotFound, "not_found", "")
	n.do("DELETE", "/api/clients/"+f.client, nil).wantError(http.StatusNotFound, "not_found", "")
	if got := pluck(t, n.do("GET", "/api/routes", nil).object()["routes"], "token_id"); !slices.Equal(got, []string{keep}) {
		t.Errorf("rutas de %v", got)
	}
	if got := pluck(t, n.do("GET", "/api/clients", nil).object()["clients"], "id"); !slices.Equal(got, []string{other}) {
		t.Errorf("clientes %v", got)
	}
	if _, ok := n.rt().State.Snapshot().TokenByID(f.token); ok {
		t.Error("el token del cliente borrado sigue vivo")
	}
	// El nombre queda libre.
	n.newClient("Servidores")
}

func TestTokens(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	client := n.newClient("Servidores")
	path := "/api/clients/" + client + "/tokens"
	wantJSON(t, n.do("GET", path, nil).want(http.StatusOK).object(), `{"tokens":[]}`)

	created := n.do("POST", path, object{"rate_limit": 120}, deliversSecret).want(http.StatusCreated).object()
	wantKeys(t, created, "token", "secret")
	secret := created["secret"].(string)
	// Desde aquí, ninguna otra respuesta puede contenerlo: lo comprueba do.
	n.addSecrets(secret)
	if !regexp.MustCompile(`^nt_[A-Za-z0-9_-]{43}$`).MatchString(secret) {
		t.Errorf("token %q", secret)
	}
	token := created["token"].(object)
	id := token["id"].(string)
	wantJSON(t, token, `{"id":"`+id+`","client_id":"`+client+`","prefix":"`+secret[:7]+`","rate_limit":120,"enabled":true,
		"updated_at":"`+model.FormatTime(n.clock.Now())+`","updated_by":"n1"}`)

	sum := sha256.Sum256([]byte(secret))
	tv, ok := n.rt().State.Snapshot().TokenByID(id)
	if !ok || tv.Data.Hash != hex.EncodeToString(sum[:]) {
		t.Errorf("token guardado %+v", tv.Data)
	}
	n.addSecrets(tv.Data.Hash)

	for _, view := range []any{
		n.do("GET", path, nil).want(http.StatusOK).object()["tokens"],
		n.do("GET", "/api/clients/"+client, nil).want(http.StatusOK).object()["tokens"],
		objects(t, n.do("GET", "/api/clients", nil).want(http.StatusOK).object()["clients"])[0]["tokens"],
	} {
		wantJSON(t, view, "["+jsonText(token)+"]")
	}

	byDefault := n.do("POST", path, object{}, deliversSecret).want(http.StatusCreated).object()["token"].(object)
	if byDefault["rate_limit"] != float64(model.DefaultRateLimit) {
		t.Errorf("límite por defecto %v", byDefault["rate_limit"])
	}
	for _, limit := range []int{0, -1, model.MaxRateLimit + 1} {
		n.do("POST", path, object{"rate_limit": limit}).wantError(http.StatusUnprocessableEntity, "validation", "rate_limit")
		n.do("PATCH", path+"/"+id, object{"rate_limit": limit}).wantError(http.StatusUnprocessableEntity, "validation", "rate_limit")
	}
	n.do("GET", "/api/clients/cl_"+unknownID+"/tokens", nil).wantError(http.StatusNotFound, "not_found", "")
	n.do("POST", "/api/clients/cl_"+unknownID+"/tokens", object{}).wantError(http.StatusNotFound, "not_found", "")
}

// R13: pausar se deshace; revocar es borrar, y se lleva sus rutas.
func TestPauseAndRevokeToken_R13(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	f := n.fixture()
	path := "/api/clients/" + f.client + "/tokens/" + f.token

	paused := n.do("PATCH", path, object{"enabled": false, "rate_limit": 5}).want(http.StatusOK).object()
	wantKeys(t, paused, "id", "client_id", "prefix", "rate_limit", "enabled", "updated_at", "updated_by")
	if paused["enabled"] != false || paused["rate_limit"] != float64(5) {
		t.Fatalf("token %v", paused)
	}
	if got := n.do("PATCH", path, object{"enabled": true}).want(http.StatusOK).object(); got["enabled"] != true || got["rate_limit"] != float64(5) {
		t.Fatalf("token %v", got)
	}

	// Un token solo existe bajo su cliente.
	other := n.newClient("Otro")
	for _, wrong := range []string{
		"/api/clients/" + other + "/tokens/" + f.token,
		"/api/clients/" + f.client + "/tokens/tk_" + unknownID,
		"/api/clients/cl_" + unknownID + "/tokens/" + f.token,
	} {
		n.do("PATCH", wrong, object{"enabled": false}).wantError(http.StatusNotFound, "not_found", "")
		n.do("DELETE", wrong, nil).wantError(http.StatusNotFound, "not_found", "")
	}

	n.do("DELETE", path, nil).want(http.StatusNoContent)
	n.do("DELETE", path, nil).wantError(http.StatusNotFound, "not_found", "")
	n.do("PATCH", path, object{"enabled": true}).wantError(http.StatusNotFound, "not_found", "")
	wantJSON(t, n.do("GET", "/api/routes", nil).object(), `{"routes":[]}`)
}

// Dos pestañas que guardan a la vez no crean dos clientes con el mismo nombre.
func TestConcurrentCreateClient(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	codes := make(chan int, 16)
	var wg sync.WaitGroup
	for range cap(codes) {
		wg.Go(func() { codes <- n.do("POST", "/api/clients", object{"name": "Servidores"}).status })
	}
	wg.Wait()
	close(codes)
	total := map[int]int{}
	for code := range codes {
		total[code]++
	}
	if total[http.StatusCreated] != 1 || total[http.StatusConflict] != cap(codes)-1 {
		t.Fatalf("respuestas %v", total)
	}
}
