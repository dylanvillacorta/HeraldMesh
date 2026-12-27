package adminapi

import (
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func emailBody(name string, config, secrets object) object {
	cfg := object{
		"host": "smtp.ejemplo.com", "port": 587, "security": "starttls", "username": "avisos@ejemplo.com",
		"from": "avisos@ejemplo.com", "from_name": "Avisos", "to": []string{"ana@ejemplo.com", "luis@ejemplo.com"},
	}
	maps.Copy(cfg, config)
	return object{"name": name, "type": "email", "config": cfg, "secrets": secrets}
}

func TestTelegramDestination_P7(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	wantJSON(t, n.do("GET", "/api/destinations", nil).want(http.StatusOK).object(), `{"destinations":[]}`)

	created := n.do("POST", "/api/destinations", object{
		"name": " Guardia ", "type": "telegram",
		"config": object{"chat_id": " -1001234 "}, "secrets": object{"bot_token": " " + testBotToken + " "},
	}).want(http.StatusCreated).object()
	id := created["id"].(string)
	wantJSON(t, created, `{"id":"`+id+`","name":"Guardia","type":"telegram","enabled":true,
		"updated_at":"`+model.FormatTime(n.clock.Now())+`","updated_by":"n1","config":{"chat_id":"-1001234"},
		"secrets":{"bot_token":{"set":true,"hint":"x9Zk"}}}`)
	same := jsonText(created)
	wantJSON(t, n.do("GET", "/api/destinations/"+id, nil).want(http.StatusOK).object(), same)
	wantJSON(t, n.do("GET", "/api/destinations", nil).want(http.StatusOK).object(), `{"destinations":[`+same+`]}`)
	if got := n.botToken(id); got != testBotToken {
		t.Errorf("token guardado %q", got)
	}

	// Al editar, un secreto ausente o vacío conserva el anterior.
	path := "/api/destinations/" + id
	for _, secrets := range []any{nil, object{}, object{"bot_token": nil}, object{"bot_token": ""}, object{"bot_token": "  "}, object{"password": "de otro tipo"}} {
		got := n.do("PATCH", path, object{"secrets": secrets}).want(http.StatusOK).object()
		wantJSON(t, got["secrets"], `{"bot_token":{"set":true,"hint":"x9Zk"}}`)
	}
	if got := n.botToken(id); got != testBotToken {
		t.Errorf("token tras editar %q", got)
	}
	// Una pista de cuatro caracteres no puede ser el token entero.
	got := n.do("PATCH", path, object{"secrets": object{"bot_token": "abcd"}}).want(http.StatusOK).object()
	wantJSON(t, got["secrets"], `{"bot_token":{"set":true,"hint":null}}`)

	got = n.do("PATCH", path, object{"name": "Noche", "enabled": false, "type": "telegram", "config": object{"chat_id": "@canal"}}).want(http.StatusOK).object()
	if got["name"] != "Noche" || got["enabled"] != false || got["config"].(object)["chat_id"] != "@canal" {
		t.Errorf("destino %v", got)
	}
	if got := n.do("PATCH", path, object{"enabled": true}).want(http.StatusOK).object(); got["name"] != "Noche" || got["config"].(object)["chat_id"] != "@canal" {
		t.Errorf("destino %v", got)
	}
}

func (n *testNode) botToken(id string) string {
	n.t.Helper()
	dv, ok := n.rt().State.Snapshot().DestinationByID(id)
	if !ok {
		n.t.Fatal("destino perdido")
	}
	return dv.Data.Secrets.BotToken
}

func TestEmailDestination_P7(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	created := n.do("POST", "/api/destinations", emailBody("Correo", object{"host": " smtp.ejemplo.com "}, object{"password": testSMTPPass})).
		want(http.StatusCreated).object()
	path := "/api/destinations/" + created["id"].(string)
	wantJSON(t, created["config"], `{"host":"smtp.ejemplo.com","port":587,"security":"starttls","username":"avisos@ejemplo.com",
		"from":"avisos@ejemplo.com","from_name":"Avisos","to":["ana@ejemplo.com","luis@ejemplo.com"]}`)
	// La contraseña nunca lleva pista.
	wantJSON(t, created["secrets"], `{"password":{"set":true,"hint":null}}`)

	// config va completo: lo que falta queda vacío, no con el valor anterior.
	got := n.do("PATCH", path, object{"config": object{
		"host": "localhost", "port": 25, "security": "none", "from": "avisos@ejemplo.com", "to": []string{" ana@ejemplo.com "},
	}}).want(http.StatusOK).object()
	wantJSON(t, got["config"], `{"host":"localhost","port":25,"security":"none","username":"","from":"avisos@ejemplo.com","from_name":"","to":["ana@ejemplo.com"]}`)
	wantJSON(t, got["secrets"], `{"password":{"set":true,"hint":null}}`)
	if got["name"] != "Correo" {
		t.Errorf("destino %v", got)
	}

	without := n.do("POST", "/api/destinations", emailBody("Sin clave", object{"username": "", "from_name": nil}, nil)).want(http.StatusCreated).object()
	wantJSON(t, without["secrets"], `{"password":{"set":false,"hint":null}}`)
	if without["config"].(object)["from_name"] != "" {
		t.Errorf("config %v", without["config"])
	}
}

func TestInvalidDestinations(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	id := n.newTelegram("Guardia")
	n.newTelegram("Noche")
	telegram := func(changes object) object {
		body := telegramBody("Nuevo")
		maps.Copy(body, changes)
		return body
	}
	many := slices.Repeat([]string{"ana@ejemplo.com"}, 21)
	for _, tc := range []struct {
		body   object
		status int
		code   string
		field  string
	}{
		{object{}, 422, "validation", "type"},
		{telegram(object{"type": "sms"}), 422, "validation", "type"},
		{telegram(object{"name": " "}), 422, "validation", "name"},
		{telegram(object{"name": strings.Repeat("a", 81)}), 422, "validation", "name"},
		{telegram(object{"name": "Guardia"}), 409, "duplicate", "name"},
		{telegram(object{"config": nil}), 422, "validation", "config.chat_id"},
		{telegram(object{"config": object{"chat_id": "canal"}}), 422, "validation", "config.chat_id"},
		{telegram(object{"secrets": nil}), 422, "validation", "secrets.bot_token"},
		{telegram(object{"secrets": object{"bot_token": ""}}), 422, "validation", "secrets.bot_token"},
		{emailBody("Correo", object{"host": ""}, nil), 422, "validation", "config.host"},
		{emailBody("Correo", object{"port": 0}, nil), 422, "validation", "config.port"},
		{emailBody("Correo", object{"port": 65536}, nil), 422, "validation", "config.port"},
		{emailBody("Correo", object{"security": "ssl"}, nil), 422, "validation", "config.security"},
		{emailBody("Correo", object{"security": "none"}, object{"password": testSMTPPass}), 422, "validation", "config.security"},
		{emailBody("Correo", object{"from": "sin arroba"}, nil), 422, "validation", "config.from"},
		{emailBody("Correo", object{"to": []string{}}, nil), 422, "validation", "config.to"},
		{emailBody("Correo", object{"to": nil}, nil), 422, "validation", "config.to"},
		{emailBody("Correo", object{"to": many}, nil), 422, "validation", "config.to"},
		{emailBody("Correo", object{"to": []string{"sin arroba"}}, nil), 422, "validation", "config.to"},
	} {
		n.do("POST", "/api/destinations", tc.body).wantError(tc.status, tc.code, tc.field)
	}

	path := "/api/destinations/" + id
	n.do("PATCH", path, object{"name": ""}).wantError(http.StatusUnprocessableEntity, "validation", "name")
	n.do("PATCH", path, object{"name": "Noche"}).wantError(http.StatusConflict, "duplicate", "name")
	n.do("PATCH", path, object{"type": "email"}).wantError(http.StatusUnprocessableEntity, "validation", "type")
	n.do("PATCH", path, object{"config": object{}}).wantError(http.StatusUnprocessableEntity, "validation", "config.chat_id")
	missing := "/api/destinations/ds_" + unknownID
	n.do("GET", missing, nil).wantError(http.StatusNotFound, "not_found", "")
	n.do("PATCH", missing, object{}).wantError(http.StatusNotFound, "not_found", "")
	n.do("DELETE", missing, nil).wantError(http.StatusNotFound, "not_found", "")
	n.do("POST", missing+"/test", nil).wantError(http.StatusNotFound, "not_found", "")
	if got := pluck(t, n.do("GET", "/api/destinations", nil).object()["destinations"], "name"); !slices.Equal(got, []string{"Guardia", "Noche"}) {
		t.Errorf("destinos %v", got)
	}
}

func TestDeleteDestination_R7(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	f := n.fixture()
	keep := n.newTelegram("Noche")
	n.setRoutes(f.token, "", f.destination, keep)
	n.do("DELETE", "/api/destinations/"+f.destination, nil).want(http.StatusNoContent)
	n.do("DELETE", "/api/destinations/"+f.destination, nil).wantError(http.StatusNotFound, "not_found", "")
	if got := pluck(t, n.do("GET", "/api/routes", nil).object()["routes"], "destination_id"); !slices.Equal(got, []string{keep}) {
		t.Errorf("rutas hacia %v", got)
	}
}

// P8: un mensaje fijo, en el momento, sin cola ni historial.
func TestTestDestination_P8(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	id := n.newTelegram("Guardia")
	path := "/api/destinations/" + id + "/test"
	n.sender.respond(func(channel.Request) error {
		n.clock.Advance(212 * time.Millisecond)
		return nil
	})
	wantJSON(t, n.do("POST", path, nil).want(http.StatusOK).object(), `{"ok":true,"duration_ms":212,"error":null,"kind":null}`)
	sent := n.sender.seen()
	if len(sent) != 1 || sent[0].Message == "" || sent[0].Destination.Secrets.BotToken != testBotToken {
		t.Fatalf("envíos %+v", sent)
	}

	for _, tc := range []struct {
		err  error
		want string
	}{
		{&channel.SendError{Kind: channel.ErrorTemporary, Message: "sin conexión"}, `{"ok":false,"duration_ms":0,"error":"sin conexión","kind":"temporary"}`},
		{&channel.SendError{Kind: channel.ErrorPermanent, Message: "chat not found"}, `{"ok":false,"duration_ms":0,"error":"chat not found","kind":"permanent"}`},
		// E9: un canal que repite el token en su error no lo lleva al navegador.
		{errors.New("GET https://api.telegram.org/bot" + testBotToken + "/sendMessage"), `{"ok":false,"duration_ms":0,"error":"GET https://api.telegram.org/bot[omitido]/sendMessage","kind":"temporary"}`},
	} {
		n.sender.respond(func(channel.Request) error { return tc.err })
		wantJSON(t, n.do("POST", path, object{}).want(http.StatusOK).object(), tc.want)
	}
	wantJSON(t, n.do("GET", "/api/messages", nil).want(http.StatusOK).object(), `{"messages":[],"next":null}`)

	// Un destino deshabilitado no envía nada.
	n.do("PATCH", "/api/destinations/"+id, object{"enabled": false}).want(http.StatusOK)
	before := len(n.sender.seen())
	got := n.do("POST", path, nil).want(http.StatusOK).object()
	wantKeys(t, got, "ok", "duration_ms", "error", "kind")
	if got["ok"] != false || got["kind"] != "permanent" || got["error"] == nil || len(n.sender.seen()) != before {
		t.Errorf("destino deshabilitado: %v", got)
	}
}
