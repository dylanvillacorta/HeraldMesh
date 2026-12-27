package adminapi

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// accept entrega un mensaje al motor como haría /notify y devuelve su ID.
func (n *testNode) accept(tokenID, category, title string) string {
	n.t.Helper()
	n.clock.Advance(time.Second)
	in := delivery.AcceptInput{
		TokenID: tokenID, IdempotencyKey: "clave-" + title, Title: title, Message: "Texto de " + title, Category: category,
	}
	// G2: el contenido de un mensaje no se registra.
	n.addLogSecrets(in.IdempotencyKey, in.Title, in.Message)
	res := n.rt().Engine.AcceptAndWait(context.Background(), in)
	if res.ID == "" {
		n.t.Fatalf("mensaje rechazado: %+v", res)
	}
	return res.ID
}

// failing responde según el nombre del destino: «falla» es definitivo y «espera», temporal.
func failing(req channel.Request) error {
	switch req.Destination.Name {
	case "falla":
		return &channel.SendError{Kind: channel.ErrorPermanent, Message: "chat not found"}
	case "espera":
		return &channel.SendError{Kind: channel.ErrorTemporary, Message: "sin conexión"}
	}
	return nil
}

func TestMessageDetail(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	n.sender.respond(failing)
	client := n.newClient("Servidores")
	token := n.newToken(client)
	good, bad, slow := n.newTelegram("Guardia"), n.newTelegram("falla"), n.newTelegram("espera")
	n.setRoutes(token, "alertas", good, bad, slow)
	id := n.accept(token, "alertas", "Copia")
	eventually(t, "un intento por destino", func() bool { return len(n.sender.seen()) == 3 })

	var got object
	byDestination := map[string]object{}
	eventually(t, "tres resultados", func() bool {
		got = n.do("GET", "/api/messages/"+id, nil).want(http.StatusOK).object()
		done := 0
		for _, d := range objects(t, got["deliveries"]) {
			byDestination[d["destination_id"].(string)] = d
			if d["attempts"] == float64(1) {
				done++
			}
		}
		return done == 3
	})
	wantKeys(t, got, "id", "created_at", "expires_at", "token_id", "token_prefix", "client_id", "client_name", "category",
		"title", "status", "owner", "turn", "deliveries", "message")
	tv, _ := n.rt().State.Snapshot().TokenByID(token)
	now := n.clock.Now()
	expected := object{
		"id": id, "created_at": model.FormatTime(now), "expires_at": model.FormatTime(now.Add(24 * time.Hour)),
		"token_id": token, "token_prefix": tv.Data.Prefix, "client_id": client, "client_name": "Servidores",
		"category": "alertas", "title": "Copia", "message": "Texto de Copia", "status": "pending", "owner": "n1", "turn": float64(0),
	}
	for key, want := range expected {
		if got[key] != want {
			t.Errorf("%s = %v, se esperaba %v", key, got[key], want)
		}
	}
	at := model.FormatTime(now)
	wantJSON(t, byDestination[good], `{"destination_id":"`+good+`","destination_name":"Guardia","type":"telegram","status":"sent",
		"attempts":1,"next_at":null,"last_error":null,"updated_at":"`+at+`"}`)
	wantJSON(t, byDestination[bad], `{"destination_id":"`+bad+`","destination_name":"falla","type":"telegram","status":"failed",
		"attempts":1,"next_at":null,"last_error":"chat not found","updated_at":"`+at+`"}`)
	wantJSON(t, byDestination[slow], `{"destination_id":"`+slow+`","destination_name":"espera","type":"telegram","status":"pending",
		"attempts":1,"next_at":"`+model.FormatTime(now.Add(5*time.Second))+`","last_error":"sin conexión","updated_at":"`+at+`"}`)

	// En la lista va lo mismo, sin el texto.
	list := n.do("GET", "/api/messages", nil).want(http.StatusOK).object()
	wantKeys(t, list, "messages", "next")
	delete(got, "message")
	wantJSON(t, list["messages"], "["+jsonText(got)+"]")

	// Los contadores de la cola son los del motor.
	wantJSON(t, n.do("GET", "/api/cluster", nil).want(http.StatusOK).object()["queue"], `{"owned":1,"copies":0,"capacity":10000}`)

	n.do("GET", "/api/messages/"+strings.Repeat("0", 64), nil).wantError(http.StatusNotFound, "not_found", "")
	n.do("GET", "/api/messages/otra-cosa", nil).wantError(http.StatusNotFound, "not_found", "")
}

// R6: el historial sigue mostrando el nombre de lo que ya se borró.
func TestMessageOfDeletedRecords_R6(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	f := n.fixture()
	id := n.accept(f.token, "alertas", "Copia")
	n.do("DELETE", "/api/clients/"+f.client, nil).want(http.StatusNoContent)
	n.do("DELETE", "/api/destinations/"+f.destination, nil).want(http.StatusNoContent)
	got := n.do("GET", "/api/messages/"+id, nil).want(http.StatusOK).object()
	d := objects(t, got["deliveries"])[0]
	if got["client_name"] != "Servidores" || got["client_id"] != f.client || got["token_prefix"] == nil ||
		d["destination_name"] != "Guardia" || d["type"] != "telegram" {
		t.Errorf("mensaje %v", got)
	}
}

// Un mensaje de un token que este nodo aún no conoce: los nombres son null.
func TestMessageOfUnknownToken(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	now := model.FormatTime(n.clock.Now())
	id := strings.Repeat("a", 64)
	n.rt().Store.EnqueueMessage(model.Message{
		ID: id, TokenID: "tk_" + unknownID, IdempotencyKey: "k", BodyHash: "h", Title: "", Message: "x",
		CreatedAt: now, ExpiresAt: now, Owner: "n2",
		Deliveries: []model.Delivery{{DestinationID: "ds_" + unknownID, Status: model.DeliverySent, Attempts: 1, UpdatedAt: now}},
	})
	if err := n.rt().Store.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := objects(t, n.do("GET", "/api/messages", nil).want(http.StatusOK).object()["messages"])[0]
	wantJSON(t, got, `{"id":"`+id+`","created_at":"`+now+`","expires_at":"`+now+`","token_id":"tk_`+unknownID+`","token_prefix":null,
		"client_id":null,"client_name":null,"category":"","title":"","status":"sent","owner":"n2","turn":0,
		"deliveries":[{"destination_id":"ds_`+unknownID+`","destination_name":null,"type":null,"status":"sent","attempts":1,
		"next_at":null,"last_error":null,"updated_at":"`+now+`"}]}`)
}

func TestListMessages(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	n.sender.respond(failing)
	one, two := n.newClient("Uno"), n.newClient("Dos")
	tokenOne, tokenTwo := n.newToken(one), n.newToken(two)
	good, bad, slow := n.newTelegram("Guardia"), n.newTelegram("falla"), n.newTelegram("espera")
	n.setRoutes(tokenOne, "", good)
	n.setRoutes(tokenOne, "mal", bad)
	n.setRoutes(tokenOne, "ñandú & co", good, bad)
	n.setRoutes(tokenTwo, "", good)
	n.setRoutes(tokenTwo, "lento", slow)

	m1 := n.accept(tokenOne, "", "m1")
	m2 := n.accept(tokenOne, "mal", "m2")
	m3 := n.accept(tokenOne, "ñandú & co", "m3")
	m4 := n.accept(tokenTwo, "", "m4")
	m5 := n.accept(tokenTwo, "lento", "m5")
	eventually(t, "mensajes con su primer intento completado", func() bool {
		get := func(id string) object {
			return n.do("GET", "/api/messages/"+id, nil).want(http.StatusOK).object()
		}
		m5Deliveries := objects(t, get(m5)["deliveries"])
		return get(m1)["status"] == "sent" &&
			get(m2)["status"] == "failed" &&
			get(m3)["status"] == "partial" &&
			get(m4)["status"] == "sent" &&
			len(m5Deliveries) == 1 && m5Deliveries[0]["attempts"] == float64(1)
	})

	list := func(query url.Values) ([]string, any) {
		t.Helper()
		body := n.do("GET", "/api/messages?"+query.Encode(), nil).want(http.StatusOK).object()
		return pluck(t, body["messages"], "title"), body["next"]
	}
	for _, tc := range []struct {
		query url.Values
		want  []string
	}{
		{url.Values{}, []string{"m5", "m4", "m3", "m2", "m1"}},
		// El panel envía vacíos los filtros sin elegir.
		{url.Values{"status": {""}, "client_id": {""}, "destination_id": {""}, "category": {""}, "before": {""}, "limit": {""}}, []string{"m5", "m4", "m3", "m2", "m1"}},
		{url.Values{"status": {"sent"}}, []string{"m4", "m1"}},
		{url.Values{"status": {"failed"}}, []string{"m2"}},
		{url.Values{"status": {"partial"}}, []string{"m3"}},
		{url.Values{"status": {"pending"}}, []string{"m5"}},
		{url.Values{"client_id": {one}}, []string{"m3", "m2", "m1"}},
		{url.Values{"destination_id": {bad}}, []string{"m3", "m2"}},
		{url.Values{"category": {"ñandú & co"}}, []string{"m3"}},
		{url.Values{"client_id": {one}, "destination_id": {good}, "status": {"sent"}}, []string{"m1"}},
		{url.Values{"client_id": {"cl_" + unknownID}}, []string{}},
		{url.Values{"limit": {"200"}}, []string{"m5", "m4", "m3", "m2", "m1"}},
	} {
		if got, next := list(tc.query); !slices.Equal(got, tc.want) || next != nil {
			t.Errorf("%v: %v y next %v, se esperaba %v", tc.query, got, next, tc.want)
		}
	}

	// next se pasa en before hasta que es null.
	var pages []string
	query := url.Values{"limit": {"2"}}
	for {
		got, next := list(query)
		pages = append(pages, fmt.Sprint(got))
		if next == nil {
			break
		}
		query.Set("before", next.(string))
	}
	if fmt.Sprint(pages) != "[[m5 m4] [m3 m2] [m1]]" {
		t.Errorf("páginas %v", pages)
	}

	for field, values := range map[string][]string{
		"status": {"otro", "SENT"},
		"limit":  {"0", "201", "-1", "diez", "1.5"},
		"before": {"ayer", "2026-03-01T12:00:00Z", "|" + unknownID, "2026-03-01T12:00:00Z|"},
	} {
		for _, value := range values {
			n.do("GET", "/api/messages?"+url.Values{field: {value}}.Encode(), nil).
				wantError(http.StatusUnprocessableEntity, "validation", field)
		}
	}
}

// Sin limit, una página son 50.
func TestListMessagesDefaultLimit(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	f := n.fixture()
	for i := range defaultMessagesLimit + 1 {
		n.accept(f.token, "alertas", fmt.Sprintf("m%02d.", i))
	}
	body := n.do("GET", "/api/messages", nil).want(http.StatusOK).object()
	if got := pluck(t, body["messages"], "title"); len(got) != defaultMessagesLimit || got[0] != "m50." || body["next"] == nil {
		t.Fatalf("%d mensajes desde %v y next %v", len(got), got[0], body["next"])
	}
	rest := n.do("GET", "/api/messages?before="+url.QueryEscape(body["next"].(string)), nil).want(http.StatusOK).object()
	if got := pluck(t, rest["messages"], "title"); !slices.Equal(got, []string{"m00."}) || rest["next"] != nil {
		t.Errorf("resto %v", rest)
	}
}

// L13: reintentar deja los fallidos en pendiente, con intentos en 0 y turno + 1.
func TestRetryMessage_L13(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	n.sender.respond(failing)
	client := n.newClient("Servidores")
	token := n.newToken(client)
	good, bad := n.newTelegram("Guardia"), n.newTelegram("falla")
	n.setRoutes(token, "", good, bad)
	id := n.accept(token, "", "Copia")
	path := "/api/messages/" + id
	eventually(t, "el mensaje termina antes de cambiar el emisor", func() bool {
		return n.do("GET", path, nil).want(http.StatusOK).object()["status"] == "partial"
	})
	n.clock.Advance(time.Hour)
	n.sender.respond(nil)

	got := n.do("POST", path+"/retry", nil).want(http.StatusAccepted).object()
	wantKeys(t, got, "id", "created_at", "expires_at", "token_id", "token_prefix", "client_id", "client_name", "category",
		"title", "status", "owner", "turn", "deliveries")
	if got["status"] != "pending" || got["turn"] != float64(1) || got["expires_at"] != model.FormatTime(n.clock.Now().Add(24*time.Hour)) {
		t.Errorf("mensaje %v", got)
	}
	for _, d := range objects(t, got["deliveries"]) {
		switch d["destination_id"] {
		case good:
			if d["status"] != "sent" || d["attempts"] != float64(1) || d["next_at"] != nil {
				t.Errorf("el destino ya enviado cambió: %v", d)
			}
		case bad:
			if d["status"] != "pending" || d["attempts"] != float64(0) || d["last_error"] != nil || d["next_at"] != model.FormatTime(n.clock.Now()) {
				t.Errorf("destino reintentado %v", d)
			}
		}
	}
	eventually(t, "el reintento se envía", func() bool {
		return n.do("GET", path, nil).want(http.StatusOK).object()["status"] == "sent"
	})
	if got := len(n.sender.seen()); got != 3 {
		t.Errorf("%d envíos, se esperaban 3: al destino ya enviado no se repite", got)
	}
	n.do("POST", path+"/retry", object{}).wantError(http.StatusConflict, "nothing_to_retry", "")
	n.do("POST", "/api/messages/"+strings.Repeat("0", 64)+"/retry", nil).wantError(http.StatusNotFound, "not_found", "")
}
