package app

import (
	"context"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// Dos nodos completos: crear, unir, configurar, notificar y relevar al que se cae (L5).
func TestTwoNodesFailover(t *testing.T) {
	t.Parallel()
	nodes := newCluster(t, 2)
	a, b := nodes[0], nodes[1]
	c := a.configure()
	b.waitConfig(c)

	// Un envío normal desde cada nodo llega una sola vez.
	for _, n := range nodes {
		msg := unique("normal")
		wantStatus(t, n.notify(c.secret, unique("k"), msg), 200, "sent")
		if got := a.sender.count(msg) + b.sender.count(msg); got != 1 {
			t.Fatalf("enviado %d veces", got)
		}
	}

	// alfa acepta el mensaje, no consigue enviarlo y se cae: beta lo releva.
	a.sender.setRespond(hang)
	key, msg := unique("k"), unique("relevo")
	r := a.notify(c.secret, key, msg)
	wantStatus(t, r, 202, "accepted")
	a.crash()
	eventually(t, "beta envía el mensaje de alfa", func() bool { return b.sender.count(msg) == 1 })
	eventually(t, "beta figura como dueño", func() bool {
		m, ok := b.message(r.ID)
		return ok && m.Owner == "beta" && m.Status() == model.MessageSent
	})

	// M7: repetir la petición en el nodo que queda devuelve el resultado, sin otro envío.
	wantStatus(t, b.notify(c.secret, key, msg), 200, "sent")
	if got := b.sender.count(msg); got != 1 {
		t.Errorf("enviado %d veces", got)
	}
}

// Tres nodos: solo uno releva al caído y todos acaban sabiendo que el mensaje se envió (L3, L5).
func TestThreeNodesFailover(t *testing.T) {
	t.Parallel()
	nodes := newCluster(t, 3)
	a, b, g := nodes[0], nodes[1], nodes[2]
	c := b.configure()
	a.waitConfig(c)
	g.waitConfig(c)

	a.sender.setRespond(hang)
	msg := unique("tres")
	r := a.notify(c.secret, unique("k"), msg)
	wantStatus(t, r, 202, "accepted")
	eventually(t, "copia en los otros dos", func() bool {
		_, inB := b.message(r.ID)
		_, inG := g.message(r.ID)
		return inB && inG
	})
	a.crash()
	for _, n := range []*testNode{b, g} {
		eventually(t, "enviado según "+n.id(), func() bool {
			m, ok := n.message(r.ID)
			return ok && m.Status() == model.MessageSent
		})
	}
	if got := b.sender.count(msg) + g.sender.count(msg); got != 1 {
		t.Errorf("enviado %d veces", got)
	}
	// La configuración sigue replicándose entre los que quedan.
	id := g.put(model.KindClient, "", model.ClientData{Name: "Nuevo", Enabled: true})
	eventually(t, "cliente nuevo en beta", func() bool {
		_, ok := b.app.Runtime().State.Snapshot().ClientByID(id)
		return ok
	})
}

// L12: el apagado ordenado cede los pendientes, no pierde nada y atiende /sync mientras tanto.
func TestOrderlyShutdownHandsOff(t *testing.T) {
	t.Parallel()
	nodes := newCluster(t, 2, func(o *Options) {
		o.Delivery.ShutdownWait = 700 * time.Millisecond
		o.Delivery.FailoverStep = time.Hour // solo la cesión puede mover el mensaje
	})
	a, b := nodes[0], nodes[1]
	c := a.configure()
	b.waitConfig(c)

	a.sender.setRespond(hang)
	msg := unique("cesion")
	r := a.notify(c.secret, unique("k"), msg)
	wantStatus(t, r, 202, "accepted")

	app := a.app
	done := make(chan struct{})
	go func() {
		defer close(done)
		app.Shutdown()
	}()
	eventually(t, "empieza el apagado", app.closing.Load)

	// Mientras espera al envío colgado: /notify ya no acepta, /health y /sync siguen atendiendo.
	wantStatus(t, a.notify(c.secret, unique("k"), "otro"), 503, "unavailable")
	states, err := b.app.Runtime().Cluster.SendMsgState(context.Background(), "alfa", []string{r.ID})
	if err != nil || len(states) != 1 {
		t.Errorf("/sync durante el apagado: %v, %v", states, err)
	}
	// Tampoco recibe copias.
	err = b.app.Runtime().Cluster.SendMsgPut(context.Background(), "alfa", sampleMessage("beta"))
	if err == nil {
		t.Error("alfa aceptó una copia mientras se apagaba")
	}
	select {
	case <-done:
		t.Error("el apagado no esperó al envío en curso")
	default:
	}
	<-done

	eventually(t, "beta envía lo cedido", func() bool { return b.sender.count(msg) == 1 })
	if m, _ := b.message(r.ID); m.Owner != "beta" {
		t.Errorf("dueño = %q", m.Owner)
	}
}

// L11: un nodo que vuelve carga sus claves antes de abrir el puerto: una repetición no se reenvía.
func TestRestartKeepsMessagesAndKeys(t *testing.T) {
	t.Parallel()
	n := newTestNode(t).start()
	n.create("alfa")
	c := n.configure()

	key, msg := unique("k"), unique("reinicio")
	first := n.notify(c.secret, key, msg)
	wantStatus(t, first, 200, "sent")
	n.sender.setRespond(failTemporary)
	pendingKey, pendingMsg := unique("k"), unique("pendiente")
	pending := n.notify(c.secret, pendingKey, pendingMsg)
	wantStatus(t, pending, 503, "pending")
	if got := pending.header.Get("Retry-After"); got != "5" {
		t.Errorf("Retry-After = %q", got)
	}
	n.stop()

	n.sender.setRespond(nil)
	n.start()
	again := n.notify(c.secret, key, msg)
	wantStatus(t, again, 200, "sent")
	if again.ID != first.ID || n.sender.count(msg) != 1 {
		t.Errorf("ID %q y %q, enviado %d veces", first.ID, again.ID, n.sender.count(msg))
	}
	wantStatus(t, n.notify(c.secret, key, "otro contenido"), 409, "idempotency_conflict")
	if _, ok := n.message(pending.ID); !ok {
		t.Error("el pendiente no se cargó al arrancar")
	}
}

// contratos.md 1: los resultados del motor real llegan con su código.
func TestNotifyOutcomes(t *testing.T) {
	t.Parallel()
	n := newTestNode(t).start()
	n.create("alfa")
	c := n.configure()

	key := unique("k")
	wantStatus(t, n.notify(c.secret, key, "uno"), 200, "sent")
	wantStatus(t, n.notify(c.secret, key, "dos"), 409, "idempotency_conflict")
	wantStatus(t, n.notify("nt_malo", unique("k"), "x"), 401, "unauthorized")

	n.sender.setRespond(func(context.Context, channel.Request) error {
		return &channel.SendError{Kind: channel.ErrorPermanent, Message: "chat inexistente"}
	})
	wantStatus(t, n.notify(c.secret, unique("k"), "rechazado"), 422, "failed")

	second := n.put(model.KindDestination, "", model.DestinationData{
		Name: "Segundo", Type: model.DestinationTelegram, Enabled: true,
		Config: []byte(`{"chat_id":"@canal_dos"}`), Secrets: model.DestinationSecrets{BotToken: testBotToken},
	})
	n.put(model.KindRoute, "", model.RouteData{TokenID: c.tokenID, DestinationID: second})
	n.sender.setRespond(func(_ context.Context, r channel.Request) error {
		if r.Destination.Name == "Segundo" {
			return &channel.SendError{Kind: channel.ErrorPermanent, Message: "rechazado"}
		}
		return nil
	})
	wantStatus(t, n.notify(c.secret, unique("k"), "a medias"), 422, "partial")

	secret, prefix, hash, err := model.GenerateTokenSecret()
	if err != nil {
		t.Fatal(err)
	}
	tok, _ := n.app.Runtime().State.Snapshot().TokenByHash(model.HashToken(c.secret))
	n.put(model.KindToken, "", model.TokenData{ClientID: tok.Data.ClientID, Hash: hash, Prefix: prefix, RateLimit: 60, Enabled: true})
	wantStatus(t, n.notify(secret, unique("k"), "sin ruta"), 422, "no_destinations")
}
