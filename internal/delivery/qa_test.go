package delivery

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

type failingRecentKeysStore struct {
	*memStore
	err error
}

func (s *failingRecentKeysStore) LoadRecentMessageKeys(since time.Time) ([]store.MessageKeySummary, error) {
	return nil, s.err
}

// Hallazgo 1: un destino colgado con >20 mensajes no debe bloquear el bucle de planificación.
func TestQA_1_HungDestDoesNotBlockLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		blockD1 := make(chan struct{})
		var d2Sent atomic.Int32

		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			if req.Destination.Name == "TG1" {
				select {
				case <-blockD1:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			d2Sent.Add(1)
			return nil
		})

		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      newMemStore(),
			Sender:     sender,
			NotifyWait: 50 * time.Millisecond,
		})
		_ = eng.Start(context.Background())

		// Encolar 30 mensajes hacia TG1 (bloqueado).
		for i := 0; i < 30; i++ {
			go eng.AcceptAndWait(context.Background(), AcceptInput{
				TokenID:        fix.tokenID,
				IdempotencyKey: fmt.Sprintf("slow-%d", i),
				Category:       "solo1",
				Message:        "hola",
			})
		}
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()

		// Ahora enviar un mensaje hacia TG2 (no bloqueado); debe salir de inmediato.
		r2ID, _ := model.GenerateID(model.KindRoute)
		_, _ = fix.state.PutLocal(model.KindRoute, r2ID, model.RouteData{
			TokenID: fix.tokenID, Category: "solo2", DestinationID: fix.dest2ID,
		}, false)

		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID:        fix.tokenID,
			IdempotencyKey: "fast-1",
			Category:       "solo2",
			Message:        "rapido",
		})
		if res.HTTPStatus != 200 || d2Sent.Load() != 1 {
			t.Fatalf("bucle bloqueado por TG1: TG2 status=%d d2Sent=%d", res.HTTPStatus, d2Sent.Load())
		}

		close(blockD1)
		time.Sleep(200 * time.Millisecond)
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 2: destWorker debe comprobar justo antes de empezar si el nodo sigue siendo dueño,
// el turno es el mismo, el destino sigue habilitado/credenciales actuales y no hay apagado.
func TestQA_2_QueuedJobRechecksOwnerTurnAndCreds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		block := make(chan struct{})
		var mu sync.Mutex
		var seen []string

		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			mu.Lock()
			seen = append(seen, req.Message+":"+req.Destination.Secrets.BotToken)
			mu.Unlock()
			if req.Message == "blocker" {
				select {
				case <-block:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		})

		eng := New(Options{
			SelfNodeID:           "n1",
			State:                fix.state,
			Store:                newMemStore(),
			Sender:               sender,
			MaxConcurrentPerDest: 1,
			NotifyWait:           50 * time.Millisecond,
		})
		_ = eng.Start(context.Background())

		// Ocupar el único worker de TG1.
		go eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "blk", Category: "solo1", Message: "blocker",
		})
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()

		// Encolar un segundo mensaje que quedará esperando en la cola de TG1.
		go eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "queued", Category: "solo1", Message: "queued",
		})
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()

		// Mientras está en cola, n2 toma la propiedad con turno mayor.
		qID := model.MessageID(fix.tokenID, "queued")
		m, ok, _ := eng.GetMessage(qID)
		if !ok {
			t.Fatal("queued message missing")
		}
		m.Owner = "n2"
		m.Turn = 1
		_, code := eng.HandleMsgPut("n2", MsgPutRequest{Message: m})
		if code != "" {
			t.Fatalf("HandleMsgPut failed: %s", code)
		}

		// Liberar al worker bloqueado: el mensaje en cola NO debe enviarse porque n1 ya no es dueño.
		close(block)
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()

		mu.Lock()
		got := slices.Clone(seen)
		mu.Unlock()
		for _, s := range got {
			if strings.HasPrefix(s, "queued:") {
				t.Fatalf("worker envió trabajo en cola aunque n1 ya no es dueño: %v", got)
			}
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 3 (M14): los mensajes terminados liberan su contenido y se purgan tras 24h.
func TestQA_3_FinishedMessagesBecomeSummaryAndPurge_M14(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		ms := newMemStore()
		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      ms,
			Sender:     newFakeSender(nil),
		})
		_ = eng.Start(context.Background())

		bigBody := strings.Repeat("X", 4096)
		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "m14-1", Category: "solo1", Title: "T", Message: bigBody,
		})
		if res.HTTPStatus != 200 {
			t.Fatalf("expected 200, got %d", res.HTTPStatus)
		}

		// Avanzar para dar tiempo a que se persista y resuma.
		time.Sleep(10 * time.Second)
		synctest.Wait()

		eng.mu.Lock()
		rec, exists := eng.msgs[res.ID]
		hasContent := exists && rec.msg.Message != ""
		eng.mu.Unlock()
		if hasContent {
			t.Fatal("M14 incumplido: el mensaje terminado conserva el cuerpo completo en memoria")
		}

		// GetMessage debe seguir devolviendo el contenido completo desde SQLite.
		full, ok, err := eng.GetMessage(res.ID)
		if err != nil || !ok || full.Message != bigBody {
			t.Fatalf("GetMessage no devolvió contenido desde almacén: ok=%v err=%v len=%d", ok, err, len(full.Message))
		}

		// Pasadas 24 horas, la entrada se purga del índice en memoria.
		time.Sleep(24*time.Hour + time.Minute)
		synctest.Wait()

		eng.mu.Lock()
		_, stillInMem := eng.msgs[res.ID]
		eng.mu.Unlock()
		if stillInMem {
			t.Fatal("M14 incumplido: el resumen no se purgó de memoria tras 24 horas")
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 4: tras reiniciar, las claves recientes cargadas sin título ni mensaje no deben
// mostrar contenido vacío en GetMessage/ListMessages ni sobrescribir SQLite.
func TestQA_4_RecentKeysDoNotEraseContentAfterRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		ms := newMemStore()
		now := time.Now().UTC()
		nowStr := model.FormatTime(now)
		id := model.MessageID(fix.tokenID, "rk-1")
		orig := model.Message{
			ID:             id,
			TokenID:        fix.tokenID,
			IdempotencyKey: "rk-1",
			BodyHash:       model.BodyHash("TituloReal", "CuerpoReal", "solo1"),
			Title:          "TituloReal",
			Message:        "CuerpoReal",
			Category:       "solo1",
			CreatedAt:      nowStr,
			ExpiresAt:      model.FormatTime(now.Add(24 * time.Hour)),
			Owner:          "n1",
			Turn:           0,
			Deliveries: []model.Delivery{{
				DestinationID: fix.dest1ID,
				Status:        model.DeliveryFailed,
				Attempts:      1,
				NextAt:        nowStr,
				UpdatedAt:     nowStr,
			}},
		}
		ms.EnqueueMessage(orig)

		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      ms,
			Sender:     newFakeSender(nil),
		})
		_ = eng.Start(context.Background())

		got, ok, err := eng.GetMessage(id)
		if err != nil || !ok {
			t.Fatalf("GetMessage failed: ok=%v err=%v", ok, err)
		}
		if got.Title != "TituloReal" || got.Message != "CuerpoReal" {
			t.Fatalf("GetMessage devolvió contenido vacío: title=%q message=%q", got.Title, got.Message)
		}

		list, _, err := eng.ListMessages(store.MessageFilter{Limit: 10})
		if err != nil || len(list) != 1 || list[0].Title != "TituloReal" {
			t.Fatalf("ListMessages perdió el título: %+v err=%v", list, err)
		}

		// Reintento manual no debe enviar un mensaje vacío ni borrar el contenido en SQLite.
		retried, err := eng.RetryMessage(id)
		if err != nil {
			t.Fatalf("RetryMessage failed: %v", err)
		}
		if retried.Message != "CuerpoReal" {
			t.Fatalf("RetryMessage borró el contenido: message=%q", retried.Message)
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 5: HandleMsgPut debe fusionar entregas con el turno ANTERIOR antes de actualizar rec.msg.Turn.
func TestQA_5_HandleMsgPutMergesWithPreviousTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		eng2 := New(Options{
			SelfNodeID: "n2",
			State:      fix.state,
			Store:      newMemStore(),
			Sender:     newFakeSender(nil),
		})
		_ = eng2.Start(context.Background())

		now := time.Now().UTC()
		nowStr := model.FormatTime(now)
		id := model.MessageID(fix.tokenID, "retry-turn")
		base := model.Message{
			ID:             id,
			TokenID:        fix.tokenID,
			IdempotencyKey: "retry-turn",
			BodyHash:       model.BodyHash("T", "M", "solo1"),
			Title:          "T",
			Message:        "M",
			Category:       "solo1",
			CreatedAt:      nowStr,
			ExpiresAt:      model.FormatTime(now.Add(24 * time.Hour)),
			Owner:          "n1",
			Turn:           0,
			Deliveries: []model.Delivery{{
				DestinationID: fix.dest1ID,
				Status:        model.DeliveryFailed,
				Attempts:      1,
				NextAt:        nowStr,
				UpdatedAt:     nowStr,
			}},
		}
		_, _ = eng2.HandleMsgPut("n1", MsgPutRequest{Message: base})

		// n1 realiza un reintento manual: turno 1, destino pending.
		retried := base.Clone()
		retried.Turn = 1
		retried.Deliveries[0].Status = model.DeliveryPending
		retried.Deliveries[0].Attempts = 0
		retried.Deliveries[0].UpdatedAt = model.FormatTime(now.Add(time.Second))
		_, _ = eng2.HandleMsgPut("n1", MsgPutRequest{Message: retried})

		got, _, _ := eng2.GetMessage(id)
		if got.Deliveries[0].Status != model.DeliveryPending {
			t.Fatalf("L10 incumplido: failed con turno 0 ganó a pending con turno 1 (status=%s)", got.Deliveries[0].Status)
		}
		_ = eng2.Shutdown(context.Background())
	})
}

// Hallazgo 6: HandleMsgPut debe responder stale también si ya terminó o si el dueño es un tercero con turno mayor.
func TestQA_6_HandleMsgPutRespondsStaleWhenFinishedOrHigherThirdOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2", "n3"})
		eng := New(Options{
			SelfNodeID: "n2",
			State:      fix.state,
			Store:      newMemStore(),
			Sender:     newFakeSender(nil),
		})
		_ = eng.Start(context.Background())

		now := time.Now().UTC()
		nowStr := model.FormatTime(now)
		id := model.MessageID(fix.tokenID, "stale-6")
		finished := model.Message{
			ID:             id,
			TokenID:        fix.tokenID,
			IdempotencyKey: "stale-6",
			BodyHash:       model.BodyHash("T", "M", "solo1"),
			Title:          "T",
			Message:        "M",
			Category:       "solo1",
			CreatedAt:      nowStr,
			ExpiresAt:      model.FormatTime(now.Add(24 * time.Hour)),
			Owner:          "n3",
			Turn:           2,
			Deliveries: []model.Delivery{{
				DestinationID: fix.dest1ID,
				Status:        model.DeliverySent,
				Attempts:      1,
				NextAt:        nowStr,
				UpdatedAt:     nowStr,
			}},
		}
		_, _ = eng.HandleMsgPut("n3", MsgPutRequest{Message: finished})

		old := finished.Clone()
		old.Owner = "n1"
		old.Turn = 0
		old.Deliveries[0].Status = model.DeliveryPending
		_, code := eng.HandleMsgPut("n1", MsgPutRequest{Message: old})
		if code != PeerErrStale {
			t.Fatalf("L2 incumplido: se esperaba stale, se obtuvo %q", code)
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 7: con n2 confirmado, n3 también debe recibir copia en los reintentos (L2).
func TestQA_7_CopyContinuesToMissingPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2", "n3"})
		net := newSimNet([]string{"n1", "n2", "n3"})
		net.cutLink("n1", "n3")

		engines := map[string]*Engine{}
		for _, id := range []string{"n1", "n2", "n3"} {
			e := New(Options{
				SelfNodeID: id,
				State:      fix.state,
				Store:      newMemStore(),
				Peers:      net.peersFor(id),
				Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
					return &channel.SendError{Kind: channel.ErrorTemporary, Message: "down"}
				}),
			})
			engines[id] = e
			net.register(id, e)
			_ = e.Start(context.Background())
		}

		res := engines["n1"].AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "copy-all", Category: "solo1", Message: "hola",
		})
		if res.HTTPStatus != 202 {
			t.Fatalf("expected 202 with n2 alive, got %d", res.HTTPStatus)
		}

		// Se recupera el enlace a n3; mientras el mensaje sigue pendiente, n3 debe recibir copia.
		net.healAll()
		time.Sleep(15 * time.Second)
		synctest.Wait()

		if _, ok, _ := engines["n3"].GetMessage(res.ID); !ok {
			t.Fatal("L2 incumplido: n3 nunca recibió copia porque n2 ya había confirmado")
		}
		for _, e := range engines {
			_ = e.Shutdown(context.Background())
		}
	})
}

// Hallazgo 8 (M8): al tomar un mensaje cuya reserva venció, NO debe devolver 202 instantáneo sin copia en otro nodo vivo.
func TestQA_8_ExpiredLeaseTakeoverWaitsForCopy_M8(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		net := newSimNet([]string{"n1", "n2"})
		net.setDown("n1", true) // Dueño original muerto.

		eng2 := New(Options{
			SelfNodeID: "n2",
			State:      fix.state,
			Store:      newMemStore(),
			Peers:      net.peersFor("n2"),
			Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
				return &channel.SendError{Kind: channel.ErrorTemporary, Message: "channel down"}
			}),
			NotifyWait: 500 * time.Millisecond,
		})
		net.register("n2", eng2)
		_ = eng2.Start(context.Background())

		now := time.Now().UTC()
		nowStr := model.FormatTime(now)
		id := model.MessageID(fix.tokenID, "m8-takeover")
		msg := model.Message{
			ID:             id,
			TokenID:        fix.tokenID,
			IdempotencyKey: "m8-takeover",
			BodyHash:       model.BodyHash("", "hola", "solo1"),
			Message:        "hola",
			Category:       "solo1",
			CreatedAt:      nowStr,
			ExpiresAt:      model.FormatTime(now.Add(24 * time.Hour)),
			Owner:          "n1",
			Turn:           0,
			Deliveries: []model.Delivery{{
				DestinationID: fix.dest1ID,
				Status:        model.DeliveryPending,
				Attempts:      0,
				NextAt:        nowStr,
				UpdatedAt:     nowStr,
			}},
		}
		_, _ = eng2.HandleMsgPut("n1", MsgPutRequest{Message: msg})

		// Vencer la reserva de n1 (30s).
		time.Sleep(31 * time.Second)
		synctest.Wait()

		// Ahora llega repetición a n2 con n1 muerto y canal caído: NO hay otro nodo vivo ni se envió -> debe ser 503.
		res := eng2.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "m8-takeover", Category: "solo1", Message: "hola",
		})
		if res.HTTPStatus != 503 {
			t.Fatalf("M8 incumplido: se respondió %d sin copia en otro nodo vivo y sin enviar", res.HTTPStatus)
		}
		_ = eng2.Shutdown(context.Background())
	})
}

// Hallazgo 10 (L7): relevo y cesión deben respetar Retry-After cuando next_at - updated_at > backoff(attempts).
func TestQA_10_FailoverRespectsRetryAfter_L7(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		net := newSimNet([]string{"n1", "n2"})
		net.setDown("n1", true)

		var sent atomic.Int32
		eng2 := New(Options{
			SelfNodeID: "n2",
			State:      fix.state,
			Store:      newMemStore(),
			Peers:      net.peersFor("n2"),
			Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
				sent.Add(1)
				return nil
			}),
		})
		net.register("n2", eng2)
		_ = eng2.Start(context.Background())

		now := time.Now().UTC()
		id := model.MessageID(fix.tokenID, "l7-ra")
		msg := model.Message{
			ID:             id,
			TokenID:        fix.tokenID,
			IdempotencyKey: "l7-ra",
			BodyHash:       model.BodyHash("", "hola", "solo1"),
			Message:        "hola",
			Category:       "solo1",
			CreatedAt:      model.FormatTime(now),
			ExpiresAt:      model.FormatTime(now.Add(24 * time.Hour)),
			Owner:          "n1",
			Turn:           0,
			Deliveries: []model.Delivery{{
				DestinationID: fix.dest1ID,
				Status:        model.DeliveryPending,
				Attempts:      1, // Backoff normal sería 5s; Retry-After pide 10m.
				UpdatedAt:     model.FormatTime(now),
				NextAt:        model.FormatTime(now.Add(10 * time.Minute)),
				TriedBy:       []string{"n1"},
			}},
		}
		_, _ = eng2.HandleMsgPut("n1", MsgPutRequest{Message: msg})

		// A los 35s n2 releva, pero no debe enviar todavía porque Retry-After es 10m.
		time.Sleep(35 * time.Second)
		synctest.Wait()
		if sent.Load() != 0 {
			t.Fatalf("L7 incumplido: se ignoró Retry-After tras el relevo (sent=%d)", sent.Load())
		}
		_ = eng2.Shutdown(context.Background())
	})
}

// Hallazgo 13 (M5): si pasaron 24h y llega msg_put con mismo ID y MISMO contenido, no debe fusionarse con el viejo.
func TestQA_13_MsgPutAfter24hSameBodyDoesNotMerge_M5(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		ms := newMemStore()
		eng := New(Options{
			SelfNodeID: "n2",
			State:      fix.state,
			Store:      ms,
			Sender:     newFakeSender(nil),
		})
		_ = eng.Start(context.Background())

		t0 := time.Now().UTC()
		id := model.MessageID(fix.tokenID, "m5-same")
		oldMsg := model.Message{
			ID:             id,
			TokenID:        fix.tokenID,
			IdempotencyKey: "m5-same",
			BodyHash:       model.BodyHash("T", "M", "solo1"),
			Title:          "T",
			Message:        "M",
			Category:       "solo1",
			CreatedAt:      model.FormatTime(t0),
			ExpiresAt:      model.FormatTime(t0.Add(24 * time.Hour)),
			Owner:          "n1",
			Turn:           0,
			Deliveries: []model.Delivery{{
				DestinationID: fix.dest1ID,
				Status:        model.DeliverySent,
				Attempts:      1,
				NextAt:        model.FormatTime(t0),
				UpdatedAt:     model.FormatTime(t0),
			}},
		}
		_, _ = eng.HandleMsgPut("n1", MsgPutRequest{Message: oldMsg})

		// 25 horas después llega el mismo ID con el mismo contenido, en estado pending.
		t1 := t0.Add(25 * time.Hour)
		time.Sleep(25 * time.Hour)
		newMsg := oldMsg.Clone()
		newMsg.CreatedAt = model.FormatTime(t1)
		newMsg.ExpiresAt = model.FormatTime(t1.Add(24 * time.Hour))
		newMsg.Deliveries[0].Status = model.DeliveryPending
		newMsg.Deliveries[0].Attempts = 0
		newMsg.Deliveries[0].UpdatedAt = model.FormatTime(t1)
		_, _ = eng.HandleMsgPut("n1", MsgPutRequest{Message: newMsg})

		got, ok, _ := eng.GetMessage(id)
		if !ok {
			t.Fatal("missing new message")
		}
		if got.Status() != model.MessagePending {
			t.Fatalf("M5 incumplido: msg_put tras 24h con mismo contenido se fusionó con el viejo (status=%s)", got.Status())
		}
		ms.mu.Lock()
		archivedCount := len(ms.archived)
		ms.mu.Unlock()
		if archivedCount != 1 {
			t.Fatalf("M5 incumplido: el mensaje viejo no se archivó (archived=%d)", archivedCount)
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 14 (L9): si n2 nunca tuvo la copia (red cortada), al terminar n1 debe enviarle msg_put con estado final.
func TestQA_14_DoneSentAsMsgPutToMissingPeer_L9(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		net := newSimNet([]string{"n1", "n2"})
		net.cutLink("n1", "n2")

		eng1 := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      newMemStore(),
			Peers:      net.peersFor("n1"),
			Sender:     newFakeSender(nil),
		})
		eng2 := New(Options{
			SelfNodeID: "n2",
			State:      fix.state,
			Store:      newMemStore(),
			Peers:      net.peersFor("n2"),
			Sender:     newFakeSender(nil),
		})
		net.register("n1", eng1)
		net.register("n2", eng2)
		_ = eng1.Start(context.Background())
		_ = eng2.Start(context.Background())

		// n1 envía y termina mientras n2 está cortado -> n2 nunca tuvo la copia.
		res := eng1.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "l9-put", Category: "solo1", Message: "hola",
		})
		if res.HTTPStatus != 200 {
			t.Fatalf("expected 200, got %d", res.HTTPStatus)
		}

		// Se recupera el enlace -> n2 debe recibir el estado final (msg_put).
		net.healAll()
		time.Sleep(15 * time.Second)
		synctest.Wait()

		got2, ok, _ := eng2.GetMessage(res.ID)
		if !ok || got2.Status() != model.MessageSent {
			t.Fatalf("L9 incumplido: n2 no conoció el mensaje terminado (ok=%v status=%s)", ok, got2.Status())
		}
		_ = eng1.Shutdown(context.Background())
		_ = eng2.Shutdown(context.Background())
	})
}

// Hallazgo 18 (L12): Shutdown con 2000 pendientes, un nodo caído y otro vivo cabe en 25s y guarda el nuevo dueño.
func TestQA_18_Shutdown2000PendingWithin25s_L12(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2", "n3"})
		net := newSimNet([]string{"n1", "n2", "n3"})
		net.setDown("n2", true) // Siguiente nodo caído.
		net.delay = 0

		ms1 := newMemStore()
		eng1 := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      ms1,
			Peers:      net.peersFor("n1"),
			Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
				select {
				case <-time.After(1 * time.Hour):
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}),
		})
		eng3 := New(Options{
			SelfNodeID: "n3",
			State:      fix.state,
			Store:      newMemStore(),
			Peers:      net.peersFor("n3"),
			Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
				return &channel.SendError{Kind: channel.ErrorTemporary, Message: "wait"}
			}),
		})
		net.register("n1", eng1)
		net.register("n3", eng3)
		_ = eng1.Start(context.Background())
		_ = eng3.Start(context.Background())

		now := time.Now().UTC()
		nowStr := model.FormatTime(now)
		for i := 0; i < 2000; i++ {
			id := model.MessageID(fix.tokenID, fmt.Sprintf("sd-%d", i))
			m := model.Message{
				ID:             id,
				TokenID:        fix.tokenID,
				IdempotencyKey: fmt.Sprintf("sd-%d", i),
				BodyHash:       model.BodyHash("", "m", "solo1"),
				Message:        "m",
				Category:       "solo1",
				CreatedAt:      nowStr,
				ExpiresAt:      model.FormatTime(now.Add(24 * time.Hour)),
				Owner:          "n1",
				Turn:           0,
				Deliveries: []model.Delivery{{
					DestinationID: fix.dest1ID,
					Status:        model.DeliveryPending,
					Attempts:      0,
					NextAt:        model.FormatTime(now.Add(10 * time.Minute)), // No en curso.
					UpdatedAt:     nowStr,
				}},
			}
			eng1.mu.Lock()
			eng1.addRecordLocked(eng1.newRecord(m, now), now)
			eng1.mu.Unlock()
		}

		start := time.Now()
		_ = eng1.Shutdown(context.Background())
		elapsed := time.Since(start)
		if elapsed > 25*time.Second {
			t.Fatalf("L12 incumplido: Shutdown tardó %v (> 25s)", elapsed)
		}

		// Verificar que el nuevo dueño quedó guardado en n1 (y en SQLite).
		sampleID := model.MessageID(fix.tokenID, "sd-0")
		m1, ok, _ := eng1.GetMessage(sampleID)
		if !ok || m1.Owner != "n3" {
			t.Fatalf("L12 incumplido: n1 no guardó el nuevo dueño n3 (ok=%v owner=%q)", ok, m1.Owner)
		}
		_ = eng3.Shutdown(context.Background())
	})
}

// Hallazgo 20: ListMessages debe recorrer 250 mensajes con y sin filtro de estado sin repetir ni saltar ninguno.
func TestQA_20_ListMessagesPagination250(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		ms := newMemStore()
		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      ms,
			Sender:     newFakeSender(nil),
		})
		_ = eng.Start(context.Background())

		base := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		wantAll := 250
		wantFailed := 0
		for i := 0; i < wantAll; i++ {
			id := fmt.Sprintf("msg-%04d", i)
			ts := base.Add(time.Duration(i) * time.Minute)
			status := model.DeliverySent
			if i%5 == 0 {
				status = model.DeliveryFailed
				wantFailed++
			}
			m := model.Message{
				ID:             id,
				TokenID:        fix.tokenID,
				IdempotencyKey: id,
				BodyHash:       model.BodyHash("T", "M", "solo1"),
				Title:          "T",
				Message:        "M",
				Category:       "solo1",
				CreatedAt:      model.FormatTime(ts),
				ExpiresAt:      model.FormatTime(ts.Add(24 * time.Hour)),
				Owner:          "n1",
				Turn:           0,
				Deliveries: []model.Delivery{{
					DestinationID: fix.dest1ID,
					Status:        status,
					Attempts:      1,
					NextAt:        model.FormatTime(ts),
					UpdatedAt:     model.FormatTime(ts),
				}},
			}
			ms.EnqueueMessage(m)
			// Últimos 20 también en memoria.
			if i >= 230 {
				eng.mu.Lock()
				eng.addRecordLocked(eng.newRecord(m, ts), ts)
				eng.mu.Unlock()
			}
		}

		collect := func(statusFilter string) []string {
			seen := map[string]bool{}
			var ordered []string
			before := ""
			for pages := 0; pages < 20; pages++ {
				items, next, err := eng.ListMessages(store.MessageFilter{
					Status: statusFilter,
					Before: before,
					Limit:  50,
				})
				if err != nil {
					t.Fatalf("ListMessages error: %v", err)
				}
				for _, it := range items {
					if seen[it.ID] {
						t.Fatalf("duplicado %s en paginación (status=%q)", it.ID, statusFilter)
					}
					seen[it.ID] = true
					ordered = append(ordered, it.ID)
				}
				if next == nil {
					break
				}
				before = *next
			}
			return ordered
		}

		all := collect("")
		if len(all) != wantAll {
			t.Fatalf("sin filtro: se esperaban %d mensajes, se obtuvieron %d", wantAll, len(all))
		}
		failed := collect("failed")
		if len(failed) != wantFailed {
			t.Fatalf("filtro failed: se esperaban %d mensajes, se obtuvieron %d", wantFailed, len(failed))
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 23: AcceptAndWait debe limpiar waiters tras vencer 5s o cancelar ctx.
func TestQA_23_WaitersCleanedUpOnTimeoutOrCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      newMemStore(),
			Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
				return &channel.SendError{Kind: channel.ErrorTemporary, Message: "down"}
			}),
			NotifyWait: 50 * time.Millisecond,
		})
		_ = eng.Start(context.Background())

		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "w-clean", Category: "solo1", Message: "hola",
		})
		if res.HTTPStatus != 503 {
			t.Fatalf("expected 503, got %d", res.HTTPStatus)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_ = eng.AcceptAndWait(ctx, AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "w-clean", Category: "solo1", Message: "hola",
		})

		eng.mu.Lock()
		nWaiters := len(eng.msgs[res.ID].waiters)
		eng.mu.Unlock()
		if nWaiters != 0 {
			t.Fatalf("waiters huérfanos tras timeout/cancel: %d", nWaiters)
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 24: el error de LoadRecentMessageKeys debe registrarse en el log.
func TestQA_24_LoadRecentMessageKeysErrorLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))
		fix := makeFixture([]string{"n1"})
		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      &failingRecentKeysStore{memStore: newMemStore(), err: errors.New("boom-keys")},
			Sender:     newFakeSender(nil),
			Logger:     logger,
		})
		_ = eng.Start(context.Background())
		_ = eng.Shutdown(context.Background())
		if !strings.Contains(buf.String(), "boom-keys") {
			t.Fatalf("error de LoadRecentMessageKeys no se registró en el log: %q", buf.String())
		}
	})
}
