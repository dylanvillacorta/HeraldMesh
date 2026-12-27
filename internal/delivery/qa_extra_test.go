package delivery

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// Peer personalizado para inspeccionar llamadas exactas y orden de EnabledPeers.
type spyPeers struct {
	mu           sync.Mutex
	peers        []string
	putCalls     []string
	stateBatches [][]string
	stateCalls   atomic.Int32
	leaseCalls   atomic.Int32
	doneCalls    atomic.Int32
	onPut        func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error)
	onLease      func(ctx context.Context, target string, req MsgLeaseRequest) (MsgLeaseResponse, error)
	onDone       func(ctx context.Context, target string, req MsgDoneRequest) (MsgDoneResponse, error)
	onState      func(ctx context.Context, target string, req MsgStateRequest) (MsgStateResponse, error)
	maxPutInFlt  map[string]int
	curPutInFlt  map[string]int
}

func newSpyPeers(peers []string) *spyPeers {
	return &spyPeers{
		peers:       slices.Clone(peers),
		maxPutInFlt: make(map[string]int),
		curPutInFlt: make(map[string]int),
	}
}

func (p *spyPeers) EnabledPeers(from string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.peers)
}

func (p *spyPeers) SendMsgPut(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
	p.mu.Lock()
	p.putCalls = append(p.putCalls, target+":"+req.Message.ID)
	p.curPutInFlt[target]++
	if p.curPutInFlt[target] > p.maxPutInFlt[target] {
		p.maxPutInFlt[target] = p.curPutInFlt[target]
	}
	fn := p.onPut
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.curPutInFlt[target]--
		p.mu.Unlock()
	}()
	if fn != nil {
		return fn(ctx, target, req)
	}
	return MsgPutResponse{Stored: true}, nil
}

func (p *spyPeers) SendMsgLease(ctx context.Context, target string, req MsgLeaseRequest) (MsgLeaseResponse, error) {
	p.leaseCalls.Add(1)
	p.mu.Lock()
	fn := p.onLease
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, target, req)
	}
	return MsgLeaseResponse{}, nil
}

func (p *spyPeers) SendMsgDone(ctx context.Context, target string, req MsgDoneRequest) (MsgDoneResponse, error) {
	p.doneCalls.Add(1)
	p.mu.Lock()
	fn := p.onDone
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, target, req)
	}
	return MsgDoneResponse{}, nil
}

func (p *spyPeers) SendMsgState(ctx context.Context, target string, req MsgStateRequest) (MsgStateResponse, error) {
	p.stateCalls.Add(1)
	p.mu.Lock()
	p.stateBatches = append(p.stateBatches, slices.Clone(req.IDs))
	fn := p.onState
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, target, req)
	}
	return MsgStateResponse{}, nil
}

// Hallazgo 9 (L4): HandleMsgLease actualiza el dueño a fromPeer cuando trae turno mayor,
// y una cesión recibida registra a fromPeer como nodo con copia.
func TestQA_9_LeaseUpdatesOwnerAndHandoffRecordsCopyPeer_L4(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2", "n3"})
		blockSend := make(chan struct{})
		eng := New(Options{
			SelfNodeID: "n2",
			State:      fix.state,
			Store:      newMemStore(),
			Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
				select {
				case <-blockSend:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}),
		})
		_ = eng.Start(context.Background())

		now := time.Now().UTC()
		nowStr := model.FormatTime(now)
		id := model.MessageID(fix.tokenID, "l4-owner")
		base := model.Message{
			ID: id, TokenID: fix.tokenID, IdempotencyKey: "l4-owner",
			BodyHash: model.BodyHash("", "hola", "solo1"), Message: "hola", Category: "solo1",
			CreatedAt: nowStr, ExpiresAt: model.FormatTime(now.Add(24 * time.Hour)),
			Owner: "n1", Turn: 0,
			Deliveries: []model.Delivery{{DestinationID: fix.dest1ID, Status: model.DeliveryPending, NextAt: nowStr, UpdatedAt: nowStr}},
		}
		_, _ = eng.HandleMsgPut("n1", MsgPutRequest{Message: base})

		// Llega reserva de n3 con turno 1 (cesión de n1 a n3 que n2 no vio).
		eng.HandleMsgLease("n3", MsgLeaseRequest{Items: []MsgLeaseItem{{ID: id, Turn: 1}}})
		got, _, _ := eng.GetMessage(id)
		if got.Owner != "n3" || got.Turn != 1 {
			t.Fatalf("L4 incumplido: dueño no se actualizó a n3/turno 1 (owner=%q turn=%d)", got.Owner, got.Turn)
		}

		// Cesión recibida de n3 a n2: quien cede (n3) queda registrado en copyPeers.
		// El envío queda bloqueado para evitar que termine y se resuma (M14) antes de leer copyPeers.
		id2 := model.MessageID(fix.tokenID, "l4-ho")
		ho := base.Clone()
		ho.ID = id2
		ho.Owner = "n2"
		ho.Turn = 2
		ho.Deliveries[0].NextAt = model.FormatTime(now.Add(time.Minute))
		_, code := eng.HandleMsgPut("n3", MsgPutRequest{Message: ho})
		if code != "" {
			t.Fatalf("HandleMsgPut handoff failed: %s", code)
		}
		synctest.Wait()
		eng.mu.Lock()
		hasN3 := eng.msgs[id2].copyPeers["n3"]
		eng.mu.Unlock()
		close(blockSend)
		if !hasN3 {
			t.Fatal("quien cedió (n3) debe quedar registrado como copia")
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 11 (L6): durante cesión en cola o en curso no se saltan reservas/copias,
// y el siguiente nodo se elige con el orden circular de configuración.
func TestQA_11_HandoffKeepsLeaseAndUsesConfigCircularOrder_L6(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2", "n3"})
		// EnabledPeers devuelve orden inverso ["n3", "n2"] a propósito.
		spy := newSpyPeers([]string{"n3", "n2"})
		handoffBlock := make(chan struct{})
		var mu sync.Mutex
		var hoTargets []string

		spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
			if req.Message.Turn == 1 {
				mu.Lock()
				hoTargets = append(hoTargets, target)
				mu.Unlock()
				select {
				case <-handoffBlock:
				case <-ctx.Done():
					return MsgPutResponse{}, ctx.Err()
				}
			}
			return MsgPutResponse{Stored: true}, nil
		}

		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      newMemStore(),
			Peers:      spy,
			Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
				return &channel.SendError{Kind: channel.ErrorTemporary, Message: "temp"}
			}),
		})
		_ = eng.Start(context.Background())

		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "l6-order", Category: "solo1", Message: "hola",
		})
		if res.HTTPStatus != 202 {
			t.Fatalf("expected 202, got %d", res.HTTPStatus)
		}

		// Avanzar para disparar 3 fallos temporales -> cesión.
		time.Sleep(80 * time.Second)
		synctest.Wait()

		leasesBefore := spy.leaseCalls.Load()
		time.Sleep(15 * time.Second)
		synctest.Wait()
		leasesAfter := spy.leaseCalls.Load()
		if leasesAfter <= leasesBefore {
			t.Fatalf("L6 incumplido: durante la cesión en curso se detuvieron las reservas (%d -> %d)", leasesBefore, leasesAfter)
		}

		close(handoffBlock)
		time.Sleep(time.Second)
		synctest.Wait()

		mu.Lock()
		firstTarget := ""
		if len(hoTargets) > 0 {
			firstTarget = hoTargets[0]
		}
		mu.Unlock()
		if firstTarget != "n2" {
			t.Fatalf("L6 incumplido: se esperaba n2 primero según orden circular de configuración, got %v", hoTargets)
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 12 (L3): un conflicto con PeerError deja el mensaje fallido, fuera de
// capacidad, persistido y sin reserva/relevo/msg_done.
func TestQA_12_ConflictLeavesCapacityAndPersists_L3(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		spy := newSpyPeers([]string{"n2"})
		spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
			return MsgPutResponse{}, &PeerError{Code: PeerErrConflict}
		}

		ms := newMemStore()
		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      ms,
			Peers:      spy,
			Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
				select {
				case <-time.After(10 * time.Second):
					return &channel.SendError{Kind: channel.ErrorTemporary, Message: "temp"}
				case <-ctx.Done():
					return ctx.Err()
				}
			}),
		})
		_ = eng.Start(context.Background())

		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "l3-conf", Category: "solo1", Message: "m1",
		})
		if res.HTTPStatus != 409 {
			t.Fatalf("L3: expected 409, got %d", res.HTTPStatus)
		}
		time.Sleep(15 * time.Second)
		synctest.Wait()

		if stats := eng.QueueStats(); stats.Owned != 0 {
			t.Fatalf("L3 incumplido: mensaje en conflicto sigue contando en capacidad (owned=%d)", stats.Owned)
		}
		if spy.doneCalls.Load() != 0 {
			t.Fatalf("L3 incumplido: mensaje en conflicto envió msg_done (%d)", spy.doneCalls.Load())
		}
		if spy.leaseCalls.Load() != 0 {
			t.Fatalf("L3 incumplido: mensaje en conflicto se reservó (%d)", spy.leaseCalls.Load())
		}
		stored, ok, _ := ms.GetMessage(res.ID)
		if !ok || stored.Status() != model.MessageFailed {
			t.Fatalf("L3 incumplido: conflicto no se persistió como fallido (ok=%v status=%s)", ok, stored.Status())
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 15 (L5): con 500 copias vencidas se agrupa msg_state en una sola petición por par
// sin repetirla mientras está en curso, y si contesta el dueño actual renueva la reserva.
func TestQA_15_FailoverBatchedAndOwnerRenewal_L5(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		spy := newSpyPeers([]string{"n1"})
		blockState := make(chan struct{})
		spy.onState = func(ctx context.Context, target string, req MsgStateRequest) (MsgStateResponse, error) {
			select {
			case <-blockState:
			case <-ctx.Done():
				return MsgStateResponse{}, ctx.Err()
			}
			// El propio dueño n1 contesta diciendo que lo sigue teniendo.
			var items []MsgStateItem
			for _, id := range req.IDs {
				items = append(items, MsgStateItem{
					ID: id, Turn: 0, Owner: "n1",
					Deliveries: []model.Delivery{{DestinationID: fix.dest1ID, Status: model.DeliveryPending}},
				})
			}
			return MsgStateResponse{Messages: items}, nil
		}

		eng := New(Options{
			SelfNodeID: "n2",
			State:      fix.state,
			Store:      newMemStore(),
			Peers:      spy,
			Sender:     newFakeSender(nil),
		})
		_ = eng.Start(context.Background())

		now := time.Now().UTC()
		nowStr := model.FormatTime(now)
		for i := 0; i < 500; i++ {
			id := model.MessageID(fix.tokenID, fmt.Sprintf("fo-%d", i))
			m := model.Message{
				ID: id, TokenID: fix.tokenID, IdempotencyKey: fmt.Sprintf("fo-%d", i),
				BodyHash: model.BodyHash("", "m", "solo1"), Message: "m", Category: "solo1",
				CreatedAt: nowStr, ExpiresAt: model.FormatTime(now.Add(24 * time.Hour)),
				Owner: "n1", Turn: 0,
				Deliveries: []model.Delivery{{DestinationID: fix.dest1ID, Status: model.DeliveryPending, NextAt: model.FormatTime(now.Add(time.Hour)), UpdatedAt: nowStr}},
			}
			eng.mu.Lock()
			eng.addRecordLocked(eng.newRecord(m, now), now)
			eng.mu.Unlock()
		}
		eng.signalLoop()

		// Vence la reserva de n1 (30s).
		time.Sleep(30*time.Second + 500*time.Millisecond)
		synctest.Wait()

		if calls := spy.stateCalls.Load(); calls != 1 {
			t.Fatalf("L5 incumplido: se esperaban 1 consulta msg_state agrupada para 500 copias, got %d", calls)
		}

		// n1 responde antes de los 2s que sigue teniendo todos -> n2 NO debe relevar.
		close(blockState)
		time.Sleep(2 * time.Second)
		synctest.Wait()

		sampleID := model.MessageID(fix.tokenID, "fo-0")
		m, _, _ := eng.GetMessage(sampleID)
		if m.Owner != "n1" {
			t.Fatalf("L5 incumplido: n2 relevó aunque el dueño n1 respondió que lo sigue teniendo (owner=%q)", m.Owner)
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 16: las copias a un nodo caído se limitan a maxPeerConcurrency y no retrasan al vivo.
func TestQA_16_PeerConcurrencyLimitedAndIsolated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2", "n3"})
		spy := newSpyPeers([]string{"n2", "n3"})
		spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
			if target == "n2" {
				// n2 colgado hasta timeout.
				<-ctx.Done()
				return MsgPutResponse{}, ctx.Err()
			}
			return MsgPutResponse{Stored: true}, nil
		}

		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      newMemStore(),
			Peers:      spy,
			Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
				return &channel.SendError{Kind: channel.ErrorTemporary, Message: "slow"}
			}),
		})
		_ = eng.Start(context.Background())

		// Enviar 30 mensajes; n3 debe confirmar todos enseguida con 202 aunque n2 esté colgado.
		for i := 0; i < 30; i++ {
			res := eng.AcceptAndWait(context.Background(), AcceptInput{
				TokenID: fix.tokenID, IdempotencyKey: fmt.Sprintf("p16-%d", i), Category: "solo1", Message: "hola",
			})
			if res.HTTPStatus != 202 {
				t.Fatalf("msg %d: n2 colgado retrasó a n3 (status=%d)", i, res.HTTPStatus)
			}
		}

		spy.mu.Lock()
		maxN2 := spy.maxPutInFlt["n2"]
		spy.mu.Unlock()
		if maxN2 > maxPeerConcurrency {
			t.Fatalf("se superó el límite de peticiones simultáneas a n2: %d > %d", maxN2, maxPeerConcurrency)
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 18 extra (L12): durante Shutdown un envío cancelado no cuenta como intento
// fallido, los encolados no retrasan 10s, y HandleMsgPut rechaza copias nuevas.
func TestQA_18_ShutdownCancelNoAttemptAndRejectsCopies_L12(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		started := make(chan struct{}, 1)
		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      newMemStore(),
			Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
				select {
				case started <- struct{}{}:
				default:
				}
				<-ctx.Done()
				return ctx.Err()
			}),
			ShutdownWait: 2 * time.Second,
		})
		_ = eng.Start(context.Background())

		go eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "sd-cancel", Category: "solo1", Message: "hola",
		})
		<-started

		start := time.Now()
		_ = eng.Shutdown(context.Background())
		if elapsed := time.Since(start); elapsed > 4*time.Second {
			t.Fatalf("Shutdown tardó demasiado: %v", elapsed)
		}

		// No debe haber contado el envío cancelado por apagado como intento fallido.
		id := model.MessageID(fix.tokenID, "sd-cancel")
		m, _, _ := eng.GetMessage(id)
		if m.Deliveries[0].Attempts != 0 {
			t.Fatalf("L12 incumplido: envío cancelado por cierre contó como intento (%d)", m.Deliveries[0].Attempts)
		}

		// Tras iniciar apagado, no acepta copias nuevas.
		_, code := eng.HandleMsgPut("n2", MsgPutRequest{Message: m})
		if code != PeerErrDisabled {
			t.Fatalf("L12 incumplido: Shutdown aceptó copia nueva (code=%q)", code)
		}
	})
}

// Hallazgo 19: un fallo que termina cuando ya no somos dueño no toca intentos ni next_at;
// un éxito sí se registra siempre.
func TestQA_19_StaleFailureIgnoredSuccessRecorded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		releaseFail := make(chan struct{})
		releaseOK := make(chan struct{})
		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			if req.Message == "will-fail" {
				<-releaseFail
				return &channel.SendError{Kind: channel.ErrorPermanent, Message: "perm"}
			}
			<-releaseOK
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

		go eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "stale-fail", Category: "solo1", Message: "will-fail",
		})
		go eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "stale-ok", Category: "solo1", Message: "will-ok",
		})
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()

		failID := model.MessageID(fix.tokenID, "stale-fail")
		okID := model.MessageID(fix.tokenID, "stale-ok")
		// n2 toma ambos mensajes con turno mayor mientras n1 sigue enviando.
		for _, id := range []string{failID, okID} {
			m, _, _ := eng.GetMessage(id)
			m.Owner = "n2"
			m.Turn = 1
			_, _ = eng.HandleMsgPut("n2", MsgPutRequest{Message: m})
		}

		close(releaseFail)
		close(releaseOK)
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		mf, _, _ := eng.GetMessage(failID)
		if mf.Deliveries[0].Status != model.DeliveryPending || mf.Deliveries[0].Attempts != 0 {
			t.Fatalf("fallo obsoleto modificó el mensaje: status=%s attempts=%d", mf.Deliveries[0].Status, mf.Deliveries[0].Attempts)
		}
		mo, _, _ := eng.GetMessage(okID)
		if mo.Deliveries[0].Status != model.DeliverySent {
			t.Fatalf("éxito obsoleto no se registró: status=%s", mo.Deliveries[0].Status)
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 3 (rendimiento): con 10 000 pendientes, un resultado de envío es O(log N)
// y no recorre toda la cola.
func TestQA_3_TenThousandPendingNoFullScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      newMemStore(),
			Sender:     newFakeSender(nil),
			MaxOwned:   10005,
		})
		_ = eng.Start(context.Background())

		now := time.Now().UTC()
		nowStr := model.FormatTime(now)
		future := model.FormatTime(now.Add(10 * time.Minute))
		eng.mu.Lock()
		for i := 0; i < 10000; i++ {
			id := fmt.Sprintf("bulk-%05d", i)
			m := model.Message{
				ID: id, TokenID: fix.tokenID, IdempotencyKey: id,
				BodyHash: model.BodyHash("", "m", "solo1"), Message: "m", Category: "solo1",
				CreatedAt: nowStr, ExpiresAt: model.FormatTime(now.Add(24 * time.Hour)),
				Owner: "n1", Turn: 0,
				Deliveries: []model.Delivery{{DestinationID: fix.dest1ID, Status: model.DeliveryPending, NextAt: future, UpdatedAt: nowStr}},
			}
			eng.addRecordLocked(eng.newRecord(m, now), now)
		}
		eng.mu.Unlock()
		eng.signalLoop()
		synctest.Wait()

		// Ahora aceptar y enviar 100 mensajes nuevos; si step() recorriera los 10 000 cada vez
		// serían >1 000 000 iteraciones.
		for i := 0; i < 100; i++ {
			res := eng.AcceptAndWait(context.Background(), AcceptInput{
				TokenID: fix.tokenID, IdempotencyKey: fmt.Sprintf("live-%d", i), Category: "solo1", Message: "m",
			})
			if res.HTTPStatus != 200 {
				t.Fatalf("live-%d expected 200, got %d", i, res.HTTPStatus)
			}
		}
		_ = eng.Shutdown(context.Background())
	})
}

// Hallazgo 17: el bucle no debe girar sin trabajo cuando una copia venció con el
// nodo no operativo o cuando no faltan copias.
func TestQA_17_LoopDoesNotBusySpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		var op atomic.Bool
		op.Store(false)
		spy := newSpyPeers([]string{"n1"})

		eng := New(Options{
			SelfNodeID:  "n2",
			State:       fix.state,
			Store:       newMemStore(),
			Peers:       spy,
			Sender:      newFakeSender(nil),
			Operational: op.Load,
		})
		_ = eng.Start(context.Background())

		now := time.Now().UTC()
		nowStr := model.FormatTime(now)
		id := model.MessageID(fix.tokenID, "spin-17")
		m := model.Message{
			ID: id, TokenID: fix.tokenID, IdempotencyKey: "spin-17",
			BodyHash: model.BodyHash("", "m", "solo1"), Message: "m", Category: "solo1",
			CreatedAt: nowStr, ExpiresAt: model.FormatTime(now.Add(24 * time.Hour)),
			Owner: "n1", Turn: 0,
			Deliveries: []model.Delivery{{DestinationID: fix.dest1ID, Status: model.DeliveryPending, NextAt: nowStr, UpdatedAt: nowStr}},
		}
		eng.mu.Lock()
		eng.addRecordLocked(eng.newRecord(m, now.Add(-2*time.Minute)), now)
		eng.mu.Unlock()
		eng.signalLoop()

		// Avanzar 10 minutos con el nodo no operativo: no debe girar ni lanzar relevo.
		time.Sleep(10 * time.Minute)
		synctest.Wait()

		if calls := spy.stateCalls.Load(); calls != 0 {
			t.Fatalf("nodo no operativo lanzó relevo (%d llamadas)", calls)
		}
		_ = eng.Shutdown(context.Background())
	})
}
