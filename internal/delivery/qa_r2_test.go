package delivery

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// --- Ayudas de esta ronda ---

// applyNode aplica un registro de nodo como si llegara de otro nodo del clúster.
func applyNode(t *testing.T, st *state.State, nodeID string, deleted bool, change func(*model.NodeData)) {
	t.Helper()
	nv, ok := st.Snapshot().NodeByID(nodeID)
	if !ok {
		t.Fatalf("nodo %s no encontrado", nodeID)
	}
	nd := nv.Data
	change(&nd)
	data, err := model.MarshalData(nd)
	if err != nil {
		t.Fatalf("serializar nodo: %v", err)
	}
	rec := nv.Record.Clone()
	rec.Version++
	rec.UpdatedAt = model.FormatTime(time.Now().UTC())
	rec.Data = data
	rec.Deleted = deleted
	if _, _, _, err := st.ApplyRemote([]model.Record{rec}); err != nil {
		t.Fatalf("ApplyRemote: %v", err)
	}
}

func setNodeEnabled(t *testing.T, st *state.State, nodeID string, enabled bool) {
	t.Helper()
	applyNode(t, st, nodeID, false, func(d *model.NodeData) { d.Enabled = enabled })
}

func retireNode(t *testing.T, st *state.State, nodeID string) {
	t.Helper()
	applyNode(t, st, nodeID, true, func(*model.NodeData) {})
}

// pendingMsg construye un mensaje pendiente con contenido hacia los destinos dados.
func pendingMsg(fix testFixture, key, owner string, created time.Time, dests ...string) model.Message {
	at := model.FormatTime(created)
	m := model.Message{
		ID: model.MessageID(fix.tokenID, key), TokenID: fix.tokenID, IdempotencyKey: key,
		BodyHash: model.BodyHash("T", "M", "solo1"), Title: "T", Message: "M", Category: "solo1",
		CreatedAt: at, ExpiresAt: model.FormatTime(created.Add(24 * time.Hour)),
		Owner: owner,
	}
	for _, d := range dests {
		m.Deliveries = append(m.Deliveries, model.Delivery{
			DestinationID: d, Status: model.DeliveryPending, NextAt: at, TriedBy: []string{}, UpdatedAt: at,
		})
	}
	return m
}

// withStatus devuelve una copia con todas las entregas en ese estado y turno.
func withStatus(m model.Message, turn int, status model.DeliveryStatus, lastErr string) model.Message {
	m = m.Clone()
	m.Turn = turn
	for i := range m.Deliveries {
		d := &m.Deliveries[i]
		d.Status = status
		d.LastError = nil
		d.Attempts = 1
		if status == model.DeliveryFailed {
			d.LastError = &lastErr
		}
		if status == model.DeliveryPending {
			d.Attempts = 0
		}
	}
	return m
}

// plant mete un mensaje en memoria sin pasar por /notify ni por msg_put.
func plant(eng *Engine, m model.Message) *msgRecord {
	now := time.Now().UTC()
	eng.mu.Lock()
	rec := eng.newRecord(m, now)
	eng.addRecordLocked(rec, now)
	eng.mu.Unlock()
	eng.signalLoop()
	return rec
}

// plantSummary mete un mensaje terminado ya resumido (M14).
func plantSummary(eng *Engine, m model.Message) {
	now := time.Now().UTC()
	eng.mu.Lock()
	defer eng.mu.Unlock()
	rec := eng.newRecord(m, now)
	eng.addRecordLocked(rec, now)
	eng.summarizeAndDeactivateLocked(rec, now)
}

func mustGet(t *testing.T, eng *Engine, id string) model.Message {
	t.Helper()
	m, ok, err := eng.GetMessage(id)
	if err != nil || !ok {
		t.Fatalf("GetMessage(%s): ok=%v err=%v", id, ok, err)
	}
	return m
}

func startEngine(t *testing.T, opts Options) *Engine {
	t.Helper()
	eng := New(opts)
	if err := eng.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = eng.Shutdown(context.Background()) })
	return eng
}

func openTestStore(t *testing.T, path string) *store.Store {
	t.Helper()
	kr, err := keyring.New(1, "n1", testClusterKey, nil)
	if err != nil {
		t.Fatalf("keyring: %v", err)
	}
	st, err := store.Open(store.Options{Path: path, Keyring: kr})
	if err != nil {
		t.Fatalf("abrir store: %v", err)
	}
	return st
}

var testClusterKey = func() []byte {
	k, err := keyring.GenerateClusterKey()
	if err != nil {
		panic(err)
	}
	return k
}()

// Hallazgo 1 (L5): con dos nodos, si el dueño se retira o se deshabilita ya no queda
// ningún otro habilitado: la copia releva igual al vencer la reserva.
func TestQA2_1_FailoverWithNoPeers_L5(t *testing.T) {
	cases := map[string]func(*testing.T, *state.State){
		"dueño deshabilitado": func(t *testing.T, st *state.State) { setNodeEnabled(t, st, "n1", false) },
		"dueño retirado":      func(t *testing.T, st *state.State) { retireNode(t, st, "n1") },
	}
	for name, leave := range cases {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fix := makeFixture([]string{"n1", "n2"})
				spy := newSpyPeers([]string{"n1"})
				eng := startEngine(t, Options{SelfNodeID: "n2", State: fix.state, Store: newMemStore(), Peers: spy, Sender: newFakeSender(nil)})

				m := pendingMsg(fix, "l5-solo", "n1", time.Now().UTC(), fix.dest1ID)
				if resp, code := eng.HandleMsgPut("n1", MsgPutRequest{Message: m}); code != "" || !resp.Stored {
					t.Fatalf("HandleMsgPut: %+v %q", resp, code)
				}
				spy.mu.Lock()
				spy.peers = nil
				spy.mu.Unlock()
				leave(t, fix.state)

				time.Sleep(29 * time.Second)
				synctest.Wait()
				if got := mustGet(t, eng, m.ID); got.Turn != 0 || got.Status() != model.MessagePending {
					t.Fatalf("L5: relevó antes de los 30s: turno %d, %s", got.Turn, got.Status())
				}
				time.Sleep(3 * time.Second)
				synctest.Wait()
				if got := mustGet(t, eng, m.ID); got.Status() != model.MessageSent || got.Owner != "n2" || got.Turn != 1 {
					t.Fatalf("L5: sin otros nodos debe relevar: dueño %s, turno %d, %s", got.Owner, got.Turn, got.Status())
				}
			})
		})
	}
}

// Hallazgo 2 (N16): el nodo deshabilitado cede al siguiente en orden circular, no
// renueva la reserva mientras cede y, si nadie acepta, los termina él.
func TestQA2_2_DisabledNodeHandsOff_N16(t *testing.T) {
	t.Run("cede al siguiente habilitado", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			nodes := []string{"n1", "n2", "n3"}
			fix := makeFixture(nodes)
			net := newSimNet(nodes)
			senders := map[string]*fakeSender{}
			engines := map[string]*Engine{}
			for _, id := range nodes {
				senders[id] = newFakeSender(nil)
				engines[id] = startEngine(t, Options{SelfNodeID: id, State: fix.state, Store: newMemStore(), Peers: net.peersFor(id), Sender: senders[id]})
				net.register(id, engines[id])
			}
			setNodeEnabled(t, fix.state, "n2", false)
			m := pendingMsg(fix, "n16-cede", "n2", time.Now().UTC(), fix.dest1ID)
			plant(engines["n2"], m)

			time.Sleep(5 * time.Second)
			synctest.Wait()
			if a, b, c := senders["n1"].count(), senders["n2"].count(), senders["n3"].count(); a != 0 || b != 0 || c != 1 {
				t.Fatalf("N16: debía enviarlo solo n3; envíos n1=%d n2=%d n3=%d", a, b, c)
			}
			if got := mustGet(t, engines["n3"], m.ID); got.Owner != "n3" || got.Turn != 1 || got.Status() != model.MessageSent {
				t.Fatalf("N16: estado en n3: dueño %s, turno %d, %s", got.Owner, got.Turn, got.Status())
			}
		})
	})

	t.Run("no renueva mientras cede y si nadie acepta lo termina", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fix := makeFixture([]string{"n1", "n2", "n3", "n4", "n5"})
			setNodeEnabled(t, fix.state, "n1", false)
			spy := newSpyPeers([]string{"n2", "n3", "n4", "n5"})
			var ceding atomic.Bool
			ceding.Store(true)
			var leasesWhileCeding atomic.Int64
			var order []string
			spy.onLease = func(ctx context.Context, target string, req MsgLeaseRequest) (MsgLeaseResponse, error) {
				if ceding.Load() {
					leasesWhileCeding.Add(1)
				}
				return MsgLeaseResponse{}, nil
			}
			// Cuatro nodos que rechazan tras 4s: la cesión dura 16s, más que una reserva.
			spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
				if req.Message.Turn == 1 {
					spy.mu.Lock()
					order = append(order, target)
					spy.mu.Unlock()
					time.Sleep(4 * time.Second)
					if target == "n5" {
						ceding.Store(false)
					}
				}
				return MsgPutResponse{}, &PeerError{Code: PeerErrFull}
			}
			sender := newFakeSender(nil)
			eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: spy, Sender: sender})
			m := pendingMsg(fix, "n16-nadie", "n1", time.Now().UTC(), fix.dest1ID)
			plant(eng, m)

			time.Sleep(15 * time.Second)
			synctest.Wait()
			if n := leasesWhileCeding.Load(); n != 0 || sender.count() != 0 {
				t.Fatalf("N16: mientras cede no renueva (%d reservas) ni envía (%d envíos)", n, sender.count())
			}
			time.Sleep(5 * time.Second)
			synctest.Wait()
			spy.mu.Lock()
			defer spy.mu.Unlock()
			if !slices.Equal(order, []string{"n2", "n3", "n4", "n5"}) {
				t.Fatalf("N16, L6: orden de cesión %v", order)
			}
			if got := mustGet(t, eng, m.ID); got.Status() != model.MessageSent || got.Owner != "n1" {
				t.Fatalf("N16: si nadie acepta lo termina él: dueño %s, %s", got.Owner, got.Status())
			}
		})
	})

	t.Run("nodo retirado termina los suyos", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fix := makeFixture([]string{"n1", "n2"})
			retireNode(t, fix.state, "n1")
			spy := newSpyPeers([]string{"n2"})
			spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
				<-ctx.Done()
				return MsgPutResponse{}, ctx.Err()
			}
			sender := newFakeSender(nil)
			eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: spy, Sender: sender})
			plant(eng, pendingMsg(fix, "n15", "n1", time.Now().UTC(), fix.dest1ID))
			synctest.Wait()
			if sender.count() != 1 {
				t.Fatalf("N15: el nodo retirado sigue enviando lo que tenía; envíos=%d", sender.count())
			}
		})
	})
}

// Hallazgo 2 (N16): sin nada que hacer, el bucle no da vueltas. En tiempo real, porque
// un giro impediría avanzar al reloj simulado.
func TestQA2_2_DisabledNodeLoopDoesNotSpin_N16(t *testing.T) {
	// answer decide qué contesta el otro nodo; release se cierra al acabar la prueba.
	answers := map[string]func(release chan struct{}) error{
		"nodo solo":           nil,
		"par que rechaza":     func(chan struct{}) error { return &PeerError{Code: PeerErrDisabled} },
		"par que no contesta": func(release chan struct{}) error { <-release; return errors.New("sin conexión") },
	}
	for name, answer := range answers {
		for _, later := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, envío futuro %v", name, later), func(t *testing.T) {
				t.Parallel()
				fix := makeFixture([]string{"n1", "n2"})
				setNodeEnabled(t, fix.state, "n1", false)
				release := make(chan struct{})
				sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
					<-release
					return nil
				})
				opts := Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Sender: sender}
				if answer != nil {
					spy := newSpyPeers([]string{"n2"})
					spy.onPut = func(context.Context, string, MsgPutRequest) (MsgPutResponse, error) {
						return MsgPutResponse{}, answer(release)
					}
					opts.Peers = spy
				}
				eng := startEngine(t, opts)
				defer close(release)
				for i := range 20 {
					m := pendingMsg(fix, fmt.Sprintf("giro-%d", i), "n1", time.Now().UTC(), fix.dest1ID)
					if later {
						m.Deliveries[0].NextAt = model.FormatTime(time.Now().Add(time.Hour))
					}
					plant(eng, m)
				}
				time.Sleep(200 * time.Millisecond)
				before := eng.steps.Load()
				time.Sleep(300 * time.Millisecond)
				if n := eng.steps.Load() - before; n > 20 {
					t.Fatalf("N16: el bucle dio %d pasadas en 300ms sin nada que hacer", n)
				}
			})
		}
	}
}

// Hallazgo 3: ninguna operación sobre un resumen escribe en sus mapas liberados.
func TestQA2_3_EveryHandlerWorksOnSummary_M14(t *testing.T) {
	for _, owner := range []string{"n1", "n2", "n3"} {
		for _, inOwner := range []string{"n1", "n2", "n3"} {
			for _, turn := range []int{0, 1, 2} {
				for _, status := range []model.DeliveryStatus{model.DeliverySent, model.DeliveryFailed, model.DeliveryPending} {
					t.Run(fmt.Sprintf("local %s, llega %s turno %d %s", owner, inOwner, turn, status), func(t *testing.T) {
						synctest.Test(t, func(t *testing.T) {
							fix := makeFixture([]string{"n1", "n2", "n3"})
							base := pendingMsg(fix, "resumen", owner, time.Now().UTC(), fix.dest1ID, fix.dest2ID)
							ops := map[string]func(*Engine, model.Message){
								"put": func(e *Engine, m model.Message) { e.HandleMsgPut("n2", MsgPutRequest{Message: m}) },
								"lease": func(e *Engine, m model.Message) {
									e.HandleMsgLease("n2", MsgLeaseRequest{Items: []MsgLeaseItem{{ID: m.ID, Turn: m.Turn}}})
								},
								"done": func(e *Engine, m model.Message) {
									e.HandleMsgDone("n2", MsgDoneRequest{ID: m.ID, Turn: m.Turn, Deliveries: m.Deliveries})
								},
								"conflicto": func(e *Engine, m model.Message) {
									m.BodyHash = model.BodyHash("otro", "otro", "")
									e.HandleMsgPut("n2", MsgPutRequest{Message: m})
								},
							}
							for name, op := range ops {
								eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: newSpyPeers([]string{"n2", "n3"}), Sender: newFakeSender(nil)})
								plantSummary(eng, withStatus(base, 1, model.DeliveryFailed, "403"))
								in := withStatus(base, turn, status, "403")
								in.Owner = inOwner
								op(eng, in)
								synctest.Wait()
								if !eng.mu.TryLock() {
									t.Fatalf("%s: el candado quedó tomado", name)
								}
								eng.mu.Unlock()
							}
						})
					})
				}
			}
		}
	}
}

// panicStore falla con panic en cada escritura cuando armed está activo.
type panicStore struct {
	*memStore
	armed atomic.Bool
}

func (s *panicStore) EnqueueMessage(msg model.Message) {
	if s.armed.Load() {
		panic("escritura imposible")
	}
	s.memStore.EnqueueMessage(msg)
}

func (s *panicStore) EnqueueMessageState(msg model.Message) {
	if s.armed.Load() {
		panic("escritura imposible")
	}
	s.memStore.EnqueueMessageState(msg)
}

// Hallazgo 3: un panic dentro de una operación no deja tomado el candado del motor.
func TestQA2_3_PanicInHandlerReleasesLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		ps := &panicStore{memStore: newMemStore()}
		eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: ps, Sender: newFakeSender(nil)})
		now := time.Now().UTC()
		copyMsg := pendingMsg(fix, "panic-copia", "n2", now, fix.dest1ID, fix.dest2ID)
		failed := withStatus(pendingMsg(fix, "panic-fallido", "n1", now, fix.dest1ID), 0, model.DeliveryFailed, "403")
		for _, m := range []model.Message{copyMsg, failed} {
			if _, code := eng.HandleMsgPut("n2", MsgPutRequest{Message: m}); code != "" {
				t.Fatalf("preparar %s: %q", m.IdempotencyKey, code)
			}
		}
		synctest.Wait()

		// En orden: cada paso cambia algo del registro que dejó el anterior.
		ops := []struct {
			name string
			run  func()
		}{
			{"HandleMsgPut nuevo", func() {
				eng.HandleMsgPut("n2", MsgPutRequest{Message: pendingMsg(fix, "panic-nuevo", "n2", now, fix.dest1ID)})
			}},
			{"HandleMsgPut existente", func() {
				m := copyMsg.Clone()
				m.Turn = 1
				eng.HandleMsgPut("n2", MsgPutRequest{Message: m})
			}},
			{"HandleMsgLease", func() {
				eng.HandleMsgLease("n2", MsgLeaseRequest{Items: []MsgLeaseItem{{ID: copyMsg.ID, Turn: 7}}})
			}},
			{"HandleMsgDone", func() {
				done := withStatus(copyMsg, 9, model.DeliverySent, "")
				eng.HandleMsgDone("n2", MsgDoneRequest{ID: done.ID, Turn: 9, Deliveries: done.Deliveries[:1]})
			}},
			{"RetryMessage", func() { _, _ = eng.RetryMessage(failed.ID) }},
			{"AcceptAndWait", func() {
				eng.AcceptAndWait(context.Background(), AcceptInput{TokenID: fix.tokenID, IdempotencyKey: "panic-acepta", Message: "M", Category: "solo1"})
			}},
		}
		for _, op := range ops {
			ps.armed.Store(true)
			func() {
				defer func() {
					if recover() == nil {
						t.Errorf("%s: la prueba esperaba un panic", op.name)
					}
				}()
				op.run()
			}()
			ps.armed.Store(false)
			if !eng.mu.TryLock() {
				t.Fatalf("%s: el panic dejó tomado el candado del motor", op.name)
			}
			eng.mu.Unlock()
			synctest.Wait()
		}
	})
}

// Hallazgo 4 (M14): ningún camino hace que un resumen vuelva a pendiente sin contenido,
// envíe un msg_put o mande un mensaje vacío a un destino.
func TestQA2_4_SummaryNeverTravelsOrReopensEmpty_M14(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		spy := newSpyPeers([]string{"n2"})
		var puts, emptySends atomic.Int64
		spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
			puts.Add(1)
			return MsgPutResponse{Stored: true}, nil
		}
		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			if req.Message == "" {
				emptySends.Add(1)
			}
			return nil
		})
		eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: spy, Sender: sender})
		m := withStatus(pendingMsg(fix, "vacio", "n1", time.Now().UTC(), fix.dest1ID, fix.dest2ID), 1, model.DeliveryFailed, "403")
		plantSummary(eng, m)
		check := func(step string) {
			t.Helper()
			time.Sleep(12 * time.Second)
			synctest.Wait()
			if got := mustGet(t, eng, m.ID); got.Status() == model.MessagePending {
				t.Fatalf("%s: el resumen volvió a pendiente sin contenido", step)
			}
			if puts.Load() != 0 || emptySends.Load() != 0 {
				t.Fatalf("%s: %d msg_put y %d envíos vacíos desde un resumen", step, puts.Load(), emptySends.Load())
			}
		}

		pend := withStatus(m, 5, model.DeliveryPending, "")
		eng.HandleMsgDone("n2", MsgDoneRequest{ID: m.ID, Turn: 5, Deliveries: pend.Deliveries})
		check("msg_done con turno mayor y pendiente")

		empty := pend.Clone()
		empty.Title, empty.Message, empty.Category = "", "", ""
		for _, owner := range []string{"n1", "n2"} {
			empty.Owner = owner
			if resp, code := eng.HandleMsgPut("n2", MsgPutRequest{Message: empty}); code == "" || resp.Stored {
				t.Fatalf("M14: un msg_put pendiente sin contenido no puede contar como copia: %+v %q", resp, code)
			}
			check("msg_put pendiente sin contenido, dueño " + owner)
		}

		spy.onState = func(ctx context.Context, target string, req MsgStateRequest) (MsgStateResponse, error) {
			return MsgStateResponse{Messages: []MsgStateItem{{ID: m.ID, Turn: 6, Owner: "n2", Deliveries: pend.Deliveries}}}, nil
		}
		eng.syncStatesFromPeers(context.Background(), []string{"n2"}, []string{m.ID})
		check("msg_state con turno mayor y pendiente")

		late := withStatus(m, 0, model.DeliverySent, "")
		late.Owner = "n2"
		if _, code := eng.HandleMsgPut("n2", MsgPutRequest{Message: late}); code != PeerErrStale {
			t.Fatalf("L2: un turno menor recibe stale, no %q", code)
		}
		check("msg_put antiguo con un resultado nuevo")
		if got := mustGet(t, eng, m.ID); got.Status() != model.MessageSent {
			t.Fatalf("L10: sent gana siempre, también en un resumen: %s", got.Status())
		}
	})
}

// Hallazgo 4 (M14, L13): con su contenido, un resumen sí vuelve a pendiente y se envía.
func TestQA2_4_SummaryReopensWithContent_L13(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		sender := newFakeSender(nil)
		eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: newSpyPeers([]string{"n2"}), Sender: sender})
		m := withStatus(pendingMsg(fix, "reabre", "n2", time.Now().UTC(), fix.dest1ID), 1, model.DeliveryFailed, "403")
		plantSummary(eng, m)
		again := withStatus(m, 2, model.DeliveryPending, "")
		if resp, code := eng.HandleMsgPut("n2", MsgPutRequest{Message: again}); code != "" || !resp.Stored {
			t.Fatalf("msg_put del reintento: %+v %q", resp, code)
		}
		if got := mustGet(t, eng, m.ID); got.Status() != model.MessagePending || got.Message != "M" {
			t.Fatalf("L13: debía quedar pendiente con contenido: %s %q", got.Status(), got.Message)
		}
		time.Sleep(35 * time.Second)
		synctest.Wait()
		sender.mu.Lock()
		defer sender.mu.Unlock()
		if len(sender.sent) != 1 || sender.sent[0].Message != "M" {
			t.Fatalf("L5: la copia restaurada debe relevarse y enviarse con contenido: %+v", sender.sent)
		}
	})
}

// Hallazgo 5 (L4, L10): la reserva que anuncia un turno no cambia a qué turno
// pertenecen los estados, tampoco después de un reinicio: el msg_put que llega detrás
// con el reintento manual gana.
func TestQA2_5_LeaseBeforePutKeepsRetry_L4_L10(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("reinicio %v", restart), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), store.DBFileName)
			fix := makeFixture([]string{"n1", "n2"})
			st := openTestStore(t, path)
			newEngine := func() *Engine {
				eng := New(Options{SelfNodeID: "n2", State: fix.state, Store: st, Sender: newFakeSender(nil)})
				if err := eng.Start(context.Background()); err != nil {
					t.Fatalf("Start: %v", err)
				}
				return eng
			}
			eng := newEngine()
			stop := func() {
				if err := eng.Shutdown(context.Background()); err != nil {
					t.Fatalf("Shutdown: %v", err)
				}
				if err := st.Close(); err != nil {
					t.Fatalf("cerrar store: %v", err)
				}
			}
			defer func() { stop() }()

			// Uno enviado y otro fallido: el envío logrado no se puede perder.
			m := withStatus(pendingMsg(fix, "reserva-antes", "n1", time.Now().UTC().Add(-time.Hour), fix.dest1ID, fix.dest2ID), 0, model.DeliveryFailed, "403")
			m.Deliveries[1].Status = model.DeliverySent
			m.Deliveries[1].LastError = nil
			if resp, code := eng.HandleMsgPut("n1", MsgPutRequest{Message: m}); code != "" || !resp.Stored {
				t.Fatalf("msg_put inicial: %+v %q", resp, code)
			}
			resp := eng.HandleMsgLease("n1", MsgLeaseRequest{Items: []MsgLeaseItem{{ID: m.ID, Turn: 1}}})
			if len(resp.Stale) != 0 {
				t.Fatalf("L4: un turno mayor no es stale: %+v", resp)
			}
			if restart {
				stop()
				st = openTestStore(t, path)
				eng = newEngine()
			}
			if got := mustGet(t, eng, m.ID); got.Turn != 1 || got.Owner != "n1" {
				t.Fatalf("L4: debía anotar a n1 con turno 1: %s turno %d", got.Owner, got.Turn)
			}
			// Quien pregunte no puede tomar el fallo del turno 0 por uno del turno 1.
			for _, it := range eng.HandleMsgState("n3", MsgStateRequest{IDs: []string{m.ID}}).Messages {
				for _, d := range it.Deliveries {
					if d.Status == model.DeliveryFailed {
						t.Fatalf("L4: msg_state atribuye al turno %d un fallo del turno 0", it.Turn)
					}
				}
			}

			retried := m.Clone()
			retried.Turn = 1
			retried.ExpiresAt = model.FormatTime(time.Now().UTC().Add(24 * time.Hour))
			retried.Deliveries[0].Status = model.DeliveryPending
			retried.Deliveries[0].Attempts = 0
			retried.Deliveries[0].LastError = nil
			if resp, code := eng.HandleMsgPut("n1", MsgPutRequest{Message: retried}); code != "" || !resp.Stored {
				t.Fatalf("msg_put del reintento: %+v %q", resp, code)
			}
			got := mustGet(t, eng, m.ID)
			for _, d := range got.Deliveries {
				want := model.DeliveryPending
				if d.DestinationID == m.Deliveries[1].DestinationID {
					want = model.DeliverySent
				}
				if d.Status != want {
					t.Fatalf("L10: destino %s quedó %s, se esperaba %s", d.DestinationID, d.Status, want)
				}
			}
			if got.ExpiresAt != retried.ExpiresAt {
				t.Fatalf("L13: el reintento trae 24 horas nuevas; vence %s y no %s", got.ExpiresAt, retried.ExpiresAt)
			}
		})
	}
}

// Hallazgo 6 (L9): lo que cambia mientras una confirmación está en vuelo se vuelve a
// enviar, tanto si viajaba en msg_done como en msg_put; la copia de un turno anterior no
// confirma la del nuevo.
func TestQA2_6_ConfirmationsOnlyCoverWhatWasSent_L9(t *testing.T) {
	for _, viaPut := range []bool{false, true} {
		t.Run(fmt.Sprintf("dos destinos casi a la vez, msg_put final %v", viaPut), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fix := makeFixture([]string{"n1", "n2"})
				spy := newSpyPeers([]string{"n2"})
				var mu sync.Mutex
				known := map[string]model.DeliveryStatus{} // lo que n2 llegó a saber
				notices := map[string]int{}
				notice := func(kind string, dels []model.Delivery) {
					if countSent(dels) == 0 {
						return
					}
					time.Sleep(800 * time.Millisecond)
					mu.Lock()
					defer mu.Unlock()
					notices[kind]++
					for _, d := range dels {
						if known[d.DestinationID] != model.DeliverySent {
							known[d.DestinationID] = d.Status
						}
					}
				}
				spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
					if viaPut && countSent(req.Message.Deliveries) == 0 {
						return MsgPutResponse{}, errors.New("sin conexión")
					}
					notice("put", req.Message.Deliveries)
					return MsgPutResponse{Stored: true}, nil
				}
				spy.onDone = func(ctx context.Context, target string, req MsgDoneRequest) (MsgDoneResponse, error) {
					notice("done", req.Deliveries)
					return MsgDoneResponse{}, nil
				}
				// El segundo destino termina 300ms después: con el primer aviso en vuelo.
				sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
					wait := time.Second
					if req.Destination.Name == "TG2" {
						wait += 300 * time.Millisecond
					}
					time.Sleep(wait)
					return nil
				})
				eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: spy, Sender: sender})
				res := eng.AcceptAndWait(context.Background(), AcceptInput{TokenID: fix.tokenID, IdempotencyKey: "dos", Message: "M"})
				time.Sleep(4 * time.Second)
				synctest.Wait()

				mu.Lock()
				defer mu.Unlock()
				if known[fix.dest1ID] != model.DeliverySent || known[fix.dest2ID] != model.DeliverySent {
					t.Fatalf("L9: n2 no supo los dos resultados: %v (avisos %v)", known, notices)
				}
				if kind := map[bool]string{false: "done", true: "put"}[viaPut]; notices[kind] == 0 {
					t.Fatalf("la prueba debía pasar por %s: %v", kind, notices)
				}
				eng.mu.Lock()
				defer eng.mu.Unlock()
				if rec := eng.msgs[res.ID]; !rec.summary {
					t.Fatal("M14: con todo confirmado debía quedar un resumen")
				}
			})
		})
	}

	t.Run("copia de un turno anterior", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fix := makeFixture([]string{"n1", "n2"})
			spy := newSpyPeers([]string{"n2"})
			spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
				if req.Message.Turn > 0 {
					return MsgPutResponse{}, errors.New("sin conexión")
				}
				time.Sleep(time.Second)
				return MsgPutResponse{Stored: true}, nil
			}
			eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: spy, Sender: newFakeSender(nil)})
			m := pendingMsg(fix, "turno", "n1", time.Now().UTC(), fix.dest1ID, fix.dest2ID)
			errText := "403"
			m.Deliveries[0].Status, m.Deliveries[0].LastError = model.DeliveryFailed, &errText
			for i := range m.Deliveries {
				m.Deliveries[i].NextAt = model.FormatTime(time.Now().Add(time.Hour))
			}
			rec := plant(eng, m)
			synctest.Wait()
			// Con la copia del turno 0 en vuelo llega un reintento manual: turno 1.
			time.Sleep(500 * time.Millisecond)
			if _, err := eng.RetryMessage(m.ID); err != nil {
				t.Fatalf("RetryMessage: %v", err)
			}
			eng.mu.Lock()
			rec.msg.Deliveries[0].NextAt = model.FormatTime(time.Now().Add(time.Hour))
			eng.mu.Unlock()
			time.Sleep(2 * time.Second)
			synctest.Wait()
			eng.mu.Lock()
			defer eng.mu.Unlock()
			if rec.copyPeers["n2"] {
				t.Fatal("L9: la confirmación del turno 0 no vale para el turno 1")
			}
		})
	})
}

func countSent(dels []model.Delivery) int {
	n := 0
	for _, d := range dels {
		if d.Status == model.DeliverySent {
			n++
		}
	}
	return n
}

// Hallazgo 7 (L4): 500 mensajes aceptados en momentos distintos y un nodo que tarda
// 800ms en contestar: ninguna reserva pasa de 15 segundos sin renovar.
func TestQA2_7_AllLeasesRenewedWithin15s_L4(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		spy := newSpyPeers([]string{"n2"})
		const total = 500

		var mu sync.Mutex
		lastRenew := make(map[string]time.Time, total)
		var maxGap time.Duration
		requests := 0
		spy.onLease = func(ctx context.Context, target string, req MsgLeaseRequest) (MsgLeaseResponse, error) {
			time.Sleep(800 * time.Millisecond)
			now := time.Now().UTC()
			mu.Lock()
			defer mu.Unlock()
			requests++
			for _, it := range req.Items {
				maxGap = max(maxGap, now.Sub(lastRenew[it.ID]))
				lastRenew[it.ID] = now
			}
			return MsgLeaseResponse{}, nil
		}

		eng := New(Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: spy, Sender: newFakeSender(nil)})
		_ = eng.Start(context.Background())
		defer func() { _ = eng.Shutdown(context.Background()) }()

		// La reserva de cada mensaje empieza a contar cuando se crea, repartidos en 10s.
		for i := range total {
			now := time.Now().UTC()
			key := fmt.Sprintf("lease-%d", i)
			m := model.Message{
				ID: model.MessageID(fix.tokenID, key), TokenID: fix.tokenID, IdempotencyKey: key,
				BodyHash: model.BodyHash("T", "M", "solo1"), Title: "T", Message: "M", Category: "solo1",
				CreatedAt: model.FormatTime(now), ExpiresAt: model.FormatTime(now.Add(24 * time.Hour)),
				Owner: "n1", Turn: 0,
				Deliveries: []model.Delivery{{
					DestinationID: fix.dest1ID, Status: model.DeliveryPending,
					NextAt: model.FormatTime(now.Add(5 * time.Minute)), UpdatedAt: model.FormatTime(now),
				}},
			}
			mu.Lock()
			lastRenew[m.ID] = now
			mu.Unlock()
			eng.mu.Lock()
			rec := eng.newRecord(m, now)
			rec.copyPeers["n2"] = true
			eng.addRecordLocked(rec, now)
			eng.mu.Unlock()
			eng.signalLoop()
			time.Sleep(20 * time.Millisecond)
		}

		time.Sleep(60 * time.Second)
		synctest.Wait()

		mu.Lock()
		defer mu.Unlock()
		now := time.Now().UTC()
		late := 0
		for _, at := range lastRenew {
			if now.Sub(at) > 15*time.Second {
				late++
			}
		}
		if late > 0 || maxGap > 15*time.Second {
			t.Fatalf("L4: %d de %d reservas llevan más de 15s sin renovar; mayor espera %v", late, total, maxGap)
		}
		// Un solo reloj por nodo: unas 7 peticiones en 70s, cada una con la lista completa.
		if requests > 10 {
			t.Fatalf("L4: %d peticiones de reserva en 70s; se esperaba una cada 10s", requests)
		}
	})
}

// Hallazgo 8 (L10, E8): un envío logrado se anota siempre y la caducidad no marca como
// fallida una entrega que se está ejecutando.
func TestQA2_8_SuccessAlwaysRecorded_L10_E8(t *testing.T) {
	cases := map[string]func(t *testing.T, eng *Engine, fix testFixture, m model.Message){
		"caduca durante el envío": func(t *testing.T, eng *Engine, fix testFixture, m model.Message) {
			time.Sleep(3 * time.Second)
			synctest.Wait()
			if got := mustGet(t, eng, m.ID); got.Deliveries[0].Status != model.DeliveryPending {
				t.Fatalf("E8: marcó %s una entrega en ejecución", got.Deliveries[0].Status)
			}
		},
		"llega un fallo de otro nodo": func(t *testing.T, eng *Engine, fix testFixture, m model.Message) {
			eng.HandleMsgDone("n2", MsgDoneRequest{ID: m.ID, Turn: 3, Deliveries: withStatus(m, 3, model.DeliveryFailed, "403").Deliveries})
		},
		"otro nodo toma el mensaje": func(t *testing.T, eng *Engine, fix testFixture, m model.Message) {
			taken := m.Clone()
			taken.Turn, taken.Owner = 1, "n2"
			if _, code := eng.HandleMsgPut("n2", MsgPutRequest{Message: taken}); code != "" {
				t.Fatalf("msg_put del relevo: %q", code)
			}
		},
		"se deshabilita el destino": func(t *testing.T, eng *Engine, fix testFixture, m model.Message) {
			d := fix.dest1Data
			d.Enabled = false
			if _, err := fix.state.PutLocal(model.KindDestination, fix.dest1ID, d, false); err != nil {
				t.Fatalf("PutLocal: %v", err)
			}
			eng.signalLoop()
		},
	}
	for name, during := range cases {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fix := makeFixture([]string{"n1", "n2"})
				release := make(chan struct{})
				sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
					<-release
					return nil
				})
				spy := newSpyPeers([]string{"n2"})
				eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: spy, Sender: sender})
				m := pendingMsg(fix, "exito", "n1", time.Now().UTC(), fix.dest1ID)
				if name == "caduca durante el envío" {
					m.ExpiresAt = model.FormatTime(time.Now().Add(2 * time.Second))
				}
				plant(eng, m)
				synctest.Wait()
				during(t, eng, fix, m)
				synctest.Wait()
				close(release)
				synctest.Wait()
				if got := mustGet(t, eng, m.ID); got.Deliveries[0].Status != model.DeliverySent {
					t.Fatalf("L10: el envío terminó bien y quedó %s", got.Deliveries[0].Status)
				}
			})
		})
	}
}

// Hallazgo 9 (M5): el resultado de un envío del mensaje anterior nunca se anota en el
// nuevo con la misma clave; el éxito tardío queda en el archivado.
func TestQA2_9_OldResultStaysWithOldMessage_M5(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		releaseOld, releaseNew := make(chan struct{}), make(chan struct{})
		var newCalls atomic.Int64
		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			if req.Message == "nuevo" {
				newCalls.Add(1)
				<-releaseNew
				return nil
			}
			<-releaseOld
			return nil
		})
		ms := newMemStore()
		eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: ms, Sender: sender, AttemptTimeout: time.Hour})
		old := pendingMsg(fix, "clave", "n1", time.Now().UTC().Add(-25*time.Hour), fix.dest1ID)
		old.ExpiresAt = model.FormatTime(time.Now().Add(time.Hour))
		ms.EnqueueMessage(old)
		plant(eng, old)
		synctest.Wait()

		done := make(chan NotifyResult, 1)
		go func() {
			done <- eng.AcceptAndWait(context.Background(), AcceptInput{TokenID: fix.tokenID, IdempotencyKey: "clave", Title: "T", Message: "nuevo", Category: "solo1"})
		}()
		synctest.Wait()
		archivedID := model.ArchivedMessageID(old.ID, mustTime(t, old.CreatedAt))
		if got := mustGet(t, eng, archivedID); got.Status() != model.MessageFailed || got.Deliveries[0].LastError == nil || *got.Deliveries[0].LastError != "caducado" {
			t.Fatalf("M5: lo pendiente del archivado queda caducado: %+v", got.Deliveries)
		}

		close(releaseOld)
		synctest.Wait()
		if got := mustGet(t, eng, old.ID); got.Status() != model.MessagePending || got.Message != "nuevo" {
			t.Fatalf("M5: el resultado del anterior se anotó en el nuevo: %s %q", got.Status(), got.Message)
		}
		if got := mustGet(t, eng, archivedID); got.Status() != model.MessageSent {
			t.Fatalf("L10: el éxito tardío del anterior debe quedar en su archivado: %s", got.Status())
		}
		close(releaseNew)
		if res := <-done; res.HTTPStatus != 200 || newCalls.Load() != 1 {
			t.Fatalf("M5: el nuevo debía enviarse una vez: %+v, envíos %d", res, newCalls.Load())
		}
	})
}

// Hallazgo 9 (M5): un trabajo del mensaje anterior que seguía en cola no se envía ni
// ocupa el turno del nuevo.
func TestQA2_9_QueuedOldJobIsDropped_M5(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		release := make(chan struct{})
		var mu sync.Mutex
		var sent []string
		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			if req.Message == "tapón" {
				<-release
			}
			mu.Lock()
			sent = append(sent, req.Message)
			mu.Unlock()
			return nil
		})
		eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Sender: sender, MaxConcurrentPerDest: 1, AttemptTimeout: time.Hour})
		plug := pendingMsg(fix, "tapon", "n1", time.Now().UTC(), fix.dest1ID)
		plug.Message = "tapón"
		plant(eng, plug)
		synctest.Wait()
		old := pendingMsg(fix, "clave", "n1", time.Now().UTC().Add(-25*time.Hour), fix.dest1ID)
		old.ExpiresAt = model.FormatTime(time.Now().Add(time.Hour))
		old.Message = "viejo"
		plant(eng, old)
		synctest.Wait()
		eng.AcceptAndWait(context.Background(), AcceptInput{TokenID: fix.tokenID, IdempotencyKey: "clave", Title: "T", Message: "nuevo", Category: "solo1"})
		close(release)
		time.Sleep(time.Second)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(sent, []string{"tapón", "nuevo"}) {
			t.Fatalf("M5: envíos %v; el anterior ya no se envía y el nuevo una vez", sent)
		}
		if got := mustGet(t, eng, old.ID); got.Status() != model.MessageSent {
			t.Fatalf("el nuevo quedó %s", got.Status())
		}
	})
}

// Hallazgo 9 (M5): tras un reinicio, lo que quedó pendiente en el archivado no se envía.
func TestQA2_9_ArchivedPendingNotSentAfterRestart_M5(t *testing.T) {
	path := filepath.Join(t.TempDir(), store.DBFileName)
	fix := makeFixture([]string{"n1"})
	block := make(chan struct{})
	st := openTestStore(t, path)
	eng := New(Options{SelfNodeID: "n1", State: fix.state, Store: st, Sender: newFakeSender(nil), NotifyWait: 10 * time.Millisecond})
	if err := eng.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	old := pendingMsg(fix, "clave", "n1", time.Now().UTC().Add(-25*time.Hour), fix.dest1ID)
	old.ExpiresAt = model.FormatTime(time.Now().Add(time.Hour))
	old.Deliveries[0].NextAt = model.FormatTime(time.Now().Add(time.Hour))
	st.EnqueueMessage(old)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	plant(eng, old)
	eng.AcceptAndWait(context.Background(), AcceptInput{TokenID: fix.tokenID, IdempotencyKey: "clave", Title: "T", Message: "nuevo", Category: "solo1"})
	if err := eng.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("cerrar: %v", err)
	}
	close(block)

	st = openTestStore(t, path)
	defer func() { _ = st.Close() }()
	pending, err := st.LoadPendingMessages()
	if err != nil {
		t.Fatalf("LoadPendingMessages: %v", err)
	}
	for _, m := range pending {
		if m.Message != "nuevo" {
			t.Fatalf("M5: tras reiniciar se volvería a enviar el archivado %s", m.ID)
		}
	}
	got, ok, err := st.GetMessage(model.ArchivedMessageID(old.ID, mustTime(t, old.CreatedAt)))
	if err != nil || !ok || got.Status() != model.MessageFailed || got.Deliveries[0].LastError == nil || *got.Deliveries[0].LastError != "caducado" {
		t.Fatalf("M5: archivado en disco: ok=%v err=%v %+v", ok, err, got.Deliveries)
	}
}

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	at, err := model.ParseTime(s)
	if err != nil {
		t.Fatalf("fecha %q: %v", s, err)
	}
	return at
}

// slowFlushStore tarda en vaciar la cola, como un disco lento, y anota si lo consiguió.
type slowFlushStore struct {
	*memStore
	delay   time.Duration
	flushed atomic.Bool
}

func (s *slowFlushStore) Flush(ctx context.Context) error {
	select {
	case <-time.After(s.delay):
		s.flushed.Store(true)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Hallazgo 10 (L12): el apagado cabe en 25 segundos y siempre deja tiempo a la escritura,
// aunque un canal ignore la cancelación y los demás nodos no contesten.
func TestQA2_10_ShutdownWithin25sAndFlushes_L12(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stuck     bool // el canal ignora ctx
		peersHang bool
		pending   int
	}{
		{"canal que ignora la cancelación", true, false, 1},
		{"canal y nodo que no contestan", true, true, 3000},
		{"canal que respeta la cancelación", false, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fix := makeFixture([]string{"n1", "n2"})
				stuck := make(chan struct{})
				defer close(stuck)
				started := make(chan struct{}, 1)
				sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
					select {
					case started <- struct{}{}:
					default:
					}
					if tc.stuck {
						<-stuck
						return nil
					}
					select {
					case <-stuck:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
				spy := newSpyPeers([]string{"n2"})
				var ceded sync.Map
				spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
					if tc.peersHang {
						<-ctx.Done()
						return MsgPutResponse{}, ctx.Err()
					}
					if req.Message.Owner == "n2" {
						ceded.Store(req.Message.ID, req.Message.Deliveries[0].Attempts)
					}
					return MsgPutResponse{Stored: true}, nil
				}
				st := &slowFlushStore{memStore: newMemStore(), delay: 3 * time.Second}
				eng := New(Options{SelfNodeID: "n1", State: fix.state, Store: st, Peers: spy, Sender: sender, AttemptTimeout: time.Hour})
				_ = eng.Start(context.Background())
				var ids []string
				for i := range tc.pending {
					m := pendingMsg(fix, fmt.Sprintf("apagado-%d", i), "n1", time.Now().UTC(), fix.dest1ID)
					ids = append(ids, m.ID)
					plant(eng, m)
				}
				<-started
				start := time.Now()
				err := eng.Shutdown(context.Background())
				if elapsed := time.Since(start); elapsed > 25*time.Second {
					t.Fatalf("L12: el apagado tardó %v", elapsed)
				}
				if err != nil || !st.flushed.Load() {
					t.Fatalf("L12: la escritura no terminó de vaciarse: %v", err)
				}
				if tc.peersHang {
					return
				}
				for _, id := range ids {
					attempts, ok := ceded.Load(id)
					if !ok {
						t.Fatalf("L12: %s no se cedió", id)
					}
					if attempts != 0 {
						t.Fatalf("L12: un envío cortado por el apagado contó como intento: %v", attempts)
					}
				}
			})
		})
	}
}

// Hallazgo 10 (L12): con un servidor de correo que acepta y no contesta, el apagado del
// motor con el envío real de Shoutrrr termina en cuanto corta la conexión.
func TestQA2_10_ShutdownWithSilentSMTP_L12(t *testing.T) {
	ln := silentListener(t)
	fix := makeFixture([]string{"n1"})
	dest := smtpDestination(t, ln)
	if _, err := fix.state.PutLocal(model.KindDestination, fix.dest1ID, dest, false); err != nil {
		t.Fatalf("PutLocal: %v", err)
	}
	ms := newMemStore()
	eng := New(Options{SelfNodeID: "n1", State: fix.state, Store: ms, Sender: channel.NewShoutrrrSender(channel.Options{}), ShutdownWait: 100 * time.Millisecond})
	_ = eng.Start(context.Background())
	m := pendingMsg(fix, "smtp-mudo", "n1", time.Now().UTC(), fix.dest1ID)
	rec := plant(eng, m)
	waitFor(t, "el envío no empezó", func() bool {
		eng.mu.Lock()
		defer eng.mu.Unlock()
		return rec.executing[fix.dest1ID]
	})
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	if err := eng.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("L12: el apagado esperó %v a un canal que no contesta", elapsed)
	}
	if d := mustGet(t, eng, m.ID).Deliveries[0]; d.Status != model.DeliveryPending || d.Attempts != 0 {
		t.Fatalf("L12: el envío cortado debía seguir pendiente sin contar: %+v", d)
	}
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for range 200 {
		if ok() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(what)
}

// silentListener acepta conexiones y nunca contesta.
func silentListener(t *testing.T) *net.TCPAddr {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("escuchar: %v", err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	return ln.Addr().(*net.TCPAddr)
}

func smtpDestination(t *testing.T, addr *net.TCPAddr) model.DestinationData {
	t.Helper()
	cfg, err := model.MarshalData(model.EmailConfig{
		Host: "127.0.0.1", Port: addr.Port, Security: model.EmailSecurityNone,
		From: "ops@example.com", To: []string{"alice@example.com"},
	})
	if err != nil {
		t.Fatalf("configuración de correo: %v", err)
	}
	return model.DestinationData{Name: "Correo", Type: model.DestinationEmail, Enabled: true, Config: cfg}
}

// countingStore cuenta las consultas a la base real.
type countingStore struct {
	*store.Store
	queries atomic.Int64
}

func (s *countingStore) ListMessages(f store.MessageFilter) ([]store.MessageListItem, *string, error) {
	s.queries.Add(1)
	return s.Store.ListMessages(f)
}

func (s *countingStore) GetMessage(id string) (model.Message, bool, error) {
	s.queries.Add(1)
	return s.Store.GetMessage(id)
}

// Hallazgo 11: con 20 000 resúmenes y la base real, cada página tarda menos de 200ms y el
// número de consultas no depende de cuántos mensajes haya en memoria.
func TestQA2_11_HistoryPageCost(t *testing.T) {
	fix := makeFixture([]string{"n1"})
	filters := map[string]store.MessageFilter{
		"sin filtros":        {},
		"enviados":           {Status: "sent"},
		"fallidos":           {Status: "failed"},
		"parciales (ningún)": {Status: "partial"},
		"pendientes (nadie)": {Status: "pending"},
		"categoría":          {Category: "solo1"},
		"destino":            {DestinationID: fix.dest2ID},
		"cliente":            {ClientID: fix.clientID},
		"cliente y estado":   {ClientID: fix.clientID, Status: "sent", Category: "solo1"},
	}
	queriesWith := func(total int, limit time.Duration) map[string]int64 {
		st := openTestStore(t, filepath.Join(t.TempDir(), store.DBFileName))
		defer func() { _ = st.Close() }()
		st.EnqueueRecords(fix.state.Snapshot().AllRecords())
		base := time.Now().UTC().Add(-2 * time.Hour)
		for i := range total {
			m := pendingMsg(fix, fmt.Sprintf("hist-%06d", i), "n1", base.Add(time.Duration(i)*100*time.Millisecond), []string{fix.dest1ID, fix.dest2ID}[i%2])
			m = withStatus(m, 0, []model.DeliveryStatus{model.DeliverySent, model.DeliverySent, model.DeliveryFailed}[i%3], "403")
			if i%5 == 0 {
				m.Category = ""
			}
			st.EnqueueMessage(m)
		}
		if err := st.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		cs := &countingStore{Store: st}
		eng := New(Options{SelfNodeID: "n1", State: fix.state, Store: cs, Sender: newFakeSender(nil)})
		if err := eng.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = eng.Shutdown(context.Background()) }()
		eng.mu.Lock()
		inMemory := len(eng.msgs)
		eng.mu.Unlock()
		if inMemory != total {
			t.Fatalf("se esperaban %d resúmenes en memoria, hay %d", total, inMemory)
		}

		out := map[string]int64{}
		var slowest time.Duration
		defer func() { t.Logf("%d mensajes: página más lenta %v", total, slowest) }()
		for name, f := range filters {
			// Primera página y una del medio; el mejor de tres quita el ruido de la máquina.
			for _, before := range []string{"", model.FormatTime(base.Add(time.Duration(total/2) * 100 * time.Millisecond))} {
				f.Before = before
				best := time.Hour
				for range 3 {
					cs.queries.Store(0)
					start := time.Now()
					items, _, err := eng.ListMessages(f)
					best = min(best, time.Since(start))
					if err != nil {
						t.Fatalf("%s: %v", name, err)
					}
					if empty := strings.HasSuffix(name, ")"); empty != (len(items) == 0) {
						t.Fatalf("%s: %d resultados", name, len(items))
					}
				}
				out[name+before[:min(1, len(before))]] = cs.queries.Load()
				slowest = max(slowest, best)
				if best > limit {
					t.Errorf("%s con %d mensajes: %v por página (máximo %v)", name, total, best, limit)
				}
			}
		}
		return out
	}
	limit, total := 200*time.Millisecond, 20_000
	if raceEnabled {
		// El detector de carreras multiplica el tiempo de SQLite en Go puro: aquí solo se
		// buscan carreras y consultas de más.
		limit, total = 10*limit, 4_000
	}
	few, many := queriesWith(600, limit), queriesWith(total, limit)
	for name, n := range many {
		if n != few[name] || n > 2 {
			t.Errorf("%s: %d consultas con %d mensajes y %d con 600", name, n, total, few[name])
		}
	}
}

// Hallazgo 11: con el disco parado, la página sigue mostrando el estado de memoria, no
// repite ni pierde filas y hace un número acotado de consultas.
func TestQA2_11_HistoryPrefersMemoryWhenDiskLags(t *testing.T) {
	fix := makeFixture([]string{"n1"})
	st := openTestStore(t, filepath.Join(t.TempDir(), store.DBFileName))
	defer func() { _ = st.Close() }()
	cs := &countingStore{Store: st}
	eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: cs, Sender: newFakeSender(nil)})
	const total = 900
	base := time.Now().UTC().Add(-time.Hour)
	want := map[string]bool{}
	for i := range total {
		m := withStatus(pendingMsg(fix, fmt.Sprintf("lag-%04d", i), "n1", base.Add(time.Duration(i)*time.Second), fix.dest1ID), 0, model.DeliveryFailed, "403")
		st.EnqueueMessage(m)
		if i%2 == 0 {
			// En memoria ya consta como enviado; el disco aún lo tiene como fallido.
			want[m.ID] = true
			m = withStatus(m, 0, model.DeliverySent, "")
		}
		now := time.Now().UTC()
		eng.mu.Lock()
		eng.msgs[m.ID] = eng.newRecord(m, now)
		eng.active[m.ID] = eng.msgs[m.ID]
		eng.mu.Unlock()
	}
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	for status, isWanted := range map[string]bool{"sent": true, "failed": false} {
		got := map[string]bool{}
		before := ""
		for page := 0; ; page++ {
			cs.queries.Store(0)
			items, next, err := eng.ListMessages(store.MessageFilter{Status: status, Limit: 50, Before: before})
			if err != nil {
				t.Fatalf("ListMessages: %v", err)
			}
			if n := cs.queries.Load(); n > 60 {
				t.Fatalf("%s: %d consultas en una página", status, n)
			}
			for _, it := range items {
				if got[it.ID] {
					t.Fatalf("%s: %s repetido", status, it.ID)
				}
				if it.Status != status || want[it.ID] != isWanted {
					t.Fatalf("%s: aparece %s con estado %s", status, it.ID, it.Status)
				}
				got[it.ID] = true
			}
			if next == nil {
				break
			}
			if before = *next; page > 100 {
				t.Fatal("la paginación no termina")
			}
		}
		if len(got) != total/2 {
			t.Fatalf("%s: %d mensajes en total, se esperaban %d", status, len(got), total/2)
		}
	}
	eng.mu.Lock()
	clear(eng.msgs)
	clear(eng.active)
	eng.mu.Unlock()
}

// Hallazgo 12 (M14, L9): un nodo que deja de estar habilitado no retiene el contenido de
// un mensaje terminado, sin esperar a otro suceso; uno habilitado y caído, sí.
func TestQA2_12_DonePendingDropsDisabledPeers_M14(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nodes := []string{"n1", "n2", "n3"}
		fix := makeFixture(nodes)
		spy := newSpyPeers([]string{"n2", "n3"})
		down := func(target string) error {
			if target == "n2" {
				return errors.New("sin conexión")
			}
			return nil
		}
		spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
			return MsgPutResponse{Stored: true}, down(target)
		}
		spy.onDone = func(ctx context.Context, target string, req MsgDoneRequest) (MsgDoneResponse, error) {
			return MsgDoneResponse{}, down(target)
		}
		eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: spy, Sender: newFakeSender(nil)})
		m := pendingMsg(fix, "limpieza", "n1", time.Now().UTC(), fix.dest1ID)
		rec := plant(eng, m)
		time.Sleep(30 * time.Second)
		synctest.Wait()
		eng.mu.Lock()
		summary, waiting := rec.summary, len(rec.donePending)
		eng.mu.Unlock()
		if summary || waiting != 1 {
			t.Fatalf("L9: con n2 caído falta su confirmación: resumen=%v pendientes=%d", summary, waiting)
		}

		spy.mu.Lock()
		spy.peers = []string{"n3"}
		spy.mu.Unlock()
		setNodeEnabled(t, fix.state, "n2", false)
		synctest.Wait()
		eng.mu.Lock()
		defer eng.mu.Unlock()
		if !rec.summary || len(rec.donePending) != 0 || eng.ownedBytes != 0 {
			t.Fatalf("M14: al deshabilitar n2 debía liberarse: resumen=%v pendientes=%d bytes=%d", rec.summary, len(rec.donePending), eng.ownedBytes)
		}
	})
}

// Hallazgo 13 (M13): el límite de contenido cuenta también el de los terminados que aún
// no se pueden liberar, propios y copias, y se recupera al liberarlos.
func TestQA2_13_CapacityCountsUnreleasedContent_M13(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		ms := &switchStore{memStore: newMemStore()}
		eng := startEngine(t, Options{
			SelfNodeID: "n1", State: fix.state, Store: ms, Sender: newFakeSender(nil),
			MaxOwnedBytes: 100, MaxCopiesBytes: 100,
		})
		body := strings.Repeat("x", 80)
		accept := func(key string) int {
			return eng.AcceptAndWait(context.Background(), AcceptInput{TokenID: fix.tokenID, IdempotencyKey: key, Message: body, Category: "solo1"}).HTTPStatus
		}
		if got := accept("m13-1"); got != 200 {
			t.Fatalf("primer mensaje: %d", got)
		}
		if got := accept("m13-2"); got != 503 {
			t.Fatalf("M13: con el terminado ocupando memoria se esperaba 503, no %d", got)
		}
		put := func(key string) string {
			m := withStatus(pendingMsg(fix, key, "n2", time.Now().UTC(), fix.dest1ID), 0, model.DeliverySent, "")
			m.Message = body
			_, code := eng.HandleMsgPut("n2", MsgPutRequest{Message: m})
			return code
		}
		if code := put("copia-1"); code != "" {
			t.Fatalf("primera copia: %q", code)
		}
		if code := put("copia-2"); code != PeerErrFull {
			t.Fatalf("M13: las copias terminadas también ocupan: %q", code)
		}
		ms.persisted.Store(true)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if got := accept("m13-3"); got != 200 {
			t.Fatalf("M13: al liberarse el contenido debía haber sitio: %d", got)
		}
		if code := put("copia-3"); code != "" {
			t.Fatalf("M13: al liberarse la copia debía haber sitio: %q", code)
		}
	})
}

// switchStore no confirma escrituras hasta que persisted se activa.
type switchStore struct {
	*memStore
	persisted atomic.Bool
}

func (s *switchStore) IsMessagePersisted(string) bool { return s.persisted.Load() }

// Hallazgo 14 (L1): en empate de turno decide solo el ID del nodo, sea quien sea el dueño.
func TestQA2_14_LeaseTieBreakByID_L1(t *testing.T) {
	for _, tc := range []struct {
		self, from string
		wantStale  bool
		wantOwner  string
	}{
		{"n1", "n2", false, "n2"},
		{"n2", "n1", true, "n2"},
	} {
		t.Run(tc.from+" renueva a "+tc.self, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fix := makeFixture([]string{"n1", "n2"})
				eng := startEngine(t, Options{SelfNodeID: tc.self, State: fix.state, Store: newMemStore(), Sender: newFakeSender(nil)})
				m := pendingMsg(fix, "empate", tc.self, time.Now().UTC(), fix.dest1ID)
				m.Deliveries[0].NextAt = model.FormatTime(time.Now().Add(time.Hour))
				plant(eng, m)
				resp := eng.HandleMsgLease(tc.from, MsgLeaseRequest{Items: []MsgLeaseItem{{ID: m.ID, Turn: 0}}})
				if (len(resp.Stale) == 1) != tc.wantStale {
					t.Fatalf("L1: respuesta %+v", resp)
				}
				if got := mustGet(t, eng, m.ID); got.Owner != tc.wantOwner {
					t.Fatalf("L1: dueño %s, se esperaba %s", got.Owner, tc.wantOwner)
				}
			})
		})
	}
}

// --- Casos relacionados encontrados al revisar los catorce puntos ---

// L13, L6: un reintento manual hecho mientras el mensaje se cede no se pierde, acepte o no
// el otro nodo con el mismo número de turno.
func TestQA2_RetryDuringHandoffSurvives_L13(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nodes := []string{"n1", "n2"}
		fix := makeFixture(nodes)
		net := newSimNet(nodes)
		net.delay = 900 * time.Millisecond
		// El destino reintentado falla dos veces más: sigue pendiente cuando los nodos se
		// cuentan lo que saben.
		var tries atomic.Int64
		flaky := func(ctx context.Context, req channel.Request) error {
			if req.Destination.Name == "TG1" && tries.Add(1) <= 2 {
				return &channel.SendError{Kind: channel.ErrorTemporary, Message: "503"}
			}
			return nil
		}
		sent := map[string]*fakeSender{"n1": newFakeSender(flaky), "n2": newFakeSender(flaky)}
		engines := map[string]*Engine{}
		for _, id := range nodes {
			engines[id] = startEngine(t, Options{SelfNodeID: id, State: fix.state, Store: newMemStore(), Peers: net.peersFor(id), Sender: sent[id]})
			net.register(id, engines[id])
		}
		m := pendingMsg(fix, "reintento-cesion", "n1", time.Now().UTC(), fix.dest1ID, fix.dest2ID)
		errText := "403"
		m.Deliveries[0].Status, m.Deliveries[0].LastError = model.DeliveryFailed, &errText
		m.Deliveries[1].NextAt = model.FormatTime(time.Now().Add(time.Minute))
		eng := engines["n1"]
		rec := plant(eng, m)
		synctest.Wait()
		eng.mu.Lock()
		rec.handoffQueued = true
		eng.markDirtyLocked(rec)
		eng.mu.Unlock()
		eng.signalLoop()
		synctest.Wait()
		if _, err := eng.RetryMessage(m.ID); err != nil {
			t.Fatalf("RetryMessage: %v", err)
		}
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		for _, id := range nodes {
			if got := mustGet(t, engines[id], m.ID); got.Status() != model.MessageSent {
				t.Fatalf("L13: en %s quedó %s (dueño %s, turno %d): %+v", id, got.Status(), got.Owner, got.Turn, got.Deliveries)
			}
		}
	})
}

// M5: lo que un nodo sabe de un mensaje de hace más de 24 horas no se aplica al nuevo con
// la misma clave en otro nodo, aunque msg_state, msg_lease y msg_done no lleven fecha.
func TestQA2_ReusedKeyAcrossNodesNotMixed_M5(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nodes := []string{"n1", "n2"}
		fix := makeFixture(nodes)
		net := newSimNet(nodes)
		block := make(chan struct{})
		defer close(block)
		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			select {
			case <-block:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		// n1 conserva en disco y en memoria el mensaje de ayer, enviado y con turno 4.
		old := withStatus(pendingMsg(fix, "clave", "n1", time.Now().UTC().Add(-24*time.Hour-time.Minute), fix.dest1ID), 4, model.DeliverySent, "")
		old.BodyHash = model.BodyHash("T", "ayer", "solo1")
		ms := newMemStore()
		ms.EnqueueMessage(old)
		e1 := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: ms, Peers: net.peersFor("n1"), Sender: sender})
		e2 := startEngine(t, Options{SelfNodeID: "n2", State: fix.state, Store: newMemStore(), Peers: net.peersFor("n2"), Sender: sender, AttemptTimeout: time.Hour})
		net.register("n1", e1)
		net.register("n2", e2)

		m := pendingMsg(fix, "clave", "n2", time.Now().UTC(), fix.dest1ID)
		net.cutLink("n1", "n2")
		plant(e2, m)
		synctest.Wait()
		net.healAll()
		// n1 contesta con lo que tiene en disco: no puede dar por enviado el de hoy.
		e2.syncStatesFromPeers(context.Background(), []string{"n1"}, []string{m.ID})
		if got := mustGet(t, e2, m.ID); got.Status() != model.MessagePending || got.Owner != "n2" || got.Turn != 0 {
			t.Fatalf("M5: el estado de ayer se aplicó al mensaje de hoy: %s, dueño %s, turno %d", got.Status(), got.Owner, got.Turn)
		}
		time.Sleep(20 * time.Second)
		synctest.Wait()
		if got := mustGet(t, e1, m.ID); got.CreatedAt != m.CreatedAt || got.Status() != model.MessagePending {
			t.Fatalf("M5: n1 debía tener la copia del mensaje de hoy: %+v", got)
		}
	})
}

// M5, L4: si el dueño reinició y solo recuerda el mensaje de ayer con esa clave, su
// msg_put no cuenta como copia y quien tiene el de hoy lo retoma.
func TestQA2_OlderWindowPutIsNotACopy_M5(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		sender := newFakeSender(nil)
		eng := startEngine(t, Options{SelfNodeID: "n2", State: fix.state, Store: newMemStore(), Peers: newSpyPeers([]string{"n1"}), Sender: sender})
		today := pendingMsg(fix, "clave", "n1", time.Now().UTC(), fix.dest1ID)
		if _, code := eng.HandleMsgPut("n1", MsgPutRequest{Message: today}); code != "" {
			t.Fatalf("copia de hoy: %q", code)
		}
		yesterday := pendingMsg(fix, "clave", "n1", time.Now().UTC().Add(-25*time.Hour), fix.dest1ID)
		if resp, code := eng.HandleMsgPut("n1", MsgPutRequest{Message: yesterday}); code != PeerErrStale || resp.Stored {
			t.Fatalf("M5: el de ayer no puede contar como copia: %+v %q", resp, code)
		}
		synctest.Wait()
		if got := mustGet(t, eng, today.ID); got.Owner != "n2" || got.Status() != model.MessageSent || sender.count() != 1 {
			t.Fatalf("M5: n2 debía retomar y enviar el de hoy: dueño %s, %s, envíos %d", got.Owner, got.Status(), sender.count())
		}
	})
}

// L2, L10: un nodo que ya conoce el resultado no se cuenta como copia y quien envía lo
// consulta antes de repetir el envío.
func TestQA2_PeerThatKnowsMoreStopsResend_L2(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nodes := []string{"n1", "n2"}
		fix := makeFixture(nodes)
		net := newSimNet(nodes)
		sender := newFakeSender(nil)
		e1 := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: net.peersFor("n1"), Sender: sender})
		e2 := startEngine(t, Options{SelfNodeID: "n2", State: fix.state, Store: newMemStore(), Peers: net.peersFor("n2"), Sender: newFakeSender(nil)})
		net.register("n1", e1)
		net.register("n2", e2)
		m := pendingMsg(fix, "ya-enviado", "n1", time.Now().UTC(), fix.dest1ID)
		plantSummary(e2, withStatus(m, 0, model.DeliverySent, ""))
		m.Deliveries[0].NextAt = model.FormatTime(time.Now().Add(time.Minute))
		plant(e1, m)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if got := mustGet(t, e1, m.ID); got.Status() != model.MessageSent || sender.count() != 0 {
			t.Fatalf("L10: n1 debía saber que ya se envió: %s, envíos repetidos %d", got.Status(), sender.count())
		}
	})
}

// L5: una copia que se quedó sin nadie que la relevara porque este nodo estaba
// deshabilitado se releva al volver a habilitarlo, sin esperar a otro suceso.
func TestQA2_ReenabledNodeFailsOver_L5_N16(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		sender := newFakeSender(nil)
		eng := startEngine(t, Options{SelfNodeID: "n2", State: fix.state, Store: newMemStore(), Peers: newSpyPeers(nil), Sender: sender})
		m := pendingMsg(fix, "vuelve", "n1", time.Now().UTC(), fix.dest1ID)
		if _, code := eng.HandleMsgPut("n1", MsgPutRequest{Message: m}); code != "" {
			t.Fatalf("copia: %q", code)
		}
		setNodeEnabled(t, fix.state, "n2", false)
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		if sender.count() != 0 {
			t.Fatal("N16: un nodo deshabilitado no releva")
		}
		setNodeEnabled(t, fix.state, "n2", true)
		synctest.Wait()
		if sender.count() != 1 {
			t.Fatalf("L5: al volver a habilitarse debía relevar; envíos %d", sender.count())
		}
	})
}

// L9: lo que se supo por otro nodo mientras se cedía no iba en el mensaje cedido, así que
// se le cuenta a quien lo aceptó antes de que lo repita.
func TestQA2_ResultLearnedDuringHandoffIsForwarded_L9(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2", "n3"})
		setNodeEnabled(t, fix.state, "n1", false)
		spy := newSpyPeers([]string{"n2", "n3"})
		spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
			if req.Message.Turn == 0 {
				return MsgPutResponse{}, errors.New("sin conexión") // el aviso directo se pierde
			}
			time.Sleep(2 * time.Second)
			return MsgPutResponse{Stored: true}, nil
		}
		var mu sync.Mutex
		told := map[string]int{}
		spy.onDone = func(ctx context.Context, target string, req MsgDoneRequest) (MsgDoneResponse, error) {
			mu.Lock()
			defer mu.Unlock()
			told[target] = max(told[target], countSent(req.Deliveries))
			return MsgDoneResponse{}, nil
		}
		eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: spy, Sender: newFakeSender(nil)})
		m := pendingMsg(fix, "aprendido", "n1", time.Now().UTC(), fix.dest1ID, fix.dest2ID)
		plant(eng, m)
		time.Sleep(time.Second)
		done := withStatus(m, 0, model.DeliverySent, "")
		eng.HandleMsgDone("n3", MsgDoneRequest{ID: m.ID, Deliveries: done.Deliveries[:1]})
		time.Sleep(5 * time.Second)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if got := mustGet(t, eng, m.ID); got.Owner != "n2" || told["n2"] != 1 {
			t.Fatalf("L9: dueño %s; avisos %v", got.Owner, told)
		}
	})
}

// N16: que nadie aceptara una vez no es para siempre. Al volver a deshabilitarse con otro
// nodo disponible, el mensaje se cede.
func TestQA2_DisabledAgainOffersAgain_N16(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		setNodeEnabled(t, fix.state, "n1", false)
		spy := newSpyPeers([]string{"n2"})
		var accepts atomic.Bool
		spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
			if !accepts.Load() {
				return MsgPutResponse{}, &PeerError{Code: PeerErrFull}
			}
			return MsgPutResponse{Stored: true}, nil
		}
		sender := newFakeSender(nil)
		eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: spy, Sender: sender})
		m := pendingMsg(fix, "otra-vez", "n1", time.Now().UTC(), fix.dest1ID)
		m.Deliveries[0].NextAt = model.FormatTime(time.Now().Add(time.Hour))
		plant(eng, m)
		time.Sleep(time.Minute)
		if got := mustGet(t, eng, m.ID); got.Owner != "n1" {
			t.Fatalf("N16: nadie lo aceptó y figura de %s", got.Owner)
		}
		setNodeEnabled(t, fix.state, "n1", true)
		accepts.Store(true)
		time.Sleep(time.Minute)
		setNodeEnabled(t, fix.state, "n1", false)
		time.Sleep(time.Second)
		synctest.Wait()
		if got := mustGet(t, eng, m.ID); got.Owner != "n2" || got.Turn != 1 || sender.count() != 0 {
			t.Fatalf("N16: dueño %s, turno %d, envíos %d", got.Owner, got.Turn, sender.count())
		}
	})
}

// L4: lo que el otro nodo dice no conocer se le vuelve a copiar aunque ya lo confirmara.
func TestQA2_UnknownInLeaseIsCopiedAgain_L4(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		spy := newSpyPeers([]string{"n2"})
		var known atomic.Bool
		var copies atomic.Int64
		spy.onPut = func(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
			copies.Add(1)
			known.Store(true)
			return MsgPutResponse{Stored: true}, nil
		}
		spy.onLease = func(ctx context.Context, target string, req MsgLeaseRequest) (MsgLeaseResponse, error) {
			var resp MsgLeaseResponse
			if !known.Load() {
				for _, it := range req.Items {
					resp.Unknown = append(resp.Unknown, it.ID)
				}
			}
			return resp, nil
		}
		eng := startEngine(t, Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Peers: spy, Sender: newFakeSender(nil)})
		m := pendingMsg(fix, "olvidado", "n1", time.Now().UTC(), fix.dest1ID)
		m.Deliveries[0].NextAt = model.FormatTime(time.Now().Add(time.Hour))
		plant(eng, m)
		time.Sleep(25 * time.Second)
		synctest.Wait()
		if n := copies.Load(); n != 1 {
			t.Fatalf("L2: una copia confirmada no se repite; copias %d", n)
		}
		known.Store(false) // n2 se reinicia y pierde lo que tenía en memoria
		time.Sleep(11 * time.Second)
		synctest.Wait()
		if n := copies.Load(); n != 2 {
			t.Fatalf("L4: debía copiarlo otra vez; copias %d", n)
		}
	})
}

// L4 y L10: un estado pendiente suelto no trae el mensaje entero, así que sigue siendo del
// turno anterior hasta que llegue el msg_put. Los terminados sí toman su turno.
func TestQA2_LoosePendingKeepsItsTurn_L4_L10(t *testing.T) {
	local := []model.Delivery{
		{DestinationID: "a", Status: model.DeliveryPending, TriedBy: []string{}},
		{DestinationID: "b", Status: model.DeliveryPending, TriedBy: []string{}},
	}
	incoming := []model.Delivery{
		{DestinationID: "a", Status: model.DeliveryPending, Attempts: 2, TriedBy: []string{"n2"}},
		{DestinationID: "b", Status: model.DeliveryFailed, Attempts: 1, TriedBy: []string{"n2"}},
	}
	loose, _ := mergeDeliveries(local, incoming, 3, false)
	if loose[0].Turn != 0 || loose[1].Turn != 3 || loose[1].Status != model.DeliveryFailed {
		t.Fatalf("estados sueltos: %+v", loose)
	}
	full, _ := mergeDeliveries(local, incoming, 3, true)
	if full[0].Turn != 3 || full[0].Attempts != 2 || full[1].Turn != 3 {
		t.Fatalf("mensaje entero: %+v", full)
	}
}

type failingLoadStore struct {
	*memStore
	pendingErr, keysErr error
}

func (s *failingLoadStore) LoadPendingMessages() ([]model.Message, error) {
	if s.pendingErr != nil {
		return nil, s.pendingErr
	}
	return s.memStore.LoadPendingMessages()
}

func (s *failingLoadStore) LoadRecentMessageKeys(since time.Time) ([]store.MessageKeySummary, error) {
	if s.keysErr != nil {
		return nil, s.keysErr
	}
	return s.memStore.LoadRecentMessageKeys(since)
}

// L11: sin los pendientes o sin las claves de 24 horas, el nodo repetiría o perdería
// mensajes, así que no arranca. Cuando el disco responde, se puede volver a intentar.
func TestQA2_StartFailsWithoutStoredMessages_L11(t *testing.T) {
	broken := errors.New("disco ilegible")
	for name, ms := range map[string]*failingLoadStore{
		"pendientes": {memStore: newMemStore(), pendingErr: broken},
		"claves":     {memStore: newMemStore(), keysErr: broken},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fix := makeFixture([]string{"n1"})
				ms.EnqueueMessage(pendingMsg(fix, "guardado", "n1", time.Now().UTC(), fix.dest1ID))
				sender := newFakeSender(nil)
				eng := New(Options{SelfNodeID: "n1", State: fix.state, Store: ms, Sender: sender})
				defer func() { _ = eng.Shutdown(context.Background()) }()
				if err := eng.Start(context.Background()); !errors.Is(err, broken) {
					t.Fatalf("Start devolvió %v", err)
				}
				synctest.Wait()
				if sender.count() != 0 {
					t.Fatal("un motor que no arrancó no envía")
				}
				ms.pendingErr, ms.keysErr = nil, nil
				if err := eng.Start(context.Background()); err != nil {
					t.Fatalf("segundo intento: %v", err)
				}
				synctest.Wait()
				if sender.count() != 1 {
					t.Fatalf("envíos tras arrancar: %d", sender.count())
				}
			})
		})
	}
}
