package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
)

// clusterSim son tres nodos con su propia configuración, su propio disco y una red con
// latencia entre 50 y 900 ms en la que se cortan enlaces a mitad de una petición.
type clusterSim struct {
	t   *testing.T
	fix testFixture

	mu        sync.Mutex
	rng       *rand.Rand
	nodes     map[string]*simNode
	cut       map[[2]string]bool
	fails     map[string]bool // clave+destino que falla de forma definitiva hasta un reintento
	delivered map[string]int  // ID+destino -> veces
	config    map[string]model.Record
	calm      bool // sin fallos temporales de los canales
}

type simNode struct {
	id     string
	state  *state.State
	store  *memStore
	engine *Engine
	down   bool
}

func newClusterSim(t *testing.T, seed int64, ids ...string) *clusterSim {
	c := &clusterSim{
		t: t, fix: makeFixture(ids), rng: rand.New(rand.NewSource(seed)),
		nodes: map[string]*simNode{}, cut: map[[2]string]bool{},
		fails: map[string]bool{}, delivered: map[string]int{}, config: map[string]model.Record{},
	}
	for _, id := range ids {
		st := state.New(id, nil, nil, time.Now)
		if _, _, _, err := st.ApplyRemote(c.fix.state.Snapshot().AllRecords()); err != nil {
			t.Fatalf("configurar %s: %v", id, err)
		}
		c.nodes[id] = &simNode{id: id, state: st, store: newMemStore()}
	}
	for _, id := range ids {
		c.start(id)
	}
	return c
}

func (c *clusterSim) start(id string) {
	n := c.nodes[id]
	eng := New(Options{SelfNodeID: id, State: n.state, Store: n.store, Peers: &simLink{c: c, self: id}, Sender: c.sender()})
	c.mu.Lock()
	n.engine = eng
	n.down = false
	c.mu.Unlock()
	if err := eng.Start(context.Background()); err != nil {
		c.t.Fatalf("arrancar %s: %v", id, err)
	}
}

func (c *clusterSim) intn(n int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rng.Intn(n)
}

func (c *clusterSim) latency() time.Duration {
	return time.Duration(50+c.intn(851)) * time.Millisecond
}

func (c *clusterSim) setLink(a, b string, cut bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cut[[2]string{a, b}] = cut
	c.cut[[2]string{b, a}] = cut
}

func (c *clusterSim) reachable(from, to string) (*Engine, *state.State, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	a, b := c.nodes[from], c.nodes[to]
	return b.engine, b.state, !c.cut[[2]string{from, to}] && !a.down && !b.down
}

// sender devuelve un canal que tarda como la red. Los dos destinos de un mensaje
// terminan casi a la vez.
func (c *clusterSim) sender() channel.Sender {
	return newFakeSender(func(ctx context.Context, req channel.Request) error {
		select {
		case <-time.After(c.latency()):
		case <-ctx.Done():
			return ctx.Err()
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		key := req.MessageID + req.Destination.Name
		if c.fails[key] {
			return &channel.SendError{Kind: channel.ErrorPermanent, Message: "403"}
		}
		if !c.calm && c.rng.Intn(100) < 25 {
			return &channel.SendError{Kind: channel.ErrorTemporary, Message: "503"}
		}
		c.delivered[key]++
		return nil
	})
}

// changeNode cambia un nodo en origin y lo reparte al resto en cuanto tienen enlace. El
// cambio parte del último conocido, para que no compitan dos versiones.
func (c *clusterSim) changeNode(origin, target string, deleted, enabled bool) {
	st := c.nodes[origin].state
	if last, ok := c.config[target]; ok {
		if _, _, _, err := st.ApplyRemote([]model.Record{last}); err != nil {
			c.t.Fatalf("poner al día a %s: %v", origin, err)
		}
	}
	applyNode(c.t, st, target, deleted, func(d *model.NodeData) { d.Enabled = enabled })
	rec, _ := st.Snapshot().Record(model.KindNode, target)
	c.config[target] = rec
	for id := range c.nodes {
		if id == origin {
			continue
		}
		go func() {
			for {
				time.Sleep(c.latency())
				if _, peerState, ok := c.reachable(origin, id); ok {
					if _, _, _, err := peerState.ApplyRemote([]model.Record{rec}); err != nil {
						c.t.Errorf("repartir configuración a %s: %v", id, err)
					}
					return
				}
			}
		}()
	}
}

// simLink es la conexión de un nodo con los demás. Cada mensaje pasa por JSON, como en
// /sync, para que nada que no viaje en el contrato llegue al otro lado.
type simLink struct {
	c    *clusterSim
	self string
}

func (l *simLink) EnabledPeers(from string) []string {
	var out []string
	for _, nv := range l.c.nodes[l.self].state.Snapshot().EnabledNodes() {
		if nv.Record.ID != from {
			out = append(out, nv.Record.ID)
		}
	}
	return out
}

var errSimLink = errors.New("sin conexión")

func simCall[Req, Resp any](ctx context.Context, l *simLink, target string, req Req, handle func(*Engine, Req) (Resp, error)) (Resp, error) {
	var zero, out Resp
	wait := func() error {
		select {
		case <-time.After(l.c.latency() / 2):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := wait(); err != nil {
		return zero, err
	}
	eng, st, ok := l.c.reachable(l.self, target)
	if _, known := st.Snapshot().NodeByID(l.self); !ok || !known {
		return zero, errSimLink
	}
	var in Req
	if err := roundTrip(req, &in); err != nil {
		return zero, err
	}
	resp, err := handle(eng, in)
	if waitErr := wait(); waitErr != nil {
		return zero, waitErr
	}
	// La petición llegó, pero la respuesta puede perderse.
	if _, _, ok := l.c.reachable(l.self, target); !ok {
		return zero, errSimLink
	}
	if err != nil {
		return zero, err
	}
	return out, roundTrip(resp, &out)
}

func roundTrip(in, out any) error {
	raw, err := json.Marshal(in)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

func (l *simLink) SendMsgPut(ctx context.Context, target string, req MsgPutRequest) (MsgPutResponse, error) {
	if m := req.Message; m.Message == "" {
		l.c.t.Errorf("M14: %s envió a %s el mensaje %s sin contenido", l.self, target, m.ID)
	}
	return simCall(ctx, l, target, req, func(e *Engine, in MsgPutRequest) (MsgPutResponse, error) {
		resp, code := e.HandleMsgPut(l.self, in)
		if code != "" {
			return resp, &PeerError{Code: code}
		}
		return resp, nil
	})
}

func (l *simLink) SendMsgLease(ctx context.Context, target string, req MsgLeaseRequest) (MsgLeaseResponse, error) {
	return simCall(ctx, l, target, req, func(e *Engine, in MsgLeaseRequest) (MsgLeaseResponse, error) {
		return e.HandleMsgLease(l.self, in), nil
	})
}

func (l *simLink) SendMsgDone(ctx context.Context, target string, req MsgDoneRequest) (MsgDoneResponse, error) {
	return simCall(ctx, l, target, req, func(e *Engine, in MsgDoneRequest) (MsgDoneResponse, error) {
		return e.HandleMsgDone(l.self, in), nil
	})
}

func (l *simLink) SendMsgState(ctx context.Context, target string, req MsgStateRequest) (MsgStateResponse, error) {
	return simCall(ctx, l, target, req, func(e *Engine, in MsgStateRequest) (MsgStateResponse, error) {
		return e.HandleMsgState(l.self, in), nil
	})
}

// willSend informa si el motor, ahora en reposo, tiene en marcha o programado lo que
// falta para que un mensaje pendiente suyo termine.
func (e *Engine) willSend(id string, now time.Time) (pending, planned bool, detail string) {
	enabled, retired := e.isEnabled(), e.isRetired()
	snap := e.state.Snapshot()
	e.mu.Lock()
	defer e.mu.Unlock()
	rec, ok := e.msgs[id]
	if !ok || rec.msg.Status() != model.MessagePending {
		return false, false, ""
	}
	detail = fmt.Sprintf("%s: dueño %s turno %d habilitado=%v resumen=%v activo=%v próximo=%v enVuelo=%v cesión=%v/%v relevo=%v",
		e.self, rec.msg.Owner, rec.msg.Turn, enabled, rec.summary, rec.active, rec.nextWake.Sub(now), rec.inFlight, rec.handoffQueued, rec.handoffActive, rec.failoverActive)
	if rec.summary || !rec.active {
		return true, false, detail
	}
	if rec.msg.Owner != e.self {
		at, canTake := e.failoverAtLocked(rec, snap)
		return true, enabled && canTake && (rec.failoverActive || (!rec.nextWake.IsZero() && !rec.nextWake.After(at))), detail
	}
	if rec.handoffActive {
		return true, true, detail
	}
	if !enabled && !retired && !rec.disabledFallback {
		// Cede en cuanto terminen los envíos en curso.
		return true, rec.hasAnyInFlight(), detail
	}
	for _, d := range rec.msg.Deliveries {
		if d.Status != model.DeliveryPending || rec.inFlight[d.DestinationID] {
			continue
		}
		if rec.handoffQueued && rec.hasAnyInFlight() {
			continue
		}
		next, err := model.ParseTime(d.NextAt)
		if err != nil || rec.nextWake.IsZero() || rec.nextWake.After(next) {
			return true, false, detail + fmt.Sprintf(" destino %s sin programar (próximo intento en %v)", d.DestinationID, next.Sub(now))
		}
	}
	return true, true, detail
}

// checkNobodyForgotten comprueba, con todo en reposo, que cada mensaje pendiente en algún
// nodo tiene quien lo vaya a enviar o ya terminó en otro.
func (c *clusterSim) checkNobodyForgotten(ids []string) {
	c.t.Helper()
	now := time.Now().UTC()
	for _, id := range ids {
		var pendingIn, disk []string
		covered := false
		for _, n := range c.nodes {
			if n.down {
				// Se reinicia con lo que tenga en disco (L11): lo termina o cuenta cómo terminó.
				if m, ok, _ := n.store.GetMessage(id); ok {
					covered = true
					disk = append(disk, fmt.Sprintf("%s caído, en disco: %s, dueño %s, turno %d", n.id, m.Status(), m.Owner, m.Turn))
				}
				continue
			}
			pending, planned, detail := n.engine.willSend(id, now)
			if pending {
				pendingIn = append(pendingIn, detail)
				// Un dueño siempre responde de lo suyo, sin apoyarse en otro nodo.
				if m, _, _ := n.engine.GetMessage(id); !planned && m.Owner == n.id {
					c.t.Fatalf("el dueño no tiene plan para %s: %s", id, detail)
				}
				covered = covered || planned
			} else if m, ok, _ := n.engine.GetMessage(id); ok && m.Status() != model.MessagePending {
				covered = true
			}
		}
		if len(pendingIn) > 0 && !covered {
			for _, n := range c.nodes {
				m, ok, _ := n.engine.GetMessage(id)
				disk = append(disk, fmt.Sprintf("%s: caído=%v habilitado=%v retirado=%v existe=%v estado=%s dueño=%s turno=%d", n.id, n.down, n.engine.isEnabled(), n.engine.isRetired(), ok, m.Status(), m.Owner, m.Turn))
			}
			c.t.Fatalf("nadie va a enviar %s:\n%s", id, strings.Join(append(pendingIn, disk...), "\n"))
		}
	}
}

// Simulación ampliada: rutas de dos destinos que terminan casi a la vez, retiro y
// deshabilitación de nodos con mensajes pendientes, reinicios, reintentos manuales con el
// enlace cortado y latencias de 50 a 900 ms. En cada paso, ningún nodo tiene un mensaje
// pendiente que nadie vaya a enviar.
func TestThreeNodeSimulation_NodesLeaveAndRetry(t *testing.T) {
	for seed := range int64(25) {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			runClusterSim(t, seed)
		})
	}
}

func runClusterSim(t *testing.T, seed int64) {
	synctest.Test(t, func(t *testing.T) {
		c := newClusterSim(t, seed, "n1", "n2", "n3")
		defer func() {
			for _, n := range c.nodes {
				n.engine.cancel() // si algo falla, que la burbuja pueda terminar
			}
		}()
		var ids []string
		guaranteed := map[string]bool{} // respondidos con 200 o 202
		retried := map[string]bool{}
		disabled, retired := "", ""
		retireAt := 60 + c.intn(60)
		var accepts sync.WaitGroup
		var resMu sync.Mutex

		usable := func() string {
			for {
				id := fmt.Sprintf("n%d", 1+c.intn(3))
				if n := c.nodes[id]; id != disabled && id != retired && !n.down {
					return id
				}
			}
		}

		for step := range 160 {
			switch r := c.intn(100); {
			case r < 45 && step < 110:
				node, key := usable(), fmt.Sprintf("sim-%d-%d", seed, step)
				id := model.MessageID(c.fix.tokenID, key)
				ids = append(ids, id)
				c.mu.Lock()
				for _, dest := range []string{"TG1", "TG2"} {
					c.fails[id+dest] = c.rng.Intn(100) < 15
				}
				c.mu.Unlock()
				eng := c.nodes[node].engine
				accepts.Add(1)
				go func() {
					defer accepts.Done()
					res := eng.AcceptAndWait(context.Background(), AcceptInput{TokenID: c.fix.tokenID, IdempotencyKey: key, Title: "Sim", Message: "msg"})
					resMu.Lock()
					defer resMu.Unlock()
					if res.HTTPStatus == 200 || res.HTTPStatus == 202 {
						guaranteed[res.ID] = true
					}
				}()
			case r < 55:
				a, b := 1+c.intn(3), 1+c.intn(3)
				if a != b {
					c.setLink(fmt.Sprintf("n%d", a), fmt.Sprintf("n%d", b), c.intn(2) == 0)
				}
			case r < 70:
				// Reintento manual en un nodo aislado de los demás.
				node := usable()
				for _, id := range ids {
					m, ok, _ := c.nodes[node].engine.GetMessage(id)
					if !ok || m.Status() == model.MessagePending || m.Status() == model.MessageSent {
						continue
					}
					for other := range c.nodes {
						if other != node {
							c.setLink(node, other, c.intn(3) > 0)
						}
					}
					c.mu.Lock()
					c.fails[id+"TG1"], c.fails[id+"TG2"] = false, false
					c.mu.Unlock()
					if _, err := c.nodes[node].engine.RetryMessage(id); err != nil && !errors.Is(err, ErrNothingToRetry) {
						t.Fatalf("reintento de %s en %s: %v", id, node, err)
					}
					retried[id] = true
					break
				}
			case r < 78 && disabled == "" && (retired == "" || c.intn(2) == 0):
				target := usable()
				disabled = target
				c.changeNode(usable(), target, false, false)
			case r < 86 && disabled != "":
				c.changeNode(usable(), disabled, false, true)
				disabled = ""
			case r < 90 && step < 140:
				// Caída sin apagado ordenado y vuelta con lo que haya en disco.
				id := usable()
				other := false
				for _, n := range c.nodes {
					other = other || n.down
				}
				if other || (disabled != "" && retired != "") {
					break
				}
				n := c.nodes[id]
				c.mu.Lock()
				n.down = true
				c.mu.Unlock()
				n.engine.cancel()
				time.Sleep(time.Duration(1+c.intn(50)) * time.Second)
				synctest.Wait()
				c.checkNobodyForgotten(ids)
				c.start(id)
			}
			if step == retireAt && retired == "" {
				if target := usable(); target != disabled {
					origin := usable()
					retired = target
					c.changeNode(origin, target, true, true)
				}
			}
			time.Sleep(c.latency())
			synctest.Wait()
			c.checkNobodyForgotten(ids)
		}
		accepts.Wait()

		// Vuelve la calma: todo se termina sin más ayuda.
		c.mu.Lock()
		clear(c.cut)
		c.calm = true
		c.mu.Unlock()
		if disabled != "" {
			c.changeNode(usable(), disabled, false, true)
			disabled = ""
		}
		for range 80 {
			time.Sleep(15 * time.Second)
			synctest.Wait()
			c.checkNobodyForgotten(ids)
		}

		staleRetries, lostRetries, duplicates := 0, 0, 0
		for _, id := range ids {
			var ref model.MessageStatus
			for nodeID, n := range c.nodes {
				m, ok, _ := n.engine.GetMessage(id)
				if !ok {
					continue
				}
				if nodeID == retired && m.Owner != nodeID {
					continue // termina los suyos (N15), pero nadie le cuenta ya los ajenos
				}
				if m.Status() == model.MessagePending {
					_, _, detail := n.engine.willSend(id, time.Now().UTC())
					t.Fatalf("%s sigue pendiente: %s", id, detail)
				}
				if nodeID == retired {
					continue
				}
				if ref == "" {
					ref = m.Status()
				} else if ref != m.Status() {
					// El resultado de un reintento puede no llegar a todos si quien lo hizo
					// se cayó, se retiró o el otro estaba deshabilitado (L9, N16): los demás
					// conservan su resultado anterior, ya terminado.
					if !retried[id] {
						t.Fatalf("%s: los nodos no coinciden (%s y %s en %s)", id, ref, m.Status(), nodeID)
					}
					staleRetries++
				}
			}
			for _, dest := range []string{"TG1", "TG2"} {
				times, rejected := c.delivered[id+dest], c.fails[id+dest]
				if times == 0 && guaranteed[id] && !rejected && !retried[id] {
					t.Fatalf("%s se aceptó y no llegó a %s (estado %s)", id, dest, ref)
				}
				if times == 0 && retried[id] {
					lostRetries++
				}
				duplicates += max(0, times-1)
			}
		}
		for id, n := range c.nodes {
			n.engine.mu.Lock()
			owned, copies := n.engine.ownedBytes, n.engine.copyBytes
			n.engine.mu.Unlock()
			if id != retired && (owned != 0 || copies != 0) {
				t.Fatalf("M14: %s conserva %d+%d bytes de contenido sin nada pendiente", id, owned, copies)
			}
			before := n.engine.steps.Load()
			time.Sleep(10 * time.Minute)
			// Un nodo retirado puede conservar copias ajenas y las revisa cada 10 segundos.
			limit := int64(5)
			if id == retired {
				limit = 65
			}
			if got := n.engine.steps.Load() - before; got > limit {
				t.Fatalf("%s da %d pasadas en 10 minutos sin nada que hacer", id, got)
			}
		}
		t.Logf("semilla %d: %d mensajes, %d garantizados, %d reintentados, %d reintentos sin envío, %d reintentos que no conoce algún nodo, %d duplicados, retirado %q",
			seed, len(ids), len(guaranteed), len(retried), lostRetries, staleRetries, duplicates, retired)
		for _, n := range c.nodes {
			_ = n.engine.Shutdown(context.Background())
		}
	})
}
