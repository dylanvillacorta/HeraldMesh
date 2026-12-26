package app

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
)

func (n *testNode) peers() *peers {
	rt := n.app.Runtime()
	return &peers{self: rt.NodeID, state: rt.State, cluster: rt.Cluster}
}

func (n *testNode) setEnabled(nodeID string, enabled bool) {
	n.t.Helper()
	nv, ok := n.app.Runtime().State.Snapshot().NodeByID(nodeID)
	if !ok {
		n.t.Fatalf("falta el nodo %s", nodeID)
	}
	nv.Data.Enabled = enabled
	n.put(model.KindNode, nodeID, nv.Data)
}

// contratos.md 3.3: cada rechazo de msg_put llega al motor del emisor con su tipo, en los dos sentidos.
func TestPeerErrorsEndToEnd(t *testing.T) {
	t.Parallel()
	nodes := newCluster(t, 2, func(o *Options) {
		o.Delivery.MaxCopies = 1
		o.Delivery.FailoverStep = time.Hour
	})
	for _, dir := range [][2]*testNode{{nodes[0], nodes[1]}, {nodes[1], nodes[0]}} {
		from, to := dir[0], dir[1]
		fromID, toID := from.id(), to.id()
		t.Run(fromID+" a "+toID, func(t *testing.T) {
			p := from.peers()
			put := func(m model.Message) (delivery.MsgPutResponse, error) {
				return p.SendMsgPut(context.Background(), toID, delivery.MsgPutRequest{Message: m})
			}
			wantCode := func(what string, err error, code string) {
				t.Helper()
				if !delivery.IsPeerError(err, code) {
					t.Errorf("%s: %v, se esperaba %q", what, err, code)
				}
			}

			msg := sampleMessage(fromID)
			msg.Turn = 3
			resp, err := put(msg)
			if err != nil || !resp.Stored {
				t.Fatalf("copia válida: %+v, %v", resp, err)
			}

			other := msg.Clone()
			other.Message, other.BodyHash = "otro", model.BodyHash("T", "otro", "")
			_, err = put(other)
			wantCode("otro contenido", err, delivery.PeerErrConflict)

			old := msg.Clone()
			old.Turn = 1
			_, err = put(old)
			wantCode("turno menor", err, delivery.PeerErrStale)

			_, err = put(sampleMessage(fromID))
			wantCode("segunda copia con sitio para una", err, delivery.PeerErrFull)

			to.setEnabled(toID, false)
			_, err = put(sampleMessage(fromID))
			wantCode("nodo deshabilitado", err, delivery.PeerErrDisabled)
			to.setEnabled(toID, true)

			// msg_state y msg_lease cruzan con todos sus campos.
			st, err := p.SendMsgState(context.Background(), toID, delivery.MsgStateRequest{IDs: []string{msg.ID, "inexistente"}})
			if err != nil || len(st.Messages) != 1 || st.Messages[0].ID != msg.ID || st.Messages[0].Turn != 3 ||
				st.Messages[0].Owner != fromID || len(st.Messages[0].Deliveries) != 1 {
				t.Errorf("msg_state: %+v, %v", st, err)
			}
			lease, err := p.SendMsgLease(context.Background(), toID, delivery.MsgLeaseRequest{Items: []delivery.MsgLeaseItem{
				{ID: "inexistente", Turn: 0}, {ID: msg.ID, Turn: 1},
			}})
			if err != nil || !reflect.DeepEqual(lease.Unknown, []string{"inexistente"}) {
				t.Errorf("msg_lease: %+v, %v", lease, err)
			}
			if len(lease.Stale) != 1 || lease.Stale[0] != (delivery.MsgLeaseStale{ID: msg.ID, Turn: 3, Owner: fromID}) {
				t.Errorf("stale: %+v", lease.Stale)
			}

			// msg_done libera la copia y deja sitio para otra.
			done := msg.Clone().Deliveries
			done[0].Status = model.DeliverySent
			if _, err := p.SendMsgDone(context.Background(), toID, delivery.MsgDoneRequest{ID: msg.ID, Turn: 3, Deliveries: done}); err != nil {
				t.Fatalf("msg_done: %v", err)
			}
			next := sampleMessage(fromID)
			if _, err := put(next); err != nil {
				t.Errorf("copia tras msg_done: %v", err)
			}
			done[0].DestinationID = next.Deliveries[0].DestinationID
			_, _ = p.SendMsgDone(context.Background(), toID, delivery.MsgDoneRequest{ID: next.ID, Turn: 0, Deliveries: done})
		})
	}
}

// El motor receptor sabe qué nodo le cede un mensaje: cuenta su copia sin tener que preguntarle.
func TestSenderNodeReachesEngine(t *testing.T) {
	t.Parallel()
	nodes := newCluster(t, 2, func(o *Options) { o.Delivery.FailoverStep = time.Hour })
	c := nodes[0].configure()
	nodes[1].waitConfig(c)
	for _, dir := range [][2]*testNode{{nodes[0], nodes[1]}, {nodes[1], nodes[0]}} {
		from, to := dir[0], dir[1]
		to.sender.setRespond(failTemporary)
		to.net.down.Store(true) // no puede confirmar la copia por sí mismo

		key, text := unique("k"), unique("cedido")
		m := sampleMessage(to.id())
		m.ID, m.TokenID, m.IdempotencyKey = model.MessageID(c.tokenID, key), c.tokenID, key
		m.Title, m.Message, m.BodyHash = "titulo-de-prueba", text, model.BodyHash("titulo-de-prueba", text, "")
		m.Turn = 1
		m.Deliveries[0].DestinationID = c.destinationID
		if _, err := from.peers().SendMsgPut(context.Background(), to.id(), delivery.MsgPutRequest{Message: m}); err != nil {
			t.Fatalf("ceder a %s: %v", to.id(), err)
		}
		wantStatus(t, to.notify(c.secret, key, text), 202, "accepted")
		to.net.down.Store(false)
		to.sender.setRespond(nil)
	}
}

// La lista de pares sale solo de la instantánea: el motor la pide con su candado tomado.
func TestEnabledPeersReadsOnlySnapshot(t *testing.T) {
	st := state.New("beta", nil, nil, time.Now)
	url := func(s string) *string { return &s }
	add := func(id string, u *string, enabled, deleted bool) {
		t.Helper()
		if _, err := st.PutLocal(model.KindNode, id, model.NodeData{URL: u, Enabled: enabled}, deleted); err != nil {
			t.Fatal(err)
		}
	}
	add("alfa", url("https://a.example"), true, false)
	add("beta", url("https://b.example"), true, false)
	add("delta", url("https://d.example"), false, false)
	add("gamma", url("https://g.example"), true, false)
	add("omega", nil, true, false)
	add("zeta", url("https://z.example"), true, true)

	// Sin clúster ni motor: si la función usara algo más que la instantánea, fallaría.
	p := &peers{self: "beta", state: st}
	if got := p.EnabledPeers("beta"); !reflect.DeepEqual(got, []string{"gamma", "alfa"}) {
		t.Errorf("pares = %v", got)
	}
	// N16: deshabilitado, todavía puede ceder a los demás.
	add("beta", url("https://b.example"), false, false)
	if got := p.EnabledPeers("beta"); len(got) != 2 {
		t.Errorf("pares de un nodo deshabilitado = %v", got)
	}
	// N15: retirado, nadie acepta lo que envíe.
	add("beta", url("https://b.example"), true, true)
	if got := p.EnabledPeers("beta"); len(got) != 0 {
		t.Errorf("pares de un nodo retirado = %v", got)
	}
}
