package cluster

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func mustInvite(t *testing.T, from, to *testNode, rejoin bool) string {
	t.Helper()
	inv, err := from.cl.CreateInvite(to.id, to.url, rejoin)
	if err != nil {
		t.Fatal(err)
	}
	return inv.Code
}

func joinWith(net *simNetwork, n *testNode, code string) (JoinClientResult, error) {
	return PerformJoin(context.Background(), net.clientFor(n.id), n.clock.Now, code, n.pub)
}

// wantNoInvite comprueba que no queda ninguna invitación para id, ni en memoria ni en SQLite.
func wantNoInvite(t *testing.T, n *testNode, id string) {
	t.Helper()
	n.cl.mu.RLock()
	for _, entry := range n.cl.inviteSecrets {
		if entry.nodeID == id {
			t.Errorf("%s conserva en memoria una invitación para %s", n.id, id)
		}
	}
	n.cl.mu.RUnlock()
	list, err := n.st.ListInvites()
	if err != nil {
		t.Fatal(err)
	}
	for _, inv := range list {
		if inv.NodeID == id {
			t.Errorf("%s conserva en SQLite una invitación para %s", n.id, id)
		}
	}
}

func wantRetired(t *testing.T, n *testNode, id string) {
	t.Helper()
	if _, alive := n.cfg.Snapshot().NodeByID(id); alive {
		t.Errorf("%s vuelve a tener a %s como nodo activo", n.id, id)
	}
}

// N9: un código de readmisión anterior al retiro deja de valer en todos los nodos que conocen el
// borrado, llegue como llegue. Los códigos de otros nombres y los posteriores siguen valiendo.
func TestRemovalCancelsInvites_N9(t *testing.T) {
	t.Parallel()
	for name, removal := range map[string]func(t *testing.T, n1, n3 *testNode){
		"RemoveNode": func(t *testing.T, n1, _ *testNode) { mustRemove(t, n1, "n2") },
		"key_rotate": func(t *testing.T, n1, n3 *testNode) {
			mustRemove(t, n3, "n2")
			deadline := time.Now().Add(10 * time.Second)
			for epoch := uint64(0); epoch < 2; epoch, _, _ = n1.kr.Snapshot() {
				if time.Now().After(deadline) {
					t.Fatal("n1 no recibió key_rotate")
				}
				time.Sleep(5 * time.Millisecond)
			}
		},
		"sincronización": func(t *testing.T, n1, n3 *testNode) {
			deleteNodeRecord(t, n3, "n2")
			if err := n1.cl.SyncDigestPeer(context.Background(), "n3"); err != nil {
				t.Fatal(err)
			}
		},
		"Rejoin": func(t *testing.T, n1, n3 *testNode) {
			deleteNodeRecord(t, n3, "n2")
			if _, err := n1.cl.Rejoin(context.Background(), mustInvite(t, n3, n1, true)); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
			n1, n2, n3 := nodes[0], nodes[1], nodes[2]
			code := mustInvite(t, n1, n2, true)
			other, err := n1.cl.CreateInvite("n4", "https://n4", false)
			if err != nil {
				t.Fatal(err)
			}

			removal(t, n1, n3)

			wantNoInvite(t, n1, "n2")
			if _, err := joinWith(net, n2, code); !errors.Is(err, ErrJoinFailed) {
				t.Errorf("el nodo retirado usó un código anterior: %v", err)
			}
			wantRetired(t, n1, "n2")
			if _, err := joinWith(net, n2, other.Code); err != nil {
				t.Errorf("se anuló la invitación de otro nombre: %v", err)
			}

			res, err := joinWith(net, n2, mustInvite(t, n1, n2, false))
			if err != nil {
				t.Fatalf("una invitación posterior al retiro no vale: %v", err)
			}
			if epoch, _, _ := n1.kr.Snapshot(); res.Epoch != epoch {
				t.Errorf("época entregada %d, vigente %d", res.Epoch, epoch)
			}
		})
	}
}

func deleteNodeRecord(t *testing.T, n *testNode, id string) {
	t.Helper()
	nv, ok := n.cfg.Snapshot().NodeByID(id)
	if !ok {
		t.Fatalf("%s no conoce a %s", n.id, id)
	}
	if _, err := n.cfg.PutLocal(model.KindNode, id, nv.Data, true); err != nil {
		t.Fatal(err)
	}
}

// onceDuring ejecuta fn en paralelo la primera vez que n2 cambia en n con ese valor de borrado, y le
// deja tiempo para terminar antes de que siga quien hizo el cambio. Así el cruce no depende del azar.
func onceDuring(n *testNode, deleted bool, fn func()) (wait func()) {
	var once sync.Once
	done := make(chan struct{})
	n.cfg.Subscribe(func(changed []model.Record) {
		for _, r := range changed {
			if r.Kind != model.KindNode || r.ID != "n2" || r.Deleted != deleted {
				continue
			}
			once.Do(func() {
				go func() {
					defer close(done)
					fn()
				}()
				select {
				case <-done:
				case <-time.After(300 * time.Millisecond):
				}
			})
		}
	})
	return func() { <-done }
}

// N9: si el retiro llega con un join a medias, el retirado no recibe la clave nueva ni queda activo.
func TestRemovalDuringJoin_N9(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]
	code := mustInvite(t, n1, n2, true)
	wait := onceDuring(n1, false, func() {
		if _, err := n1.cl.RemoveNode(context.Background(), "n2"); err != nil {
			t.Errorf("RemoveNode: %v", err)
		}
	})
	res, err := joinWith(net, n2, code)
	wait()
	if err == nil && res.Epoch != 1 {
		t.Errorf("el nodo retirado recibió la clave de la época %d", res.Epoch)
	}
	if epoch, _, _ := n1.kr.Snapshot(); epoch != 2 {
		t.Errorf("época %d tras el retiro", epoch)
	}
	wantRetired(t, n1, "n2")
}

// N9: un join que llega con el retiro a medias se rechaza, sea el retiro propio o recibido.
func TestJoinDuringRemoval_N9(t *testing.T) {
	t.Parallel()
	for name, removal := range map[string]func(t *testing.T, n1, n3 *testNode){
		"propio": func(t *testing.T, n1, _ *testNode) { mustRemove(t, n1, "n2") },
		"recibido": func(t *testing.T, n1, n3 *testNode) {
			deleteNodeRecord(t, n3, "n2")
			if err := n1.cl.SyncDigestPeer(context.Background(), "n3"); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
			n1, n2, n3 := nodes[0], nodes[1], nodes[2]
			code := mustInvite(t, n1, n2, true)
			wait := onceDuring(n1, true, func() {
				if _, err := joinWith(net, n2, code); !errors.Is(err, ErrJoinFailed) {
					t.Errorf("se aceptó un código anterior al retiro: %v", err)
				}
			})
			removal(t, n1, n3)
			wait()
			wantRetired(t, n1, "n2")
			wantNoInvite(t, n1, "n2")
		})
	}
}
