package cluster

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// peerView devuelve el estado de un nodo en el panel y si tiene el aviso de N17.
func peerView(t *testing.T, n *testNode, id string) (NodeStatus, bool) {
	t.Helper()
	st := n.cl.Status()
	i := slices.IndexFunc(st.Nodes, func(ns NodeStatus) bool { return ns.ID == id })
	if i < 0 {
		t.Fatalf("%s no conoce a %s", n.id, id)
	}
	return st.Nodes[i], slices.ContainsFunc(st.Warnings, func(w Warning) bool {
		return w.Code == "node_unauthorized" && w.NodeID != nil && *w.NodeID == id
	})
}

func wantUnauthorized(t *testing.T, n *testNode, id string, want bool) {
	t.Helper()
	ns, warned := peerView(t, n, id)
	if (ns.Status == "unauthorized") != want || warned != want {
		t.Fatalf("estado de %s = %q, aviso = %v; sin autorización esperado: %v", id, ns.Status, warned, want)
	}
	if !want && ns.LastError != nil {
		t.Fatalf("queda el error anterior de %s: %s", id, *ns.LastError)
	}
}

// rejectedDigest hace que n1 pregunte a un nodo que rechaza su sobre.
func rejectedDigest(t *testing.T, n1 *testNode, id string) {
	t.Helper()
	if err := n1.cl.SyncDigestPeer(context.Background(), id); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("se esperaba un rechazo de %s: %v", id, err)
	}
}

func useOtherKey(t *testing.T, n *testNode) {
	t.Helper()
	key, err := keyring.GenerateClusterKey()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.kr.Rotate(5, n.id, key); err != nil {
		t.Fatal(err)
	}
}

func emptyDigest() ConfigDigestRequest { return ConfigDigestRequest{Entries: []model.DigestEntry{}} }

// N8, N17: aceptar el join limpia el rechazo anterior sin esperar al siguiente digest.
func TestJoinClearsUnauthorized_N17(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]
	n1.cl.disableAutoPush = true // el reparto del alta también contacta con n2 y taparía el resultado
	useOtherKey(t, n2)
	rejectedDigest(t, n1, "n2")
	wantUnauthorized(t, n1, "n2", true)

	inv, err := n1.cl.CreateInvite("n2", n2.url, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PerformJoin(context.Background(), net.clientFor("n2"), n2.clock.Now, inv.Code, n2.pub); err != nil {
		t.Fatal(err)
	}
	wantUnauthorized(t, n1, "n2", false)

	// Si después n2 sigue sin aceptar a n1, el aviso vuelve.
	rejectedDigest(t, n1, "n2")
	wantUnauthorized(t, n1, "n2", true)
}

// N17: un sobre válido con la clave vigente limpia el rechazo anterior; uno con la clave anterior o
// inválido, no; y un rechazo posterior vuelve a avisar.
func TestEnvelopeClearsUnauthorized_N17(t *testing.T) {
	t.Parallel()
	_, nodes, clusterKey := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]
	useOtherKey(t, n2)
	rejectedDigest(t, n1, "n2")

	sender, err := keyring.New(1, "n1", clusterKey, nil)
	if err != nil {
		t.Fatal(err)
	}
	post := func(kr *keyring.Keyring, op string, body any, change func(*Envelope)) int {
		env, _ := makeValidEnvelope(t, kr, "n2", "n1", n1.clock.Now(), op, body)
		if change != nil {
			change(&env)
		}
		resp := postRawEnvelope(t, n1, env)
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	if code := post(sender, OpConfigDigest, emptyDigest(), func(e *Envelope) { e.TS++ }); code != http.StatusNotFound {
		t.Fatalf("sobre alterado: %d", code)
	}
	wantUnauthorized(t, n1, "n2", true)

	if code := post(sender, OpConfigDigest, emptyDigest(), nil); code != http.StatusOK {
		t.Fatalf("sobre válido: %d", code)
	}
	wantUnauthorized(t, n1, "n2", false)

	rejectedDigest(t, n1, "n2")
	wantUnauthorized(t, n1, "n2", true)

	// n1 cambia de clave: la que usa n2 pasa a ser la anterior.
	useOtherKey(t, n1)
	post(sender, OpConfigDigest, emptyDigest(), nil)
	wantUnauthorized(t, n1, "n2", true)
	post(sender, OpKeyRotate, KeyRotateRequest{Epoch: 1, RotatedBy: "n2"}, nil)
	wantUnauthorized(t, n1, "n2", true)
}

// N17: el rechazo de una petición enviada antes del sobre válido puede llegar después; no dice nada
// del estado actual.
func TestLateRejectionIsNotNewer_N17(t *testing.T) {
	t.Parallel()
	net, nodes, clusterKey := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]
	useOtherKey(t, n2)
	sender, err := keyring.New(1, "n1", clusterKey, nil)
	if err != nil {
		t.Fatal(err)
	}
	net.mu.Lock()
	net.intercept = func(req *http.Request) (*http.Response, bool) {
		if req.URL.Hostname() == "n2" && req.URL.Path == "/health" {
			// Entre el 404 de /sync y la comprobación de /health, n2 se autentica ante n1.
			env, _ := makeValidEnvelope(t, sender, "n2", "n1", n1.clock.Now(), OpConfigDigest, emptyDigest())
			resp := postRawEnvelope(t, n1, env)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("sobre válido: %d", resp.StatusCode)
			}
		}
		return nil, false
	}
	net.mu.Unlock()
	rejectedDigest(t, n1, "n2")
	wantUnauthorized(t, n1, "n2", false)

	net.mu.Lock()
	net.intercept = nil
	net.mu.Unlock()
	rejectedDigest(t, n1, "n2")
	wantUnauthorized(t, n1, "n2", true)
}
