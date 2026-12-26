package delivery

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// Simulación determinista con tres nodos, múltiples mensajes y fallos aleatorios
// de enlaces y canales con semilla fija (L1–L12, M10).
func TestThreeNodeSimulation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const seed = int64(20261226)
		rng := rand.New(rand.NewSource(seed))

		nodes := []string{"n1", "n2", "n3"}
		fix := makeFixture(nodes)
		net := newSimNet(nodes)

		var recMu sync.Mutex
		delivered := make(map[string]map[string]int) // msgID -> destID -> count
		accepted := make(map[string]int)             // msgID -> HTTPStatus

		makeSender := func(nodeID string) channel.Sender {
			return newFakeSender(func(ctx context.Context, req channel.Request) error {
				recMu.Lock()
				// Fallar aleatoriamente al inicio mientras la red es inestable.
				fail := rng.Intn(4) == 0
				recMu.Unlock()
				if fail {
					return &channel.SendError{Kind: channel.ErrorTemporary, Message: "flaky channel"}
				}
				recMu.Lock()
				if delivered[req.MessageID] == nil {
					delivered[req.MessageID] = make(map[string]int)
				}
				delivered[req.MessageID][req.Destination.Name]++
				recMu.Unlock()
				return nil
			})
		}

		engines := make(map[string]*Engine)
		for _, id := range nodes {
			eng := New(Options{
				SelfNodeID: id,
				State:      fix.state,
				Store:      newMemStore(),
				Peers:      net.peersFor(id),
				Sender:     makeSender(id),
			})
			engines[id] = eng
			net.register(id, eng)
			_ = eng.Start(context.Background())
		}

		// Enviar 24 mensajes mientras los enlaces fallan al azar.
		const totalMsgs = 24
		var wg sync.WaitGroup
		for i := 0; i < totalMsgs; i++ {
			recMu.Lock()
			nodeID := nodes[rng.Intn(len(nodes))]
			shouldCut := rng.Intn(3) == 0
			aIdx, bIdx := rng.Intn(3), rng.Intn(3)
			recMu.Unlock()
			key := fmt.Sprintf("sim-%d", i)
			if shouldCut && aIdx != bIdx {
				net.cutLink(nodes[aIdx], nodes[bIdx])
			}
			wg.Add(1)
			go func(nid, k string) {
				defer wg.Done()
				res := engines[nid].AcceptAndWait(context.Background(), AcceptInput{
					TokenID: fix.tokenID, IdempotencyKey: k, Title: "Sim", Message: "msg",
				})
				recMu.Lock()
				accepted[res.ID] = res.HTTPStatus
				recMu.Unlock()
			}(nodeID, key)

			// Avanzar ligeramente entre ráfagas.
			if i%4 == 3 {
				time.Sleep(500 * time.Millisecond)
			}
		}
		wg.Wait()

		// Verificar garantías en el momento de responder 200 o 202.
		for id, status := range accepted {
			switch status {
			case 200:
				recMu.Lock()
				d1 := delivered[id]["TG1"]
				d2 := delivered[id]["TG2"]
				recMu.Unlock()
				if d1 == 0 || d2 == 0 {
					t.Fatalf("INVARIANT VIOLATED: 200 returned for %s without delivery to all destinations (TG1=%d, TG2=%d)", id, d1, d2)
				}
			case 202:
				copies := 0
				for _, nid := range nodes {
					if _, ok, _ := engines[nid].GetMessage(id); ok {
						copies++
					}
				}
				if copies < 2 {
					t.Fatalf("INVARIANT VIOLATED: 202 returned for %s with only %d node(s) holding it", id, copies)
				}
			}
		}

		// Recuperar la red por completo y dar tiempo a reintentos, relevo y msg_done.
		net.healAll()
		for i := 0; i < 60; i++ {
			time.Sleep(15 * time.Second)
			synctest.Wait()
		}

		// Verificar convergencia y que todo mensaje con 200 o 202 llegó a todos los destinos.
		for id, status := range accepted {
			if status == 200 || status == 202 {
				recMu.Lock()
				d1 := delivered[id]["TG1"]
				d2 := delivered[id]["TG2"]
				recMu.Unlock()
				if d1 == 0 || d2 == 0 {
					t.Fatalf("INVARIANT VIOLATED: accepted message %s (HTTP %d) not delivered to all destinations (TG1=%d, TG2=%d)", id, status, d1, d2)
				}
			}
			for _, nid := range nodes {
				m, ok, _ := engines[nid].GetMessage(id)
				if !ok {
					continue
				}
				if m.Status() == model.MessagePending {
					t.Fatalf("INVARIANT VIOLATED: node %s still has pending message %s after recovery", nid, id)
				}
			}
		}

		// Apagado ordenado sin goroutines colgadas (synctest.Test lo comprueba al salir).
		for _, id := range nodes {
			_ = engines[id].Shutdown(context.Background())
		}
	})
}
