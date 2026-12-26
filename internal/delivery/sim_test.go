package delivery

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// Ejecución sin fallos: cada mensaje aceptado llega exactamente una vez a cada destino (0 duplicados).
func TestThreeNodeSimulation_NoFaultsExactOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nodes := []string{"n1", "n2", "n3"}
		fix := makeFixture(nodes)
		net := newSimNet(nodes)

		var recMu sync.Mutex
		delivered := make(map[string]map[string]int) // msgID -> destName -> count

		makeSender := func() channel.Sender {
			return newFakeSender(func(ctx context.Context, req channel.Request) error {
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
				Sender:     makeSender(),
			})
			engines[id] = eng
			net.register(id, eng)
			_ = eng.Start(context.Background())
		}

		const totalMsgs = 60
		for i := 0; i < totalMsgs; i++ {
			nid := nodes[i%len(nodes)]
			res := engines[nid].AcceptAndWait(context.Background(), AcceptInput{
				TokenID:        fix.tokenID,
				IdempotencyKey: fmt.Sprintf("clean-%d", i),
				Title:          "Clean",
				Message:        "msg",
			})
			if res.HTTPStatus != 200 && res.HTTPStatus != 202 {
				t.Fatalf("sin fallos: mensaje %d obtuvo status %d", i, res.HTTPStatus)
			}
		}

		time.Sleep(30 * time.Second)
		synctest.Wait()

		duplicates := 0
		for i := 0; i < totalMsgs; i++ {
			id := model.MessageID(fix.tokenID, fmt.Sprintf("clean-%d", i))
			recMu.Lock()
			d1 := delivered[id]["TG1"]
			d2 := delivered[id]["TG2"]
			recMu.Unlock()
			if d1 != 1 || d2 != 1 {
				t.Errorf("sin fallos: mensaje %s no llegó exactamente 1 vez (TG1=%d TG2=%d)", id, d1, d2)
			}
			if d1 > 1 {
				duplicates += d1 - 1
			}
			if d2 > 1 {
				duplicates += d2 - 1
			}
		}
		if duplicates > 0 {
			t.Fatalf("sin fallos: se produjeron %d duplicados", duplicates)
		}

		for _, id := range nodes {
			_ = engines[id].Shutdown(context.Background())
		}
	})
}

// Simulación determinista ampliada con tres nodos, varias semillas, destinos lentos,
// >20 mensajes por destino, cortes de enlace, reinicios con pérdida de memoria,
// cesiones, reintentos manuales y reutilización de claves tras 24 horas.
func TestThreeNodeSimulation(t *testing.T) {
	seeds := []int64{20261226, 42, 99991}
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			runThreeNodeFaultSim(t, seed)
		})
	}
}

func runThreeNodeFaultSim(t *testing.T, seed int64) {
	synctest.Test(t, func(t *testing.T) {
		rng := rand.New(rand.NewSource(seed))
		nodes := []string{"n1", "n2", "n3"}
		fix := makeFixture(nodes)
		net := newSimNet(nodes)

		var recMu sync.Mutex
		delivered := make(map[string]map[string]int) // msgID -> destName -> count
		accepted := make(map[string]int)             // msgID -> HTTPStatus
		var slowOnce atomic.Bool

		makeSender := func(nodeID string) channel.Sender {
			return newFakeSender(func(ctx context.Context, req channel.Request) error {
				// Simular destino ocasionalmente lento (pero dentro del timeout de 15s).
				if req.Destination.Name == "TG1" && slowOnce.CompareAndSwap(false, true) {
					select {
					case <-time.After(150 * time.Millisecond):
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				recMu.Lock()
				r := rng.Intn(10)
				recMu.Unlock()
				if r < 2 {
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

		stores := make(map[string]*memStore)
		engines := make(map[string]*Engine)
		startNode := func(id string) {
			if stores[id] == nil {
				stores[id] = newMemStore()
			}
			eng := New(Options{
				SelfNodeID: id,
				State:      fix.state,
				Store:      stores[id],
				Peers:      net.peersFor(id),
				Sender:     makeSender(id),
			})
			engines[id] = eng
			net.register(id, eng)
			_ = eng.Start(context.Background())
		}
		for _, id := range nodes {
			startNode(id)
		}

		// Enviar 36 mensajes (>20 por destino) con cortes de enlace y fallos temporales (provoca cesiones).
		const totalMsgs = 36
		var wg sync.WaitGroup
		for i := 0; i < totalMsgs; i++ {
			recMu.Lock()
			nodeID := nodes[rng.Intn(len(nodes))]
			shouldCut := rng.Intn(3) == 0
			aIdx, bIdx := rng.Intn(3), rng.Intn(3)
			recMu.Unlock()
			key := fmt.Sprintf("sim-%d-%d", seed, i)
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
				// Comprobar garantía en el momento exacto de responder 200 o 202.
				switch res.HTTPStatus {
				case 200:
					recMu.Lock()
					d1 := delivered[res.ID]["TG1"]
					d2 := delivered[res.ID]["TG2"]
					recMu.Unlock()
					if d1 == 0 || d2 == 0 {
						t.Errorf("INVARIANT VIOLATED: 200 for %s without all dests (TG1=%d TG2=%d)", res.ID, d1, d2)
					}
				case 202:
					copies := 0
					for _, id := range nodes {
						if _, ok, _ := engines[id].GetMessage(res.ID); ok {
							copies++
						}
					}
					if copies < 2 {
						t.Errorf("INVARIANT VIOLATED: 202 for %s with only %d node(s) holding it", res.ID, copies)
					}
				}
			}(nodeID, key)

			if i%6 == 5 {
				time.Sleep(400 * time.Millisecond)
			}
		}
		wg.Wait()

		// Reiniciar n2 perdiendo su memoria (solo recarga desde stores["n2"]).
		_ = engines["n2"].Shutdown(context.Background())
		net.setDown("n2", true)
		time.Sleep(15 * time.Second)
		synctest.Wait()
		net.setDown("n2", false)
		startNode("n2")

		// Recuperar la red por completo y dar tiempo a reintentos, relevo y msg_done/msg_put final.
		net.healAll()
		for i := 0; i < 60; i++ {
			time.Sleep(15 * time.Second)
			synctest.Wait()
		}

		// Verificar que todo mensaje con 200 o 202 llegó al menos una vez a todos los destinos,
		// que todos los nodos coinciden y no queda nada pendiente.
		duplicates := 0
		for id, status := range accepted {
			recMu.Lock()
			d1 := delivered[id]["TG1"]
			d2 := delivered[id]["TG2"]
			recMu.Unlock()
			if status == 200 || status == 202 {
				if d1 == 0 || d2 == 0 {
					t.Fatalf("INVARIANT VIOLATED: accepted %s (HTTP %d) missing delivery (TG1=%d TG2=%d)", id, status, d1, d2)
				}
			}
			if d1 > 1 {
				duplicates += d1 - 1
			}
			if d2 > 1 {
				duplicates += d2 - 1
			}
			var refStatus model.MessageStatus
			hasRef := false
			for _, nid := range nodes {
				m, ok, _ := engines[nid].GetMessage(id)
				if !ok {
					continue
				}
				if m.Status() == model.MessagePending {
					t.Fatalf("INVARIANT VIOLATED: node %s still has pending message %s after recovery", nid, id)
				}
				if !hasRef {
					refStatus = m.Status()
					hasRef = true
				} else if m.Status() != refStatus {
					t.Fatalf("INVARIANT VIOLATED: nodes disagree on %s (%s vs %s)", id, refStatus, m.Status())
				}
			}
		}

		// Simular reintento manual sobre un mensaje fallido definitivo (L13).
		permKey := fmt.Sprintf("manual-%d", seed)
		permID := model.MessageID(fix.tokenID, permKey)
		now := time.Now().UTC()
		nowStr := model.FormatTime(now)
		permErr := "403 forbidden"
		failMsg := model.Message{
			ID: permID, TokenID: fix.tokenID, IdempotencyKey: permKey,
			BodyHash: model.BodyHash("Manual", "reintento", "solo1"), Title: "Manual", Message: "reintento", Category: "solo1",
			CreatedAt: nowStr, ExpiresAt: model.FormatTime(now.Add(24 * time.Hour)),
			Owner: "n1", Turn: 0,
			Deliveries: []model.Delivery{{
				DestinationID: fix.dest1ID, Status: model.DeliveryFailed, Attempts: 1,
				LastError: &permErr, NextAt: nowStr, UpdatedAt: nowStr,
			}},
		}
		engines["n1"].HandleMsgPut("n2", MsgPutRequest{Message: failMsg})
		if _, err := engines["n1"].RetryMessage(permID); err != nil {
			t.Fatalf("L13 retry failed: %v", err)
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if m, ok, _ := engines["n1"].GetMessage(permID); !ok || m.Status() != model.MessageSent {
			t.Fatalf("L13: expected sent after manual retry, got ok=%v status=%s", ok, m.Status())
		}

		// Simular reutilización de clave tras 24h (M5).
		reuseKey := fmt.Sprintf("sim-%d-0", seed)
		reuseID := model.MessageID(fix.tokenID, reuseKey)
		time.Sleep(24*time.Hour + time.Minute)
		synctest.Wait()
		res2 := engines["n1"].AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: reuseKey, Title: "Sim", Message: "msg",
		})
		if res2.HTTPStatus != 200 && res2.HTTPStatus != 202 {
			t.Fatalf("M5 reuse after 24h failed: status=%d", res2.HTTPStatus)
		}
		if res2.ID != reuseID {
			t.Fatalf("M5 reuse changed ID: %s vs %s", res2.ID, reuseID)
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()

		t.Logf("seed=%d accepted=%d duplicates_under_faults=%d", seed, len(accepted), duplicates)

		for _, id := range nodes {
			_ = engines[id].Shutdown(context.Background())
		}
	})
}
