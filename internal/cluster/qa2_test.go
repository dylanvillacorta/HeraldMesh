package cluster

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	_ "modernc.org/sqlite"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// Segunda ronda de QA. El número de cada prueba es el del hallazgo.

func cutBoth(net *simNetwork, a, b string) {
	net.cut(a, b)
	net.cut(b, a)
}

func healBoth(net *simNetwork, a, b string) {
	net.heal(a, b)
	net.heal(b, a)
}

func mustRemove(t *testing.T, from *testNode, target string) {
	t.Helper()
	if _, err := from.cl.RemoveNode(context.Background(), target); err != nil {
		t.Fatalf("%s.RemoveNode(%s): %v", from.id, target, err)
	}
}

func putSecret(t *testing.T, tn *testNode, secret string) string {
	t.Helper()
	id, err := model.GenerateID(model.KindDestination)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tn.cfg.PutLocal(model.KindDestination, id, model.DestinationData{
		Name: "Bot", Type: model.DestinationTelegram, Enabled: true,
		Config:  json.RawMessage(`{"chat_id":"-1001"}`),
		Secrets: model.DestinationSecrets{BotToken: secret},
	}, false); err != nil {
		t.Fatal(err)
	}
	return id
}

// assertSecretOnDisk lee el secreto desde SQLite, no desde la memoria del nodo.
func assertSecretOnDisk(t *testing.T, tn *testNode, id, secret string) {
	t.Helper()
	recs, err := tn.st.LoadRecords()
	if err != nil {
		t.Fatalf("%s ya no puede descifrar lo que tiene en disco: %v", tn.id, err)
	}
	for _, r := range recs {
		if r.Kind == model.KindDestination && r.ID == id {
			var d model.DestinationData
			if err := json.Unmarshal(r.Data, &d); err != nil {
				t.Fatal(err)
			}
			if d.Secrets.BotToken == secret {
				return
			}
		}
	}
	t.Fatalf("%s perdió el secreto de %s", tn.id, id)
}

// assertConverged comprueba el final que exige N13: los vivos comparten clave, no queda ninguna
// rotación y ningún retirado tiene ni tuvo nunca esa clave.
func assertConverged(t *testing.T, net *simNetwork, live, retired []*testNode) {
	t.Helper()
	epoch, by, _ := live[0].kr.Snapshot()
	want := live[0].kr.CurrentKeyID()
	for _, tn := range live {
		if e, b, _ := tn.kr.Snapshot(); tn.kr.CurrentKeyID() != want {
			t.Errorf("clave distinta: %s tiene (%d, %s) y %s tiene (%d, %s)", live[0].id, epoch, by, tn.id, e, b)
		}
		if rot := tn.cl.Status().Rotation; rot != nil {
			t.Errorf("%s conserva una rotación: %+v", tn.id, *rot)
		}
		for _, r := range retired {
			if _, alive := tn.cfg.Snapshot().NodeByID(r.id); alive {
				t.Errorf("%s todavía ve vivo a %s", tn.id, r.id)
			}
		}
	}
	for _, r := range retired {
		if r.kr.CurrentKeyID() == want || r.kr.PreviousKeyID() == want || net.hasSeenKey(r.id, want) {
			t.Errorf("el nodo retirado %s tiene la clave vigente (%d, %s)", r.id, epoch, by)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

// assertStable deja pasar tiempo de sobra y comprueba que nadie sigue rotando.
func assertStable(t *testing.T, live []*testNode) {
	t.Helper()
	before := live[0].kr.CurrentKeyID()
	time.Sleep(10 * time.Minute)
	synctest.Wait()
	for _, tn := range live {
		if tn.kr.CurrentKeyID() != before {
			t.Fatalf("%s siguió rotando: ahora tiene la época %d", tn.id, tn.kr.Epoch())
		}
		if tn.kr.HasPrevious() {
			t.Fatalf("%s no borró la clave anterior pasados los 3 minutos", tn.id)
		}
	}
}

func startAll(nodes ...*testNode) {
	for _, tn := range nodes {
		tn.cl.Start(context.Background())
	}
}

func stopAll(nodes ...*testNode) {
	for _, tn := range nodes {
		tn.cl.Stop()
	}
}

// TestQA2_1_RotationRecordsFrozenAtStart: n1 retira n3 a la vez que n2 retira n4. Gana n2, cuya clave
// ya recibió n3. Antes de poder entregársela a n1, n2 se entera del retiro de n3. n1 tiene que ver
// igualmente que n3 recibió la clave.
func TestQA2_1_RotationRecordsFrozenAtStart(t *testing.T) {
	for _, restart := range []bool{false, true} {
		name := "reintento"
		if restart {
			// La lista del principio solo estaba en memoria: hace falta otra clave.
			name = "n2 se reinicia antes de entregar"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
				useLiveClocks(nodes...)
				n1, n2, n3, n4 := nodes[0], nodes[1], nodes[2], nodes[3]
				startAll(nodes...)
				synctest.Wait()

				cutBoth(net, "n1", "n2")
				mustRemove(t, n2, "n4")
				synctest.Wait()
				if n3.kr.CurrentKeyID() != n2.kr.CurrentKeyID() {
					t.Fatal("preparación: n3 debía recibir la clave de n2")
				}
				mustRemove(t, n1, "n3")
				rec, _ := n1.cfg.Snapshot().Record(model.KindNode, "n3")
				n2.cl.applyRemoteRecords([]model.Record{rec}) // el config_push de n1 llega antes
				if restart {
					n2 = restartTestNode(t, net, n2)
					n2.cl.Start(context.Background())
				}

				healBoth(net, "n1", "n2")
				time.Sleep(90 * time.Second)
				synctest.Wait()
				live := []*testNode{n1, n2}
				assertConverged(t, net, live, []*testNode{n3, n4})
				assertStable(t, live)
				stopAll(n1, n2, n3, n4)
			})
		})
	}
}

// TestQA2_2_RerotateWithoutMemory: n1 retiró n3 y su rotación ya no está en memoria cuando n2, que
// estuvo aislado de n1, vuelve con un par mayor que n3 recibió. n1 debe volver a rotar una sola vez.
func TestQA2_2_RerotateWithoutMemory(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, net *simNetwork, n1 *testNode) *testNode
	}{
		{"venció el plazo de 2 minutos", func(t *testing.T, _ *simNetwork, n1 *testNode) *testNode {
			time.Sleep(2*time.Minute + 10*time.Second)
			synctest.Wait()
			if rot := n1.cl.Status().Rotation; rot == nil || len(rot.Pending) != 0 {
				t.Fatalf("preparación: la rotación de n1 debía haber vencido, tiene %+v", rot)
			}
			return n1
		}},
		{"n1 se reinició", func(t *testing.T, net *simNetwork, n1 *testNode) *testNode {
			fresh := restartTestNode(t, net, n1)
			fresh.cl.Start(context.Background())
			return fresh
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
				useLiveClocks(nodes...)
				n1, n2, n3, n4 := nodes[0], nodes[1], nodes[2], nodes[3]
				startAll(nodes...)
				synctest.Wait()

				// Red partida en dos: {n1, n4} y {n2, n3}. n2 no puede enterarse del retiro de n3.
				for _, a := range []string{"n1", "n4"} {
					cutBoth(net, a, "n2")
					cutBoth(net, a, "n3")
				}
				mustRemove(t, n1, "n3")
				n1 = tc.setup(t, net, n1)
				mustRemove(t, n2, "n4")
				synctest.Wait()
				if n3.kr.CurrentKeyID() != n2.kr.CurrentKeyID() {
					t.Fatal("preparación: n3 debía recibir la clave de n2")
				}

				healBoth(net, "n1", "n2")
				time.Sleep(10 * time.Second)
				synctest.Wait()
				live := []*testNode{n1, n2}
				assertConverged(t, net, live, []*testNode{n3, n4})
				if n1.kr.Epoch() != 3 {
					t.Fatalf("esperaba una sola rotación más (época 3), hay %d", n1.kr.Epoch())
				}
				assertStable(t, live)
				stopAll(n1, n2, n3, n4)
			})
		})
	}
}

// TestQA2_2_ReadmittedNodeIsNotRemovedAgain: n1 retiró n3, pero n2 lo readmitió con una versión mayor.
// Al adoptar la clave de n2, n1 no debe volver a rotar ni a quitarlo.
func TestQA2_2_ReadmittedNodeIsNotRemovedAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
		useLiveClocks(nodes...)
		n1, n2, n3, n4 := nodes[0], nodes[1], nodes[2], nodes[3]

		mustRemove(t, n1, "n3")
		synctest.Wait()
		cutBoth(net, "n1", "n2")
		cutBoth(net, "n1", "n3")
		inv, err := n2.cl.CreateInvite("n3", n3.url, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n3.cl.Rejoin(context.Background(), inv.Code); err != nil {
			t.Fatal(err)
		}
		mustRemove(t, n2, "n4")
		if rec, _ := n1.cfg.Snapshot().Record(model.KindNode, "n3"); !rec.Deleted || rec.NodeID != "n1" {
			t.Fatalf("preparación: n1 debía conservar su marca de borrado, tiene %+v", rec)
		}

		healBoth(net, "n1", "n2")
		healBoth(net, "n1", "n3")
		time.Sleep(30 * time.Second)
		synctest.Wait()
		assertConverged(t, net, []*testNode{n1, n2, n3}, []*testNode{n4})
		if n1.kr.Epoch() != 3 {
			t.Fatalf("n1 volvió a rotar por un nodo readmitido (época %d)", n1.kr.Epoch())
		}
		stopAll(nodes...)
	})
}

// TestQA2_2_RejoinAlsoRerotates: unirse de nuevo también es adoptar una clave. n2 retiró n4 mientras
// estuvo aislado diez minutos; al volver a unirse, n4 tiene la clave que n2 acaba de recibir.
func TestQA2_2_RejoinAlsoRerotates(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
		useLiveClocks(nodes...)
		n1, n2, n3, n4 := nodes[0], nodes[1], nodes[2], nodes[3]
		startAll(nodes...)
		synctest.Wait()

		net.isolate("n2")
		mustRemove(t, n1, "n3")
		mustRemove(t, n2, "n4")
		time.Sleep(10 * time.Minute)
		net.reconnect("n2")
		inv, err := n1.cl.CreateInvite("n2", n2.url, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n2.cl.Rejoin(context.Background(), inv.Code); err != nil {
			t.Fatal(err)
		}
		time.Sleep(90 * time.Second)
		synctest.Wait()
		live := []*testNode{n1, n2}
		assertConverged(t, net, live, []*testNode{n3, n4})
		assertStable(t, live)
		stopAll(nodes...)
	})
}

// TestQA2_2_RestartedRotatorFinishesDistribution: n1 retira n3 y se reinicia sin haber entregado la
// clave a nadie. Si no la retomara, los demás seguirían con la que conoce n3.
func TestQA2_2_RestartedRotatorFinishesDistribution(t *testing.T) {
	for _, down := range []time.Duration{0, 20 * time.Minute} {
		t.Run("apagado "+down.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
				useLiveClocks(nodes...)
				n1, n2, n3, n4 := nodes[0], nodes[1], nodes[2], nodes[3]
				startAll(nodes...)
				synctest.Wait()

				net.isolate("n1")
				mustRemove(t, n1, "n3")
				n1.cl.Stop()
				time.Sleep(down)
				n1 = restartTestNode(t, net, n1)
				net.reconnect("n1")
				n1.cl.Start(context.Background())
				time.Sleep(90 * time.Second)
				synctest.Wait()

				live := []*testNode{n1, n2, n4}
				assertConverged(t, net, live, []*testNode{n3})
				if n1.kr.Epoch() != 2 {
					t.Fatalf("retomar el reparto no debe generar otra clave (época %d)", n1.kr.Epoch())
				}
				assertStable(t, live)
				stopAll(n1, n2, n3, n4)
			})
		})
	}
}

// rivalKeyScenario deja a n1 a punto de recibir la clave de n2, que n3 (retirado por n1) ya tiene.
func rivalKeyScenario(t *testing.T) (net *simNetwork, n1, n2, n3, n4 *testNode, secretID string) {
	t.Helper()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
	useLiveClocks(nodes...)
	n1, n2, n3, n4 = nodes[0], nodes[1], nodes[2], nodes[3]
	secretID = putSecret(t, n1, "secreto-n1")
	startAll(nodes...)
	synctest.Wait()
	cutBoth(net, "n1", "n2")
	mustRemove(t, n1, "n3")
	mustRemove(t, n2, "n4")
	synctest.Wait()
	if n3.kr.CurrentKeyID() != n2.kr.CurrentKeyID() {
		t.Fatal("preparación: n3 debía recibir la clave de n2")
	}
	return net, n1, n2, n3, n4, secretID
}

// TestQA2_2_RerotationSurvivesDiskFailure: la segunda rotación de N13 no se puede perder porque el
// disco falle justo entonces, ni porque el proceso se corte antes de hacerla.
func TestQA2_2_RerotationSurvivesDiskFailure(t *testing.T) {
	t.Run("falla el recifrado", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			net, n1, n2, n3, n4, secretID := rivalKeyScenario(t)
			dbPath := filepath.Join(n1.dir, store.DBFileName)
			setDestUpdateTrigger(t, dbPath, true)
			healBoth(net, "n1", "n2")
			time.Sleep(20 * time.Second)
			synctest.Wait()
			if n1.kr.CurrentKeyID() != n2.kr.CurrentKeyID() || n1.cl.Status().Rotation == nil {
				t.Fatal("n1 debía adoptar la clave ganadora y mostrar que falta volver a rotar")
			}

			setDestUpdateTrigger(t, dbPath, false)
			time.Sleep(10 * time.Second)
			synctest.Wait()
			live := []*testNode{n1, n2}
			assertConverged(t, net, live, []*testNode{n3, n4})
			assertSecretOnDisk(t, n1, secretID, "secreto-n1")
			assertStable(t, live)
			stopAll(n1, n2, n3, n4)
		})
	})

	t.Run("falla el recifrado y se reinicia", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			net, n1, n2, n3, n4, secretID := rivalKeyScenario(t)
			dbPath := filepath.Join(n1.dir, store.DBFileName)
			setDestUpdateTrigger(t, dbPath, true)
			healBoth(net, "n1", "n2")
			time.Sleep(20 * time.Second)
			synctest.Wait()
			n1.cl.Stop()
			setDestUpdateTrigger(t, dbPath, false)
			n1 = restartTestNode(t, net, n1)
			n1.cl.Start(context.Background())
			time.Sleep(10 * time.Second)
			synctest.Wait()
			live := []*testNode{n1, n2}
			assertConverged(t, net, live, []*testNode{n3, n4})
			assertSecretOnDisk(t, n1, secretID, "secreto-n1")
			assertStable(t, live)
			stopAll(n1, n2, n3, n4)
		})
	})

	t.Run("no se puede escribir cluster.key", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			net, n1, n2, n3, n4, secretID := rivalKeyScenario(t)
			own := n1.kr.CurrentKeyID()
			restore := breakKeyFile(t, n1)
			healBoth(net, "n1", "n2")
			time.Sleep(20 * time.Second)
			synctest.Wait()
			if n1.kr.CurrentKeyID() != own {
				t.Fatal("n1 adoptó una clave que tiene un nodo retirado sin poder volver a rotar")
			}
			restore()
			time.Sleep(10 * time.Second)
			synctest.Wait()
			live := []*testNode{n1, n2}
			assertConverged(t, net, live, []*testNode{n3, n4})
			assertSecretOnDisk(t, n1, secretID, "secreto-n1")
			stopAll(n1, n2, n3, n4)
		})
	})
}

// breakKeyFile hace fallar la escritura de cluster.key sin tocar el archivo que ya existe.
func breakKeyFile(t *testing.T, tn *testNode) (restore func()) {
	t.Helper()
	notDir := filepath.Join(t.TempDir(), "notadir")
	if err := os.WriteFile(notDir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	set := func(path string) {
		tn.cl.rotMu.Lock()
		tn.cl.keyPath = path
		tn.cl.rotMu.Unlock()
	}
	good := tn.keyPath
	set(filepath.Join(notDir, "cluster.key"))
	return func() { set(good) }
}

// TestQA2_2_RetiredSenderWaitingForLock: n3 manda key_rotate mientras n2 está ocupado; antes de que le
// toque el turno, n2 se entera de que n3 fue retirado. Su clave no se puede adoptar.
func TestQA2_2_RetiredSenderWaitingForLock(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n2, n3 := nodes[0], nodes[1], nodes[2]
	senderView, _ := n2.cfg.Snapshot().NodeByID("n3") // lo que leyó ServeHTTP antes de esperar

	key, _ := keyring.GenerateClusterKey()
	nonce, data, err := keyring.WrapClusterKey(n3.priv, n2.pub, "n3", "n2", 99, key)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(KeyRotateRequest{
		Epoch: 99, RotatedBy: "n3", Wrapped: WrappedKey{Nonce: nonce, Data: data},
		Records: nodeRecordsOf(n3.cfg.Snapshot()),
	})
	if err != nil {
		t.Fatal(err)
	}
	mustRemove(t, n1, "n3")
	rec, _ := n1.cfg.Snapshot().Record(model.KindNode, "n3")
	n2.cl.applyRemoteRecords([]model.Record{rec})

	if _, ok := n2.cl.handleKeyRotate(Envelope{From: "n3", To: "n2"}, senderView.Data, body); ok {
		t.Fatal("n2 atendió key_rotate de un nodo retirado")
	}
	if n2.kr.CurrentKeyID() == keyring.KeyID(key) {
		t.Fatal("n2 adoptó la clave de un nodo retirado")
	}
}

func insertMessageWithKey(t *testing.T, dbPath string, kr *keyring.Keyring, msgID, title, body string) {
	t.Helper()
	payload, err := json.Marshal(map[string]string{
		"title": title, "message": body, "category": "",
	})
	if err != nil {
		t.Fatal(err)
	}
	enc, err := kr.Encrypt(msgID, payload)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(dbPath)+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	nowStr := model.FormatTime(time.Now().UTC())
	expStr := model.FormatTime(time.Now().UTC().Add(24 * time.Hour))
	if _, err := db.Exec(`
INSERT INTO messages (id, token_id, idempotency_key, body_hash, payload_enc, category, owner, turn, lease_until, created_at, expires_at)
VALUES (?, 'tk_00000000000000000000000000000001', 'ik', 'bh', ?, '', 'n1', 0, ?, ?, ?)`,
		msgID, enc, nowStr, nowStr, expStr,
	); err != nil {
		t.Fatal(err)
	}
}

func setDestUpdateTrigger(t *testing.T, dbPath string, enable bool) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(dbPath)+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if enable {
		_, err = db.Exec(`CREATE TRIGGER IF NOT EXISTS fail_dest_reenc BEFORE UPDATE ON destinations BEGIN SELECT RAISE(ABORT, 'fallo disco simulado'); END;`)
	} else {
		_, err = db.Exec(`DROP TRIGGER IF EXISTS fail_dest_reenc;`)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// TestQA2_3_LateMessageReencryptedOnClearAndRemoveNode confirma el hallazgo #3 (N14):
// si una fila con clave anterior aparece después de terminar el recifrado inicial
// (pendingReencrypt == false), clearPreviousKey y RemoveNode deben recifrarla en lugar
// de quedarse bloqueados.
func TestQA2_3_LateMessageReencryptedOnClearAndRemoveNode(t *testing.T) {
	t.Run("clear_previous_key_reencrypts_late_row", func(t *testing.T) {
		t.Parallel()
		_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
		n1 := nodes[0]

		// Guardar un destino con la clave 1 ANTES de rotar.
		k1 := n1.kr.CurrentKey()
		oldKR, err := keyring.New(1, "n1", k1, nil)
		if err != nil {
			t.Fatal(err)
		}

		// Rotar n1 a época 2 (el recifrado inicial termina bien; pendingReencrypt == false).
		if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
			t.Fatal(err)
		}
		defer n1.cl.Stop()
		if n1.cl.pendingReencrypt {
			t.Fatal("preparación: pendingReencrypt debía ser false")
		}

		// Simular un lote que empezó antes de rotar y se escribió después con K1.
		msgID := "0123456789abcdef0123456789abcdef"
		insertMessageWithKey(t, filepath.Join(n1.dir, "heraldmesh.db"), oldKR, msgID, "Hola", "Mundo")
		if needs, err := n1.st.NeedsReencrypt(); err != nil || !needs {
			t.Fatalf("preparación: esperaba NeedsReencrypt=true, got=%v err=%v", needs, err)
		}

		// clearPreviousKey debe recifrar la fila tardía y borrar la clave anterior.
		n1.cl.clearPreviousKey()
		if n1.kr.HasPrevious() {
			t.Fatal("N14 #3: clearPreviousKey no recifró la fila tardía y dejó la clave anterior sin borrar")
		}
		if needs, err := n1.st.NeedsReencrypt(); err != nil || needs {
			t.Fatalf("N14 #3: quedaron filas sin recifrar (needs=%v err=%v)", needs, err)
		}
	})

	t.Run("remove_node_reencrypts_before_returning_pending", func(t *testing.T) {
		t.Parallel()
		_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
		n1 := nodes[0]

		k1 := n1.kr.CurrentKey()
		oldKR, err := keyring.New(1, "n1", k1, nil)
		if err != nil {
			t.Fatal(err)
		}

		if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
			t.Fatal(err)
		}
		defer n1.cl.Stop()
		// Insertar fila tardía cifrada con K1.
		msgID := "fedcba9876543210fedcba9876543210"
		insertMessageWithKey(t, filepath.Join(n1.dir, "heraldmesh.db"), oldKR, msgID, "Tarde", "Lote")

		// RemoveNode debe intentar recifrar antes de devolver ErrReencryptPending.
		if _, err := n1.cl.RemoveNode(context.Background(), "n4"); err != nil {
			t.Fatalf("N14 #3: RemoveNode falló en vez de recifrar la fila tardía: %v", err)
		}
		if n1.kr.Epoch() != 3 {
			t.Fatalf("N14 #3: esperaba época 3, obtuve %d", n1.kr.Epoch())
		}
	})
}

// TestQA2_4_NeverDiscardKeyWithEncryptedData confirma el hallazgo #4 (N14):
// nunca se adopta una clave nueva si todavía hay datos cifrados con la clave anterior
// y el recifrado falla (ni en key_rotate ni en Rejoin).
func TestQA2_4_NeverDiscardKeyWithEncryptedData(t *testing.T) {
	t.Run("key_rotate_rejects_and_retries", func(t *testing.T) {
		t.Parallel()
		_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
		n1, n2 := nodes[0], nodes[1]
		n1.cl.rotateRetryInterval = 30 * time.Millisecond

		// Crear un destino con secreto en n2 (cifrado con K1).
		dsID, _ := model.GenerateID(model.KindDestination)
		secretVal := "bot_secret_n2_keep"
		if _, err := n2.cfg.PutLocal(model.KindDestination, dsID, model.DestinationData{
			Name: "BotN2", Type: model.DestinationTelegram, Enabled: true,
			Config:  json.RawMessage(`{"chat_id":"-1001"}`),
			Secrets: model.DestinationSecrets{BotToken: secretVal},
		}, false); err != nil {
			t.Fatal(err)
		}

		// Hacer fallar UPDATE en destinations en n2.
		n2DBPath := filepath.Join(n2.dir, "heraldmesh.db")
		setDestUpdateTrigger(t, n2DBPath, true)

		// Primera rotación: n1 retira n3 -> n2 adopta K2 (conservando K1 como previous),
		// pero el recifrado de n2 falla y el destino sigue cifrado con K1.
		if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
			t.Fatal(err)
		}
		defer n1.cl.Stop()
		deadline := time.Now().Add(2 * time.Second)
		for n2.kr.Epoch() < 2 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if n2.kr.Epoch() != 2 || !n2.kr.HasPrevious() {
			t.Fatalf("preparación: esperaba n2 en época 2 con previous, tiene %d (prev=%v)", n2.kr.Epoch(), n2.kr.HasPrevious())
		}
		k1ID := n2.kr.PreviousKeyID()

		// Segunda rotación: n1 retira n4 (época 3). Como n2 aún tiene filas con K1
		// y el recifrado falla, n2 NO debe adoptar K3 ni descartar K1.
		if _, err := n1.cl.RemoveNode(context.Background(), "n4"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(150 * time.Millisecond)

		if n2.kr.Epoch() != 2 {
			t.Fatalf("N14 #4: n2 adoptó época %d descartando K1 pese a haber datos cifrados con K1", n2.kr.Epoch())
		}
		if n2.kr.PreviousKeyID() != k1ID {
			t.Fatalf("N14 #4: n2 perdió la clave K1 (%s != %s)", n2.kr.PreviousKeyID(), k1ID)
		}

		// Recuperar disco: n1 reintenta key_rotate(3), n2 recifra K1->K2, adopta K3 y recifra K2->K3.
		setDestUpdateTrigger(t, n2DBPath, false)
		deadline = time.Now().Add(2 * time.Second)
		for n2.kr.Epoch() < 3 && time.Now().Before(deadline) {
			time.Sleep(15 * time.Millisecond)
		}
		if n2.kr.Epoch() != 3 || n2.kr.CurrentKeyID() != n1.kr.CurrentKeyID() {
			t.Fatalf("N14 #4: tras recuperar disco n2 no convergió a época 3 (epoch=%d)", n2.kr.Epoch())
		}
		recs, err := n2.st.LoadRecords()
		if err != nil {
			t.Fatalf("N14 #4: n2 perdió la capacidad de descifrar sus registros: %v", err)
		}
		found := false
		for _, r := range recs {
			if r.Kind == model.KindDestination && r.ID == dsID {
				var dd model.DestinationData
				if err := json.Unmarshal(r.Data, &dd); err == nil && dd.Secrets.BotToken == secretVal {
					found = true
				}
			}
		}
		if !found {
			t.Fatal("N14 #4: secreto de destino perdido o corrupto tras recuperar disco")
		}
	})

	t.Run("rejoin_returns_error_and_preserves_key", func(t *testing.T) {
		t.Parallel()
		_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
		n1, n2 := nodes[0], nodes[1]

		dsID, _ := model.GenerateID(model.KindDestination)
		secretVal := "bot_secret_rejoin_keep"
		if _, err := n2.cfg.PutLocal(model.KindDestination, dsID, model.DestinationData{
			Name: "BotRejoin", Type: model.DestinationTelegram, Enabled: true,
			Config:  json.RawMessage(`{"chat_id":"-1001"}`),
			Secrets: model.DestinationSecrets{BotToken: secretVal},
		}, false); err != nil {
			t.Fatal(err)
		}

		// n2 pasa a K2 con previous=K1 y el destino sigue cifrado con K1.
		k2, _ := keyring.GenerateClusterKey()
		if _, err := n2.kr.Rotate(2, "n2", k2); err != nil {
			t.Fatal(err)
		}
		if err := n2.kr.SaveFile(n2.keyPath); err != nil {
			t.Fatal(err)
		}
		k1ID := n2.kr.PreviousKeyID()

		// Bloquear UPDATE en destinations para que falle ReencryptAll.
		n2DBPath := filepath.Join(n2.dir, "heraldmesh.db")
		setDestUpdateTrigger(t, n2DBPath, true)

		inv, err := n1.cl.CreateInvite("n2", n2.url, true)
		if err != nil {
			t.Fatal(err)
		}
		_, err = n2.cl.Rejoin(context.Background(), inv.Code)
		if !errors.Is(err, ErrReencryptPending) {
			t.Fatalf("N14 #4: esperaba ErrReencryptPending en Rejoin, obtuve %v", err)
		}
		if n2.kr.PreviousKeyID() != k1ID {
			t.Fatalf("N14 #4: Rejoin descartó la clave K1 pese a fallar el recifrado")
		}

		// Recuperar disco: el mismo código de invitación sigue válido (no se quemó) y Rejoin completa.
		setDestUpdateTrigger(t, n2DBPath, false)
		if _, err := n2.cl.Rejoin(context.Background(), inv.Code); err != nil {
			t.Fatalf("N14 #4: Rejoin tras recuperar disco falló: %v", err)
		}
		if n2.kr.CurrentKeyID() != n1.kr.CurrentKeyID() {
			t.Fatalf("N14 #4: n2 no adoptó la clave del clúster tras recuperarse")
		}
		recs, err := n2.st.LoadRecords()
		if err != nil {
			t.Fatalf("N14 #4: no se pudieron cargar registros tras Rejoin: %v", err)
		}
		found := false
		for _, r := range recs {
			if r.Kind == model.KindDestination && r.ID == dsID {
				var dd model.DestinationData
				if json.Unmarshal(r.Data, &dd) == nil && dd.Secrets.BotToken == secretVal {
					found = true
				}
			}
		}
		if !found {
			t.Fatal("N14 #4: secreto perdido tras Rejoin")
		}
	})
}

// TestQA2_4_KeyOnlyInMemoryNeverEncryptsData: si cluster.key no se puede escribir, la clave recibida
// solo existe en memoria. Nada puede quedar cifrado con ella en disco: un corte la perdería.
func TestQA2_4_KeyOnlyInMemoryNeverEncryptsData(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
		useLiveClocks(nodes...)
		n1, n2, n3, n4 := nodes[0], nodes[1], nodes[2], nodes[3]
		first := putSecret(t, n2, "secreto-previo")
		startAll(nodes...)
		synctest.Wait()

		restore := breakKeyFile(t, n2)
		mustRemove(t, n1, "n3")
		synctest.Wait()
		if n2.kr.Epoch() != 2 {
			t.Fatalf("N14: el receptor debe adoptar en memoria, sigue en la época %d", n2.kr.Epoch())
		}
		// Lo que se guarde mientras tanto también debe poder leerse con lo que hay en cluster.key.
		second := putSecret(t, n2, "secreto-durante")
		n2.st.EnqueueMessage(model.Message{
			ID: "0123456789abcdef0123456789abcdef", TokenID: "tk_1", IdempotencyKey: "k", Message: "hola", Owner: "n2",
			CreatedAt: model.FormatTime(time.Now()), ExpiresAt: model.FormatTime(time.Now().Add(time.Hour)),
		})
		if err := n2.st.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
		fileKR, err := keyring.LoadFile(n2.keyPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.CheckConsistency(n2.dir, fileKR); err != nil {
			t.Fatalf("N14: tras un corte, cluster.key no abriría los datos: %v", err)
		}

		// Otra rotación con el disco todavía averiado: se rechaza y se reintenta, sin perder nada.
		mustRemove(t, n1, "n4")
		time.Sleep(15 * time.Second)
		synctest.Wait()
		if n2.kr.Epoch() != 2 {
			t.Fatalf("N14: n2 adoptó otra clave (época %d) sin haber podido guardar la anterior", n2.kr.Epoch())
		}
		if err := store.CheckConsistency(n2.dir, fileKR); err != nil {
			t.Fatalf("N14: tras un corte, cluster.key no abriría los datos: %v", err)
		}

		restore()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		assertConverged(t, net, []*testNode{n1, n2}, []*testNode{n3, n4})
		n2 = restartTestNode(t, net, n2)
		assertSecretOnDisk(t, n2, first, "secreto-previo")
		assertSecretOnDisk(t, n2, second, "secreto-durante")
		stopAll(n1, n2, n3, n4)
	})
}

// TestQA2_4_ReadOnlyStoreKeepsItsKey: con la base en solo lectura no se puede recifrar nada, así que la
// clave que abre los datos no se descarta por dos rotaciones ni por los 3 minutos.
func TestQA2_4_ReadOnlyStoreKeepsItsKey(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
		useLiveClocks(nodes...)
		n1, n2 := nodes[0], nodes[1]
		secretID := putSecret(t, n2, "secreto-lectura")
		if err := n2.st.Close(); err != nil {
			t.Fatal(err)
		}
		ro, err := store.Open(store.Options{Path: filepath.Join(n2.dir, store.DBFileName), Keyring: n2.kr, ReadOnly: true, Now: time.Now})
		if err != nil {
			t.Fatal(err)
		}
		defer ro.Close()
		n2.st = ro
		n2.cl.store = ro
		startAll(n1, n2)

		mustRemove(t, n1, "n3")
		synctest.Wait()
		if n2.kr.Epoch() != 2 {
			t.Fatalf("n2 debía adoptar la primera rotación, sigue en la época %d", n2.kr.Epoch())
		}
		mustRemove(t, n1, "n4")
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		fileKR, err := keyring.LoadFile(n2.keyPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.CheckConsistency(n2.dir, fileKR); err != nil {
			t.Fatalf("N14: se descartó la única clave que abre los datos: %v", err)
		}
		assertSecretOnDisk(t, n2, secretID, "secreto-lectura")
		stopAll(nodes...)
	})
}

// TestQA2_5_FailedNodeKeepsItsLastKey: n2 pasó a «debe volver a unirse» con la clave 1. La siguiente
// rotación, sea por otro retiro o por N13, tiene que ofrecerle la clave nueva con la que él tiene.
func TestQA2_5_FailedNodeKeepsItsLastKey(t *testing.T) {
	prepare := func(t *testing.T) (*simNetwork, []*testNode) {
		net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4", "n5")
		useLiveClocks(nodes...)
		net.isolate("n2")
		net.isolate("n3")
		mustRemove(t, nodes[0], "n4")
		time.Sleep(2*time.Minute + 10*time.Second)
		synctest.Wait()
		rot := nodes[0].cl.Status().Rotation
		if rot == nil || len(rot.Pending) != 0 || len(rot.Failed) != 2 {
			t.Fatalf("preparación: esperaba a n2 y n3 fallidos, hay %+v", rot)
		}
		net.reconnect("n2")
		net.reconnect("n3")
		return net, nodes
	}

	t.Run("otro retiro", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			net, nodes := prepare(t)
			mustRemove(t, nodes[0], "n5")
			time.Sleep(6 * time.Second)
			synctest.Wait()
			assertConverged(t, net, nodes[:3], nodes[3:])
			stopAll(nodes...)
		})
	})

	t.Run("segunda rotación de N13", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			net, nodes := prepare(t)
			// n3, que tampoco recibió la clave de n1, retira a n5. n4 recibe esa clave y n2 no.
			cutBoth(net, "n3", "n2")
			mustRemove(t, nodes[2], "n5")
			time.Sleep(12 * time.Second)
			synctest.Wait()
			healBoth(net, "n3", "n2")
			for _, tn := range nodes[:3] {
				tn.cl.SyncDigestAll(context.Background())
			}
			assertConverged(t, net, nodes[:3], nodes[3:])
			stopAll(nodes...)
		})
	})
}

// TestQA2_5_ReachesNodesWithAnyKnownKey: n1 rota y n5 lo confirma. n2 gana con un par mayor, pero solo
// alcanza a n1. Al volver a rotar, n1 no puede suponer que n5 tiene la clave de n2.
func TestQA2_5_ReachesNodesWithAnyKnownKey(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4", "n5")
		useLiveClocks(nodes...)
		n1, n2, n3, n4, n5 := nodes[0], nodes[1], nodes[2], nodes[3], nodes[4]
		cutBoth(net, "n1", "n2")
		cutBoth(net, "n5", "n2")
		mustRemove(t, n1, "n3")
		mustRemove(t, n2, "n4")
		synctest.Wait()
		if n5.kr.CurrentKeyID() != n1.kr.CurrentKeyID() {
			t.Fatal("preparación: n5 debía tener la clave de n1")
		}
		healBoth(net, "n1", "n2")
		time.Sleep(12 * time.Second)
		synctest.Wait()
		healBoth(net, "n5", "n2")
		n5.cl.SyncDigestAll(context.Background())
		synctest.Wait()
		assertConverged(t, net, []*testNode{n1, n2, n5}, []*testNode{n3, n4})
		stopAll(nodes...)
	})
}

// TestQA2_5_OldKeyDoesNotConfirmNewRotation: una petición autenticada con la clave que era actual no
// puede dar por entregada la rotación que empezó mientras se atendía.
func TestQA2_5_OldKeyDoesNotConfirmNewRotation(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1 := nodes[0]
	oldKeyID := n1.kr.CurrentKeyID()
	net.isolate("n2")
	mustRemove(t, n1, "n3")
	n1.cl.confirmPeerKey("n2", oldKeyID)
	if rot := n1.cl.Status().Rotation; rot == nil || len(rot.Pending) != 1 {
		t.Fatalf("n2 dejó de estar pendiente sin tener la clave nueva: %+v", rot)
	}
}
