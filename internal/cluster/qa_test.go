package cluster

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// TestQA1_SimultaneousRotationWinnerDelayed reproduce el fallo #1:
// n1 (perdedor) envía (2, n1) a n2 (ganador), recibe respuesta (2, n2), no debe
// considerar confirmada su rotación ni borrar la clave anterior; cuando llega
// (2, n2) cifrado con la clave anterior, n1 debe aceptarlo y converger.
func TestQA1_SimultaneousRotationWinnerDelayed(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n2 := nodes[0], nodes[1]

	// Retener la petición key_rotate de n2 -> n1 hasta que n1 haya recibido la respuesta de n2.
	releaseN2ToN1 := make(chan struct{})
	n2HitN1 := make(chan struct{}, 4)
	var gateOnce sync.Once
	net.intercept = func(req *http.Request) (*http.Response, bool) {
		if req.URL.Hostname() == "n1" && req.URL.Path == "/sync" {
			raw, _ := io.ReadAll(req.Body)
			req.Body = io.NopCloser(bytes.NewReader(raw))
			var env Envelope
			if json.Unmarshal(raw, &env) == nil && env.From == "n2" {
				select {
				case n2HitN1 <- struct{}{}:
				default:
				}
				<-releaseN2ToN1
			}
		}
		return nil, false
	}

	// Ambas rotaciones con época 2; gana n2 porque "n2" > "n1".
	// n2 retira n3 y n1 también retira n3 para aislar el caso de ganador retrasado.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = n2.cl.RemoveNode(context.Background(), "n3")
	}()
	// Esperar a que n2 haya retenido su petición hacia n1.
	<-n2HitN1
	go func() {
		defer wg.Done()
		_, _ = n1.cl.RemoveNode(context.Background(), "n3")
	}()
	wg.Wait()

	// Dar tiempo a que n1 reciba la respuesta (2, n2) de n2 y procese su ronda.
	time.Sleep(150 * time.Millisecond)

	// Si n1 marcó n2 como confirmado y borró previous, el key_rotate retrasado de n2 dará 404.
	hadPrev := n1.kr.HasPrevious()
	gateOnce.Do(func() { close(releaseN2ToN1) })

	deadline := time.Now().Add(3 * time.Second)
	for n1.kr.CurrentKeyID() != n2.kr.CurrentKeyID() && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if !hadPrev {
		t.Fatalf("QA#1: n1 borró la clave anterior tras recibir un par mayor de n2")
	}
	if n1.kr.CurrentKeyID() != n2.kr.CurrentKeyID() {
		t.Fatalf("QA#1: n1 (%d/%s) y n2 (%d/%s) quedaron partidos",
			n1.kr.Epoch(), n1.kr.RotatedBy(), n2.kr.Epoch(), n2.kr.RotatedBy())
	}
}

// TestQA2_FinishedRotationClearedAfterReadmit reproduce el fallo #2:
// n1 quita n3, termina la rotación, n3 es readmitido y luego n2 rota.
// n1 no debe volver a quitar a n3.
func TestQA2_FinishedRotationClearedAfterReadmit(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n2, n3 := nodes[0], nodes[1], nodes[2]

	if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
		t.Fatalf("RemoveNode(n3): %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for n2.kr.Epoch() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n2.kr.Epoch() != 2 {
		t.Fatalf("n2 no llegó a época 2: %d", n2.kr.Epoch())
	}
	// Esperar a que la rotación de n1 no tenga pendientes.
	deadline = time.Now().Add(3 * time.Second)
	for n1.cl.Status().Rotation != nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	// Readmitir n3.
	inv, err := n1.cl.CreateInvite("n3", n3.url, true)
	if err != nil {
		t.Fatalf("CreateInvite rejoin n3: %v", err)
	}
	if _, err := n3.cl.Rejoin(context.Background(), inv.Code); err != nil {
		t.Fatalf("Rejoin n3: %v", err)
	}
	n1.cl.SyncDigestAll(context.Background())
	n2.cl.SyncDigestAll(context.Background())

	// Crear n4 temporal o simplemente rotar quitando un nodo ficticio: agregamos n4 vía state.
	n4Priv, n4Pub, _ := keyring.GenerateNodeKeyPair()
	_ = n4Priv
	u4 := "https://n4"
	if _, err := n2.cfg.PutLocal(model.KindNode, "n4", model.NodeData{
		URL: &u4, PublicKey: base64.StdEncoding.EncodeToString(n4Pub), Enabled: true,
	}, false); err != nil {
		t.Fatal(err)
	}
	n2.cl.SyncDigestAll(context.Background())
	n1.cl.SyncDigestAll(context.Background())

	// Ahora n2 quita n4 (rotación nueva días después; n3 está activo).
	if _, err := n2.cl.RemoveNode(context.Background(), "n4"); err != nil {
		t.Fatalf("RemoveNode(n4): %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for n1.kr.Epoch() < 3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	// Esperar brevemente por si n1 dispara por error una re-rotación quitando n3.
	time.Sleep(200 * time.Millisecond)

	if _, ok := n1.cfg.Snapshot().NodeByID("n3"); !ok {
		t.Fatalf("QA#2: n1 volvió a quitar a n3 tras una readmisión posterior")
	}
	if n1.kr.Epoch() != 3 {
		t.Fatalf("QA#2: n1 disparó una rotación extra inesperada (época %d)", n1.kr.Epoch())
	}
}

// TestQA3_ConcurrentRemoveSameNode reproduce el fallo #3:
// dos retiros simultáneos en el mismo nodo deben producir épocas distintas y converger.
func TestQA3_ConcurrentRemoveSameNode(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
	n1, n2 := nodes[0], nodes[1]

	var (
		st3, st4   RotationStatus
		err3, err4 error
		wg         sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		st3, err3 = n1.cl.RemoveNode(context.Background(), "n3")
	}()
	go func() {
		defer wg.Done()
		st4, err4 = n1.cl.RemoveNode(context.Background(), "n4")
	}()
	wg.Wait()

	if err3 != nil || err4 != nil {
		t.Fatalf("QA#3: RemoveNode falló: err3=%v err4=%v", err3, err4)
	}
	if st3.Epoch == st4.Epoch {
		t.Fatalf("QA#3: dos retiros simultáneos en n1 usaron la misma época %d", st3.Epoch)
	}
	deadline := time.Now().Add(3 * time.Second)
	for n2.kr.CurrentKeyID() != n1.kr.CurrentKeyID() && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if n2.kr.CurrentKeyID() != n1.kr.CurrentKeyID() {
		t.Fatalf("QA#3: n1 (%d/%s) y n2 (%d/%s) no convergieron",
			n1.kr.Epoch(), n1.kr.CurrentKeyID(), n2.kr.Epoch(), n2.kr.CurrentKeyID())
	}
}

// TestQA4_InitiatorKeyWriteFailureCancelsCleanly reproduce el fallo #4:
// si el iniciador no puede escribir cluster.key, cancela la rotación sin borrar
// el nodo y sin cambiar su clave en memoria.
func TestQA4_InitiatorKeyWriteFailureCancelsCleanly(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n2 := nodes[0], nodes[1]

	origEpoch := n1.kr.Epoch()
	origKeyID := n1.kr.CurrentKeyID()

	// Hacer que SaveFile falle reemplazando el directorio padre de keyPath por un archivo (o ruta inválida).
	badDir := filepath.Join(t.TempDir(), "notadir")
	if err := os.WriteFile(badDir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	n1.cl.keyPath = filepath.Join(badDir, "cluster.key")

	if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err == nil {
		t.Fatal("QA#4: esperaba error al no poder escribir cluster.key")
	}
	if n1.kr.Epoch() != origEpoch || n1.kr.CurrentKeyID() != origKeyID {
		t.Fatalf("QA#4: n1 cambió la clave en memoria pese a fallar cluster.key (epoch %d->%d)", origEpoch, n1.kr.Epoch())
	}
	if _, ok := n1.cfg.Snapshot().NodeByID("n3"); !ok {
		t.Fatal("QA#4: n1 dejó a n3 borrado pese a cancelarse la rotación")
	}
	if n2.kr.Epoch() != origEpoch {
		t.Fatalf("QA#4: n2 cambió de época (%d) pese a cancelarse la rotación", n2.kr.Epoch())
	}
}

// TestQA5_ClearPreviousRequiresReencryptedAndBlocksNewRotation reproduce el fallo #5:
// no borrar clave anterior ni iniciar otra rotación mientras NeedsReencrypt sea true.
func TestQA5_ClearPreviousRequiresReencryptedAndBlocksNewRotation(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n2 := nodes[0], nodes[1]

	// Crear un destino con secreto cifrado con la clave 1.
	dsID, _ := model.GenerateID(model.KindDestination)
	if _, err := n1.cfg.PutLocal(model.KindDestination, dsID, model.DestinationData{
		Name: "Bot", Type: model.DestinationTelegram, Enabled: true,
		Config:  json.RawMessage(`{"chat_id":"-1001"}`),
		Secrets: model.DestinationSecrets{BotToken: "111:SECRET"},
	}, false); err != nil {
		t.Fatal(err)
	}

	// Hacer fallar el recifrado y dejar key2+key1 en n1 con una fila cifrada con la vieja.
	dbPath := filepath.Join(n1.dir, "heraldmesh.db")
	setDestUpdateTrigger(t, dbPath, true)
	key2, _ := keyring.GenerateClusterKey()
	if _, err := n1.kr.Rotate(2, "n1", key2); err != nil {
		t.Fatal(err)
	}
	if err := n1.kr.SaveFile(n1.keyPath); err != nil {
		t.Fatal(err)
	}
	if needs, err := n1.st.NeedsReencrypt(); err != nil || !needs {
		t.Fatalf("preparación: esperaba NeedsReencrypt=true, got=%v err=%v", needs, err)
	}

	// Mientras no se pueda recifrar, no debe iniciarse otra rotación.
	if _, err := n1.cl.RemoveNode(context.Background(), "n3"); !errors.Is(err, ErrReencryptPending) {
		t.Fatalf("QA#5: esperaba ErrReencryptPending mientras no se puede recifrar, obtuve %v", err)
	}
	// Intentar clearPreviousKey directamente tampoco debe borrar la clave anterior.
	n1.cl.clearPreviousKey()
	if !n1.kr.HasPrevious() {
		t.Fatal("QA#5: clearPreviousKey borró la clave anterior pese a quedar datos sin recifrar")
	}
	// Con el disco recuperado, la misma orden recifra primero y sigue.
	setDestUpdateTrigger(t, dbPath, false)
	if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
		t.Fatalf("QA#5: con el disco recuperado RemoveNode debe recifrar y rotar: %v", err)
	}
	if _, err := n1.st.LoadRecords(); err != nil {
		t.Fatalf("QA#5: secretos ilegibles tras rotar: %v", err)
	}
	_ = n2
}

// TestQA6_PreviousKeyKept3MinutesOnReceiverAndRestart reproduce el fallo #6:
// la clave anterior se conserva 3 minutos desde la adopción, también tras reiniciar,
// y luego se borra sola si no queda nada cifrado con ella.
func TestQA6_PreviousKeyKept3MinutesOnReceiverAndRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
		n1, n2 := nodes[0], nodes[1]
		n1.cl.now = time.Now
		n2.cl.now = time.Now
		n1.cl.startedAt = time.Now().UTC().Add(-time.Second)
		n2.cl.startedAt = time.Now().UTC().Add(-time.Second)

		n2.cl.Start(context.Background())
		defer n2.cl.Stop()

		if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		if n2.kr.Epoch() != 2 {
			t.Fatalf("n2 no adoptó época 2: %d", n2.kr.Epoch())
		}
		if !n2.kr.HasPrevious() {
			t.Fatal("QA#6: el receptor debe conservar la clave anterior recién adoptada")
		}

		// Avanzar 2 minutos (< 3 minutos): debe seguir conservándose.
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if !n2.kr.HasPrevious() {
			t.Fatal("QA#6: la clave anterior se borró antes de los 3 minutos")
		}

		// Simular reinicio de n2 antes de cumplir los 3 minutos: RecoverIfNeeded NO debe borrarla.
		if err := n2.cl.RecoverIfNeeded(); err != nil {
			t.Fatalf("RecoverIfNeeded: %v", err)
		}
		if !n2.kr.HasPrevious() {
			t.Fatal("QA#6: RecoverIfNeeded borró la clave anterior aunque la ventana de 3 minutos sigue abierta")
		}

		// Avanzar pasado los 3 minutos: el receptor debe borrarla.
		time.Sleep(65 * time.Second)
		synctest.Wait()
		if n2.kr.HasPrevious() {
			t.Fatal("QA#6: el receptor no borró la clave anterior tras vencer los 3 minutos")
		}
	})
}

// TestQA7_TwoRemovalsWithUnreachableNode reproduce el fallo #7:
// n2 está caído (tiene K1). n1 quita n3 (K2), luego quita n4 (K3).
// Cuando n2 vuelve, debe poder recibir K3 cifrado con K1.
func TestQA7_TwoRemovalsWithUnreachableNode(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
	n1, n2 := nodes[0], nodes[1]
	// Acelerar reintentos de rotación para no esperar 5s reales.
	n1.cl.rotateRetryInterval = 25 * time.Millisecond

	net.isolate("n2")
	if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
		t.Fatalf("RemoveNode(n3): %v", err)
	}
	if _, err := n1.cl.RemoveNode(context.Background(), "n4"); err != nil {
		t.Fatalf("RemoveNode(n4): %v", err)
	}
	if n1.kr.Epoch() != 3 {
		t.Fatalf("esperaba época 3 en n1, obtuve %d", n1.kr.Epoch())
	}

	// Volver a conectar n2: aún tiene K1.
	net.reconnect("n2")

	deadline := time.Now().Add(2 * time.Second)
	for n2.kr.Epoch() < 3 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if n2.kr.Epoch() != 3 || n2.kr.CurrentKeyID() != n1.kr.CurrentKeyID() {
		t.Fatalf("QA#7: n2 (época %d) no recibió la segunda rotación de n1 (época %d)", n2.kr.Epoch(), n1.kr.Epoch())
	}
}

// TestQA8_HandleKeyRotateRequiresRotatedByEqualsSender reproduce el fallo #8.
func TestQA8_HandleKeyRotateRequiresRotatedByEqualsSender(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n2 := nodes[0], nodes[1]

	fakeKey, _ := keyring.GenerateClusterKey()
	nonceB64, dataB64, err := keyring.WrapClusterKey(n1.priv, n2.pub, "n1", "n2", 5, fakeKey)
	if err != nil {
		t.Fatal(err)
	}
	env, _ := makeValidEnvelope(t, n1.kr, "n1", "n2", n2.clock.Now(), OpKeyRotate, KeyRotateRequest{
		Epoch:     5,
		RotatedBy: "n3", // distinto del emisor n1
		Wrapped:   WrappedKey{Nonce: nonceB64, Data: dataB64},
		Records:   n2.cfg.Snapshot().AllRecords(),
	})
	assertIdentical404(t, "QA#8 rotated_by != env.From", postRawEnvelope(t, n2, env))
	if n2.kr.Epoch() != 1 {
		t.Fatalf("QA#8: n2 adoptó una rotación con rotated_by != emisor (época %d)", n2.kr.Epoch())
	}
}

// TestQA9_RejoinClearsRejoinRequiredAndRotationFailed reproduce el fallo #9.
func TestQA9_RejoinClearsRejoinRequiredAndRotationFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
		n1, n2 := nodes[0], nodes[1]
		now := time.Now().UTC()
		n1.clock.Set(now)
		n2.clock.Set(now)
		n1.cl.startedAt = now.Add(-time.Second)
		n2.cl.startedAt = now.Add(-time.Second)

		net.isolate("n2")
		if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2*time.Minute + 15*time.Second)
		n1.clock.Set(time.Now().UTC())
		n2.clock.Set(time.Now().UTC())
		synctest.Wait()

		st := n1.cl.Status()
		if st.Rotation == nil || len(st.Rotation.Failed) != 1 || st.Rotation.Failed[0] != "n2" {
			t.Fatalf("preparación: esperaba n2 en rotation.failed, obtuve %+v", st.Rotation)
		}

		// Reconectar n2 y volver a unirlo.
		net.reconnect("n2")
		inv, err := n1.cl.CreateInvite("n2", n2.url, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n2.cl.Rejoin(context.Background(), inv.Code); err != nil {
			t.Fatalf("Rejoin n2: %v", err)
		}

		st = n1.cl.Status()
		if st.Rotation != nil {
			t.Fatalf("QA#9: rotation debería ser nil tras readmitir a n2, obtuve %+v", st.Rotation)
		}
		for _, w := range st.Warnings {
			if w.Code == "rejoin_required" && w.NodeID != nil && *w.NodeID == "n2" {
				t.Fatalf("QA#9: el aviso rejoin_required de n2 siguió activo tras readmitirlo")
			}
		}
		n1.cl.Stop()
	})
}

// TestQA10_RejoinFromHigherEpochAdoptsClusterKey reproduce el fallo #10.
func TestQA10_RejoinFromHigherEpochAdoptsClusterKey(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]

	// n2 quedó con época 5 y otra clave distinta a la del clúster (época 1).
	staleKey, _ := keyring.GenerateClusterKey()
	if _, err := n2.kr.Rotate(5, "n2", staleKey); err != nil {
		t.Fatal(err)
	}
	if err := n2.kr.SaveFile(n2.keyPath); err != nil {
		t.Fatal(err)
	}

	inv, err := n1.cl.CreateInvite("n2", n2.url, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n2.cl.Rejoin(context.Background(), inv.Code); err != nil {
		t.Fatalf("Rejoin: %v", err)
	}
	if n2.kr.Epoch() != n1.kr.Epoch() || n2.kr.CurrentKeyID() != n1.kr.CurrentKeyID() {
		t.Fatalf("QA#10: n2 no adoptó la clave del clúster (n2=%d/%s, n1=%d/%s)",
			n2.kr.Epoch(), n2.kr.CurrentKeyID(), n1.kr.Epoch(), n1.kr.CurrentKeyID())
	}
	if err := n2.cl.SyncDigestPeer(context.Background(), "n1"); err != nil {
		t.Fatalf("QA#10: tras readmisión n2 no pudo sincronizar con n1: %v", err)
	}
}

// TestQA11_NoUnauthorizedWarningWhileRotationPending reproduce el fallo #11.
func TestQA11_NoUnauthorizedWarningWhileRotationPending(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n2 := nodes[0], nodes[1]

	// Hacer que n2 devuelva 404 en /sync (p. ej. perdió la clave vieja) pero siga respondiendo /health.
	got404 := make(chan struct{}, 4)
	n1.cl.rotateRetryInterval = 200 * time.Millisecond
	net.intercept = func(req *http.Request) (*http.Response, bool) {
		if req.URL.Hostname() == "n2" && req.URL.Path == "/sync" {
			select {
			case got404 <- struct{}{}:
			default:
			}
			return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, true
		}
		return nil, false
	}

	if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
		t.Fatal(err)
	}
	<-got404
	time.Sleep(30 * time.Millisecond)

	// Mientras n2 está pendiente de rotación, no debe emitirse node_unauthorized.
	st := n1.cl.Status()
	for _, w := range st.Warnings {
		if w.Code == "node_unauthorized" && w.NodeID != nil && *w.NodeID == "n2" {
			t.Fatalf("QA#11: no debe avisar node_unauthorized mientras n2 tiene la rotación pendiente")
		}
	}
	_ = n2
}

// TestQA13_ConcurrentLocalEditNotSuppressedByApplyRemote reproduce el fallo #13.
func TestQA13_ConcurrentLocalEditNotSuppressedByApplyRemote(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]
	n1.cl.Start(context.Background())
	defer n1.cl.Stop()

	// Aplicar un cambio remoto y una edición local a la vez: la edición local
	// debe enviarse por config_push sin quedar suprimida por un contador global.
	remoteClientID, _ := model.GenerateID(model.KindClient)
	remoteRec := model.Record{
		Kind:      model.KindClient,
		ID:        remoteClientID,
		Version:   1,
		NodeID:    "n2",
		UpdatedAt: model.FormatTime(n2.clock.Now()),
		Lineage:   []model.LineageEntry{{Version: 1, NodeID: "n2"}},
		Data:      mustMarshalJSON(t, model.ClientData{Name: "Remote", Enabled: true}),
	}
	clID, _ := model.GenerateID(model.KindClient)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 10 {
			n1.cl.applyRemoteRecords([]model.Record{remoteRec})
		}
	}()
	go func() {
		defer wg.Done()
		if _, err := n1.cfg.PutLocal(model.KindClient, clID, model.ClientData{Name: "Local", Enabled: true}, false); err != nil {
			t.Errorf("PutLocal: %v", err)
		}
	}()
	wg.Wait()

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if _, ok := n2.cfg.Snapshot().ClientByID(clID); ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("QA#13: un cambio local concurrente con ApplyRemote no se envió por config_push")
}

func mustMarshalJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestQA14_InvitesClearedAfterRestart reproduce el fallo #14 (N3).
func TestQA14_InvitesClearedAfterRestart(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1")
	n1 := nodes[0]

	if _, err := n1.cl.CreateInvite("n2", "https://n2", false); err != nil {
		t.Fatal(err)
	}
	if len(n1.cl.Status().Invites) != 1 {
		t.Fatal("esperaba 1 invitación activa antes de reiniciar")
	}

	// Simular reinicio creando un nuevo Cluster sobre el mismo Store.
	cl2, err := New(Options{
		NodeID:     "n1",
		Keyring:    n1.kr,
		KeyPath:    n1.keyPath,
		PrivateKey: n1.priv,
		State:      n1.cfg,
		Store:      n1.st,
		Now:        n1.clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := cl2.Status().Invites; len(got) != 0 {
		t.Fatalf("QA#14: tras reiniciar no deben aparecer invitaciones sin usar, obtuve %+v", got)
	}
}

// TestQA15_RemovedNodeCannotInviteOrRemove reproduce el fallo #15.
func TestQA15_RemovedNodeCannotInviteOrRemove(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n3 := nodes[0], nodes[2]

	if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
		t.Fatal(err)
	}
	if !n3.cl.IsRemoved() {
		t.Fatal("n3 debía estar retirado")
	}
	if _, err := n3.cl.CreateInvite("n4", "https://n4", false); err == nil {
		t.Fatal("QA#15: un nodo retirado no debe poder invitar")
	}
	if _, err := n3.cl.RemoveNode(context.Background(), "n2"); err == nil {
		t.Fatal("QA#15: un nodo retirado no debe poder quitar nodos")
	}
}

// TestQA16_DefaultHTTPClientNoRedirectsAndPooling reproduce el fallo #16 (C10).
func TestQA16_DefaultHTTPClientNoRedirectsAndPooling(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1")
	n1 := nodes[0]
	cl, err := New(Options{
		NodeID:     "n1",
		Keyring:    n1.kr,
		KeyPath:    n1.keyPath,
		PrivateKey: n1.priv,
		State:      n1.cfg,
		Store:      n1.st,
	})
	if err != nil {
		t.Fatal(err)
	}
	if cl.httpClient.CheckRedirect == nil {
		t.Fatal("QA#16: el cliente HTTP por defecto no deshabilita redirecciones")
	}
	if tr, ok := cl.httpClient.Transport.(*http.Transport); !ok || tr.MaxIdleConnsPerHost <= 2 {
		t.Fatalf("QA#16: MaxIdleConnsPerHost insuficiente en cliente por defecto: %+v", cl.httpClient.Transport)
	}
}

// TestQA17_ClockSkewPrefersEnvelopeTimestamp reproduce el fallo #17 (C9).
func TestQA17_ClockSkewPrefersEnvelopeTimestamp(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]
	base := n1.clock.Now()

	// Cloudflare pone una cabecera Date desviada +45s, pero el sobre de n2 trae hora exacta.
	net.mu.Lock()
	net.dateOverride["n2"] = base.Add(45 * time.Second)
	net.mu.Unlock()

	if err := n1.cl.SyncDigestPeer(context.Background(), "n2"); err != nil {
		t.Fatalf("SyncDigestPeer: %v", err)
	}
	st := n1.cl.Status()
	for _, w := range st.Warnings {
		if w.Code == "clock_skew" {
			t.Fatalf("QA#17: no debe usar Date de Cloudflare cuando el sobre es válido (%+v)", w)
		}
	}
	// Ahora desviar el reloj real de n2 en +45s manteniendo Date exacta: debe usar el TS del sobre.
	net.mu.Lock()
	net.dateOverride["n2"] = base
	net.mu.Unlock()
	n2.clock.Set(base.Add(45 * time.Second))
	if err := n1.cl.SyncDigestPeer(context.Background(), "n2"); err != nil {
		t.Fatalf("SyncDigestPeer: %v", err)
	}
	st = n1.cl.Status()
	found := false
	for _, w := range st.Warnings {
		if w.Code == "clock_skew" && w.Severity == "warning" {
			found = true
		}
	}
	if !found {
		t.Fatalf("QA#17: debía avisar clock_skew usando el TS del sobre válido, obtuve %+v", st.Warnings)
	}
}

// blockingReader cuenta cuántos cuerpos se están leyendo. Se descuenta al devolver EOF, antes de que
// el servidor pueda ceder el turno, para no contar a la vez al que acaba y al que empieza.
type blockingReader struct {
	active, maxActive *atomic.Int32
	release           chan struct{}
	started, sent     bool
}

func (br *blockingReader) Read(p []byte) (int, error) {
	if !br.started {
		br.started = true
		cur := br.active.Add(1)
		for prev := br.maxActive.Load(); cur > prev && !br.maxActive.CompareAndSwap(prev, cur); prev = br.maxActive.Load() {
		}
	}
	<-br.release
	if br.sent {
		br.active.Add(-1)
		return 0, io.EOF
	}
	br.sent = true
	return copy(p, `{}`), nil
}

// TestQA18_LargeUnauthenticatedBodyConcurrencyLimit reproduce el fallo #18 (C10).
func TestQA18_LargeUnauthenticatedBodyConcurrencyLimit(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1")
	n1 := nodes[0]

	const total = 6
	var active atomic.Int32
	var maxActive atomic.Int32
	release := make(chan struct{})
	var wg sync.WaitGroup

	for range total {
		req := httptest.NewRequest(http.MethodPost, "https://n1/sync", &blockingReader{active: &active, maxActive: &maxActive, release: release})
		req.ContentLength = -1 // longitud desconocida (C10)
		wg.Go(func() { n1.cl.ServeHTTP(httptest.NewRecorder(), req) })
	}

	// Dar un instante para que todas las goroutines lleguen al semáforo/Read.
	time.Sleep(100 * time.Millisecond)
	if got := active.Load(); got != 4 {
		close(release)
		wg.Wait()
		t.Fatalf("QA#18: esperaba exactamente 4 lectores activos en paralelo, obtuve %d", got)
	}
	close(release)
	wg.Wait()

	if maxActive.Load() > 4 {
		t.Fatalf("QA#18: se leyeron %d cuerpos grandes/desconocidos a la vez (máximo 4 según C10)", maxActive.Load())
	}
}
