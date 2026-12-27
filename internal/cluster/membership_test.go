package cluster

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

func readFileStd(path string) ([]byte, error) {
	return os.ReadFile(path)
}

// TestInviteExpired verifica que un código caducado tras 15 minutos con reloj
// simulado es rechazado. El programa de aceptación ejecuta esta prueba por nombre.
func TestInviteExpired(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		net, nodes, _ := newTestClusterNodes(t, "n1")
		n1 := nodes[0]
		n1.clock.Set(time.Now().UTC())
		n1.cl.startedAt = n1.clock.Now().Add(-time.Second)

		inv, err := n1.cl.CreateInvite("n2", "https://n2", false)
		if err != nil {
			t.Fatalf("CreateInvite: %v", err)
		}

		// Avanzar 15 minutos exactos + 1 segundo con reloj simulado.
		time.Sleep(15*time.Minute + time.Second)
		n1.clock.Set(time.Now().UTC())

		_, pub2, err := keyring.GenerateNodeKeyPair()
		if err != nil {
			t.Fatal(err)
		}
		_, err = PerformJoin(context.Background(), net.clientFor("n2"), n1.clock.Now, inv.Code, pub2)
		if !errors.Is(err, ErrJoinFailed) {
			t.Fatalf("esperaba ErrJoinFailed por código caducado, obtuve %v", err)
		}
	})
}

// TestInvitesAndJoinRules verifica N1, N2, N3, N4, N5, N6, N7, N8:
// sin URL pública, URL inválida, usado, anulado, para otro nodo, y dos uniones
// concurrentes con el mismo código donde solo una gana.
func TestInvitesAndJoinRules_N1_to_N8(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1")
	n1 := nodes[0]

	// N1: sin URL pública no se puede invitar.
	if _, err := n1.cfg.EditLocal(model.KindNode, "n1", func(cur model.Record) (any, bool, error) {
		var d model.NodeData
		_ = json.Unmarshal(cur.Data, &d)
		d.URL = nil
		return d, false, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := n1.cl.CreateInvite("n2", "https://n2", false); !errors.Is(err, ErrPublicURLRequired) {
		t.Fatalf("N1: esperaba ErrPublicURLRequired, obtuve %v", err)
	}
	// Restaurar URL pública de n1.
	u1 := "https://n1"
	if _, err := n1.cfg.EditLocal(model.KindNode, "n1", func(cur model.Record) (any, bool, error) {
		var d model.NodeData
		_ = json.Unmarshal(cur.Data, &d)
		d.URL = &u1
		return d, false, nil
	}); err != nil {
		t.Fatal(err)
	}

	// N2: URL inválida en invitación.
	if _, err := n1.cl.CreateInvite("n2", "http://public.example.com", false); err == nil {
		t.Fatal("N2: http:// hacia dominio público debe fallar")
	}

	// Crear un cliente y destino con secreto para comprobar N5.
	clID, _ := model.GenerateID(model.KindClient)
	if _, err := n1.cfg.PutLocal(model.KindClient, clID, model.ClientData{Name: "Prod", Enabled: true}, false); err != nil {
		t.Fatal(err)
	}
	dsID, _ := model.GenerateID(model.KindDestination)
	if _, err := n1.cfg.PutLocal(model.KindDestination, dsID, model.DestinationData{
		Name:    "TG",
		Type:    model.DestinationTelegram,
		Enabled: true,
		Config:  json.RawMessage(`{"chat_id":"-1001"}`),
		Secrets: model.DestinationSecrets{BotToken: "123456:SECRET_BOT_TOKEN"},
	}, false); err != nil {
		t.Fatal(err)
	}

	// N3: una invitación nueva para el mismo nombre anula la anterior.
	invOld, err := n1.cl.CreateInvite("n2", "https://n2", false)
	if err != nil {
		t.Fatal(err)
	}
	invNew, err := n1.cl.CreateInvite("n2", "https://n2", false)
	if err != nil {
		t.Fatal(err)
	}
	_, pub2, _ := keyring.GenerateNodeKeyPair()
	if _, err := PerformJoin(context.Background(), net.clientFor("n2"), n1.clock.Now, invOld.Code, pub2); !errors.Is(err, ErrJoinFailed) {
		t.Fatalf("N3: invitación anulada por otra nueva debe fallar, obtuve %v", err)
	}

	// Dos uniones simultáneas con el mismo código: solo una gana (N4).
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	var winRes JoinClientResult
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, p, _ := keyring.GenerateNodeKeyPair()
			res, jErr := PerformJoin(context.Background(), net.clientFor("n2"), n1.clock.Now, invNew.Code, p)
			if jErr == nil {
				mu.Lock()
				wins++
				winRes = res
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("N4: esperaba exactamente 1 unión ganadora, obtuve %d", wins)
	}
	// N5: respuesta incluye nombre, dirección, clave y secretos.
	if winRes.NodeID != "n2" || winRes.URL != "https://n2" || len(winRes.Key) != 32 {
		t.Fatalf("N5: respuesta join incompleta: %+v", winRes)
	}
	foundSecret := false
	for _, r := range winRes.Records {
		if r.ID == dsID {
			var dd model.DestinationData
			_ = json.Unmarshal(r.Data, &dd)
			if dd.Secrets.BotToken == "123456:SECRET_BOT_TOKEN" {
				foundSecret = true
			}
		}
	}
	if !foundSecret {
		t.Fatal("N5: join no devolvió los secretos del destino")
	}

	// Código ya usado se rechaza.
	if _, err := PerformJoin(context.Background(), net.clientFor("n2"), n1.clock.Now, invNew.Code, pub2); !errors.Is(err, ErrJoinFailed) {
		t.Fatalf("N4: código ya usado debe fallar, obtuve %v", err)
	}

	// N7: no se puede invitar con nombre de nodo activo salvo rejoin:true.
	if _, err := n1.cl.CreateInvite("n2", "https://n2", false); !errors.Is(err, ErrNodeExists) {
		t.Fatalf("N7: esperaba ErrNodeExists sin rejoin, obtuve %v", err)
	}
	invRejoin, err := n1.cl.CreateInvite("n2", "https://n2", true)
	if err != nil {
		t.Fatalf("N7: esperaba permitir readmisión con rejoin:true, obtuve %v", err)
	}

	// Anular invitación: se rechaza.
	invDel, err := n1.cl.CreateInvite("n3", "https://n3", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := n1.cl.DeleteInvite("n3"); err != nil {
		t.Fatal(err)
	}
	_, pub3, _ := keyring.GenerateNodeKeyPair()
	if _, err := PerformJoin(context.Background(), net.clientFor("n3"), n1.clock.Now, invDel.Code, pub3); !errors.Is(err, ErrJoinFailed) {
		t.Fatalf("invitación borrada debe fallar, obtuve %v", err)
	}

	// Código para otro nodo rechazado en Rejoin (N8).
	_, nodes2, _ := newTestClusterNodes(t, "n1", "n3")
	n3 := nodes2[1]
	n3.cl.httpClient = net.clientFor("n3")
	if _, err := n3.cl.Rejoin(context.Background(), invRejoin.Code); !errors.Is(err, ErrInvalidInvite) {
		t.Fatalf("N8: código para n2 usado por n3 debe fallar con ErrInvalidInvite, obtuve %v", err)
	}

	// N6: n1 ya tiene n2 registrado con clave pública.
	if _, ok := n1.cfg.Snapshot().NodeByID("n2"); !ok {
		t.Fatal("N6: n1 debió registrar a n2")
	}

	// G2: los logs no deben contener códigos de invitación, claves ni secretos.
	allLogs := n1.logs.String()
	for _, forbidden := range []string{invOld.Code, invNew.Code, invRejoin.Code, "SECRET_BOT_TOKEN"} {
		if strings.Contains(allLogs, forbidden) {
			t.Fatalf("G2: el log contiene información sensible %q: %s", forbidden, allLogs)
		}
	}
}

// TestRemoveAndRotate verifica N9, N10, N12, N14 y N15:
// el nodo retirado no puede leer la clave nueva, ni enviar operaciones, ni forzar una rotación.
func TestRemoveAndRotate_N9_N10_N12_N14_N15(t *testing.T) {
	t.Parallel()
	_, nodes, oldClusterKey := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n2, n3 := nodes[0], nodes[1], nodes[2]

	// N9: un nodo no puede quitarse a sí mismo.
	if _, err := n1.cl.RemoveNode(context.Background(), "n1"); !errors.Is(err, ErrCannotRemoveSelf) {
		t.Fatalf("N9: esperaba ErrCannotRemoveSelf, obtuve %v", err)
	}

	// Retirar n3 desde n1.
	rotStatus, err := n1.cl.RemoveNode(context.Background(), "n3")
	if err != nil {
		t.Fatalf("RemoveNode(n3): %v", err)
	}
	if rotStatus.Epoch != 2 {
		t.Fatalf("esperaba época 2, obtuve %d", rotStatus.Epoch)
	}

	// Esperar a que n2 reciba la rotación (en memoria es casi inmediato).
	deadline := time.Now().Add(5 * time.Second)
	for n2.kr.Epoch() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n2.kr.Epoch() != 2 {
		t.Fatalf("N10/N12: n2 no adoptó época 2 (tiene %d)", n2.kr.Epoch())
	}

	// N15: n3 debe haber sido avisado de su retiro y dejar de estar operativo.
	if !n3.cl.IsRemoved() {
		t.Fatal("N15: n3 debía marcarse como retirado")
	}
	if n3.cl.IsOperational() {
		t.Fatal("N15: un nodo retirado no debe estar operativo")
	}

	// El nodo retirado (n3) conoce oldClusterKey y su propia clave privada.
	// 1. No puede enviar operaciones a n1 ni n2 con la clave anterior.
	oldKR, _ := keyring.New(1, "n1", oldClusterKey, nil)
	oldEnv, _ := makeValidEnvelope(t, oldKR, "n3", "n1", n1.clock.Now(), OpConfigDigest, ConfigDigestRequest{Entries: []model.DigestEntry{}})
	assertIdentical404(t, "n3 retirado enviando config_digest a n1", postRawEnvelope(t, n1, oldEnv))

	// 2. Tampoco puede enviar operaciones normales con la clave anterior aunque su ID estuviera activo.
	fakeKey, _ := keyring.GenerateClusterKey()
	nonceB64, dataB64, err := keyring.WrapClusterKey(n3.priv, n2.pub, "n3", "n2", 99, fakeKey)
	if err != nil {
		t.Fatal(err)
	}
	forgedRot, _ := makeValidEnvelope(t, oldKR, "n3", "n2", n2.clock.Now(), OpKeyRotate, KeyRotateRequest{
		Epoch:     99,
		RotatedBy: "n3",
		Wrapped:   WrappedKey{Nonce: nonceB64, Data: dataB64},
		Records:   n2.cfg.Snapshot().AllRecords(),
	})
	assertIdentical404(t, "n3 retirado intentando forzar key_rotate en n2", postRawEnvelope(t, n2, forgedRot))

	// 3. No puede abrir un envoltorio X25519 dirigido a n2 aunque conozca oldClusterKey y su propia privada.
	n1NewKey := n1.kr.CurrentKey()
	wNonce, wData, err := keyring.WrapClusterKey(n1.priv, n2.pub, "n1", "n2", 2, n1NewKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := keyring.UnwrapClusterKey(n3.priv, n1.pub, "n1", "n2", 2, wNonce, wData); err == nil {
		t.Fatal("N10: n3 no debe poder abrir el envoltorio dirigido a n2")
	}

	// G2: los logs no contienen ninguna clave.
	oldKeyB64 := base64.StdEncoding.EncodeToString(oldClusterKey)
	newKeyB64 := base64.StdEncoding.EncodeToString(n1NewKey)
	for _, tn := range nodes {
		s := tn.logs.String()
		if strings.Contains(s, oldKeyB64) || strings.Contains(s, newKeyB64) {
			t.Fatalf("G2: el log de %s filtró una clave", tn.id)
		}
	}
}

// TestRotationTimeoutRejoinRequired verifica N11: si un nodo no recibe key_rotate
// en 2 minutos, queda marcado como «debe volver a unirse».
func TestRotationTimeoutRejoinRequired_N11(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
		n1 := nodes[0]
		n1.cl.now = time.Now
		n1.cl.startedAt = time.Now().UTC().Add(-time.Second)
		net.isolate("n2")

		// Quitar n3 mientras n2 está aislado.
		if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
			t.Fatalf("RemoveNode(n3): %v", err)
		}

		// Avanzar más de 2 minutos en tiempo simulado para que expire la ventana de reparto.
		time.Sleep(2*time.Minute + 15*time.Second)
		synctest.Wait()

		st := n1.cl.Status()
		if st.Rotation == nil || len(st.Rotation.Failed) != 1 || st.Rotation.Failed[0] != "n2" {
			t.Fatalf("N11: esperaba n2 en rotation.failed, obtuve %+v", st.Rotation)
		}
		found := false
		for _, w := range st.Warnings {
			if w.Code == "rejoin_required" && w.NodeID != nil && *w.NodeID == "n2" {
				found = true
			}
		}
		if !found {
			t.Fatalf("N11: esperaba aviso rejoin_required para n2, obtuve %+v", st.Warnings)
		}
		n1.cl.Stop()
	})
}

// TestSimultaneousRemovals verifica N13: dos retiros simultáneos en nodos distintos
// terminan con una sola clave y ambos nodos retirados fuera.
func TestSimultaneousRemovals_N13(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4")
	n1, n2, n3, n4 := nodes[0], nodes[1], nodes[2], nodes[3]

	// n1 retira n3 y n2 retira n4 al mismo tiempo.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = n1.cl.RemoveNode(context.Background(), "n3")
	}()
	go func() {
		defer wg.Done()
		_, _ = n2.cl.RemoveNode(context.Background(), "n4")
	}()
	wg.Wait()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		n1.cl.SyncDigestAll(context.Background())
		n2.cl.SyncDigestAll(context.Background())
		sameKey := n1.kr.CurrentKeyID() == n2.kr.CurrentKeyID()
		_, n3InN1 := n1.cfg.Snapshot().NodeByID("n3")
		_, n4InN1 := n1.cfg.Snapshot().NodeByID("n4")
		_, n3InN2 := n2.cfg.Snapshot().NodeByID("n3")
		_, n4InN2 := n2.cfg.Snapshot().NodeByID("n4")
		noPending := n1.cl.Status().Rotation == nil && n2.cl.Status().Rotation == nil
		if sameKey && noPending && !n3InN1 && !n4InN1 && !n3InN2 && !n4InN2 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	if n1.kr.CurrentKeyID() != n2.kr.CurrentKeyID() {
		t.Fatalf("N13: n1 (%s/%d) y n2 (%s/%d) no convergieron a la misma clave",
			n1.kr.CurrentKeyID(), n1.kr.Epoch(), n2.kr.CurrentKeyID(), n2.kr.Epoch())
	}
	for _, survivor := range []*testNode{n1, n2} {
		for _, removed := range []string{n3.id, n4.id} {
			if _, ok := survivor.cfg.Snapshot().NodeByID(removed); ok {
				t.Fatalf("N13: %s debería figurar retirado en %s", removed, survivor.id)
			}
		}
	}
}

// TestDisabledAndUnauthorizedNode verifica N16 y N17.
func TestDisabledAndUnauthorizedNode_N16_N17(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]

	// N16: deshabilitar n1 -> no operativo para /notify, pero sigue sincronizando config.
	if _, err := n1.cfg.EditLocal(model.KindNode, "n1", func(cur model.Record) (any, bool, error) {
		var d model.NodeData
		_ = json.Unmarshal(cur.Data, &d)
		d.Enabled = false
		return d, false, nil
	}); err != nil {
		t.Fatal(err)
	}
	if n1.cl.IsOperational() || !n1.cl.IsDisabled() {
		t.Fatal("N16: nodo deshabilitado no debe estar operativo")
	}
	if st := n1.cl.Status(); st.State != "disabled" {
		t.Fatalf("N16: esperaba state=disabled, obtuve %s", st.State)
	}
	clID, _ := model.GenerateID(model.KindClient)
	rec, _ := n1.cfg.PutLocal(model.KindClient, clID, model.ClientData{Name: "SyncEvenDisabled", Enabled: true}, false)
	n1.cl.PushRecords(context.Background(), []model.Record{rec})
	if _, ok := n2.cfg.Snapshot().ClientByID(clID); !ok {
		t.Fatal("N16: nodo deshabilitado debe seguir sincronizando configuración")
	}

	// N17: n2 responde 200 en /health pero 404 en /sync (p. ej. clave distinta).
	wrongKey, _ := keyring.GenerateClusterKey()
	_, _ = n2.kr.Rotate(5, "n2", wrongKey)
	if err := n1.cl.SyncDigestPeer(context.Background(), "n2"); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("N17: esperaba ErrUnauthorized, obtuve %v", err)
	}
	st := n1.cl.Status()
	found := false
	for _, w := range st.Warnings {
		if w.Code == "node_unauthorized" && w.NodeID != nil && *w.NodeID == "n2" {
			found = true
		}
	}
	if !found {
		t.Fatalf("N17: esperaba aviso node_unauthorized para n2, obtuve %+v", st.Warnings)
	}
}

// TestCrashDuringRotationRecovery verifica N14: si el proceso se corta tras
// guardar cluster.key con la clave nueva y la anterior (antes de recifrar SQLite),
// al arrancar el nodo sigue leyendo sus secretos y completa el recifrado.
func TestCrashDuringRotationRecovery_N14(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	keyPath := filepath.Join(dir, keyring.FileName)
	dbPath := filepath.Join(dir, store.DBFileName)

	key1, _ := keyring.GenerateClusterKey()
	kr1, _ := keyring.New(1, "n1", key1, nil)
	if err := kr1.SaveFile(keyPath); err != nil {
		t.Fatal(err)
	}
	priv, _, _ := keyring.GenerateNodeKeyPair()
	st1, err := store.Open(store.Options{Path: dbPath, Keyring: kr1})
	if err != nil {
		t.Fatal(err)
	}
	privEnc, _ := kr1.Encrypt("local", priv)
	if err := st1.SaveLocal(model.LocalState{NodeID: "n1", PrivateKeyEnc: privEnc, HistoryDays: 30}); err != nil {
		t.Fatal(err)
	}
	dsID, _ := model.GenerateID(model.KindDestination)
	dsRec := model.Record{
		Kind: model.KindDestination, ID: dsID, Version: 1, NodeID: "n1",
		UpdatedAt: model.FormatTime(time.Now().UTC()),
		Lineage:   []model.LineageEntry{{Version: 1, NodeID: "n1"}},
		Data: func() json.RawMessage {
			b, _ := model.MarshalData(model.DestinationData{
				Name: "Bot", Type: model.DestinationTelegram, Enabled: true,
				Config:  json.RawMessage(`{"chat_id":"-1001"}`),
				Secrets: model.DestinationSecrets{BotToken: "999:TOP_SECRET"},
			})
			return b
		}(),
	}
	if err := st1.SaveRecords([]model.Record{dsRec}); err != nil {
		t.Fatal(err)
	}
	_ = st1.Close()

	// Simular corte justo después de guardar cluster.key con (key2, key1).
	key2, _ := keyring.GenerateClusterKey()
	krCrash, _ := keyring.New(2, "n1", key2, key1)
	if err := krCrash.SaveFile(keyPath); err != nil {
		t.Fatal(err)
	}

	// Reabrir como un arranque nuevo.
	krLoaded, err := keyring.LoadFile(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	st2, err := store.Open(store.Options{Path: dbPath, Keyring: krLoaded})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if err := store.CheckConsistency(dir, krLoaded); err != nil {
		t.Fatalf("N14: CheckConsistency debe pasar con clave nueva+anterior: %v", err)
	}
	recs, err := st2.LoadRecords()
	if err != nil {
		t.Fatalf("N14: debe seguir leyendo secretos con la clave anterior: %v", err)
	}
	cfg := state.New("n1", st2, recs, nil)
	cl, err := New(Options{NodeID: "n1", Keyring: krLoaded, KeyPath: keyPath, PrivateKey: priv, State: cfg, Store: st2})
	if err != nil {
		t.Fatal(err)
	}
	if err := cl.RecoverIfNeeded(); err != nil {
		t.Fatalf("N14: RecoverIfNeeded falló: %v", err)
	}
	if !krLoaded.HasPrevious() {
		t.Fatal("N14: la clave anterior debe conservarse durante la ventana de 3 minutos aunque ya se haya recifrado")
	}
	if needs, _ := st2.NeedsReencrypt(); needs {
		t.Fatal("N14: no deberían quedar registros sin recifrar")
	}
	// Tras vencer la ventana de 3 minutos desde la adopción, debe limpiarse.
	krLoaded.SetPreviousAdoptedAt(time.Now().UTC().Add(-4 * time.Minute))
	if err := cl.RecoverIfNeeded(); err != nil {
		t.Fatalf("N14: segundo RecoverIfNeeded falló: %v", err)
	}
	if krLoaded.HasPrevious() {
		t.Fatal("N14: tras completar el recifrado y vencer los 3 minutos debe limpiarse la clave anterior")
	}
}

// TestThreeNodesRandomEditsConverge verifica que tres nodos con ediciones al
// azar y red intermitente con semilla fija terminan con exactamente el mismo estado.
func TestThreeNodesRandomEditsConverge(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(42))
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	ctx := context.Background()

	// Crear un pool fijo de clientes para provocar ediciones concurrentes y conflictos.
	clientIDs := make([]string, 5)
	for i := range clientIDs {
		clientIDs[i] = fmt.Sprintf("cl_%032x", i+1)
	}

	for step := range 40 {
		// Cortar o restaurar un enlace al azar.
		a := nodes[rng.Intn(len(nodes))].id
		b := nodes[rng.Intn(len(nodes))].id
		if a != b {
			if rng.Intn(2) == 0 {
				net.cut(a, b)
			} else {
				net.heal(a, b)
			}
		}

		// Edición o borrado local al azar.
		tn := nodes[rng.Intn(len(nodes))]
		cid := clientIDs[rng.Intn(len(clientIDs))]
		del := rng.Intn(8) == 0
		data := model.ClientData{Name: fmt.Sprintf("Cliente-%s-%d", tn.id, step), Enabled: rng.Intn(2) == 0}
		if rec, err := tn.cfg.PutLocal(model.KindClient, cid, data, del); err == nil {
			tn.cl.PushRecords(ctx, []model.Record{rec})
		}

		if step%5 == 0 {
			for _, x := range nodes {
				x.cl.SyncDigestAll(ctx)
			}
		}
	}

	// Curar toda la red y sincronizar dos rondas de digest.
	for _, a := range nodes {
		for _, b := range nodes {
			if a.id != b.id {
				net.heal(a.id, b.id)
			}
		}
	}
	for range 3 {
		for _, x := range nodes {
			x.cl.SyncDigestAll(ctx)
		}
	}

	baseDigest := nodes[0].cfg.Snapshot().DigestEntries()
	for _, other := range nodes[1:] {
		got := other.cfg.Snapshot().DigestEntries()
		if len(got) != len(baseDigest) {
			t.Fatalf("convergencia fallida: %s tiene %d registros, %s tiene %d", other.id, len(got), nodes[0].id, len(baseDigest))
		}
		for i := range baseDigest {
			if got[i] != baseDigest[i] {
				t.Fatalf("diferencia en registro %d entre %s (%+v) y %s (%+v)", i, other.id, got[i], nodes[0].id, baseDigest[i])
			}
		}
	}
}

func TestHandlePeer404UnreachableWhenHealthFails(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1 := nodes[0]
	net.intercept = func(req *http.Request) (*http.Response, bool) {
		if req.URL.Path == "/sync" {
			return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, true
		}
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: http.NoBody}, true
	}
	_ = n1.cl.SyncDigestPeer(context.Background(), "n2")
	st := n1.cl.Status()
	for _, ns := range st.Nodes {
		if ns.ID == "n2" && ns.Status != "unreachable" {
			t.Fatalf("esperaba unreachable si /health también falla, obtuve %s", ns.Status)
		}
	}
}

// TestRejoinWithCodeForAnotherNode_N8 comprueba que un código para otro nombre se rechaza sin
// usarlo: el nodo que invita no da de alta ese nombre y la invitación sigue sirviendo a su dueño.
func TestRejoinWithCodeForAnotherNode_N8(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]

	inv, err := n1.cl.CreateInvite("n3", "https://n3", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n2.cl.Rejoin(context.Background(), inv.Code); !errors.Is(err, ErrInvalidInvite) {
		t.Fatalf("esperaba ErrInvalidInvite, obtuve %v", err)
	}
	if _, exists := n1.cfg.Snapshot().NodeByID("n3"); exists {
		t.Fatal("n1 dio de alta n3 con la clave pública de n2")
	}
	_, pub3, err := keyring.GenerateNodeKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PerformJoin(context.Background(), net.clientFor("n3"), n1.clock.Now, inv.Code, pub3); err != nil {
		t.Fatalf("la invitación debía seguir sirviendo a n3: %v", err)
	}
}
