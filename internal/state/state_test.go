package state

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

type memStore struct {
	mu        sync.Mutex
	failSave  bool
	records   []model.Record
	conflicts []model.Conflict
}

func (m *memStore) SaveRecords(recs []model.Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failSave {
		return errors.New("disco fallando")
	}
	m.records = append(m.records, recs...)
	return nil
}

func (m *memStore) SaveConflict(c model.Conflict) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failSave {
		return errors.New("disco fallando")
	}
	m.conflicts = append(m.conflicts, c)
	return nil
}

func TestLocalEditAndDiskFailure_R3_R9_R10(t *testing.T) {
	t.Parallel()
	ms := &memStore{}
	st := New("n1", ms, nil, func() time.Time { return time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC) })

	var notified int
	unsub := st.Subscribe(func(changed []model.Record) { notified += len(changed) })
	defer unsub()

	cid, _ := model.GenerateID(model.KindClient)
	rec, err := st.PutLocal(model.KindClient, cid, model.ClientData{Name: "Srv", Enabled: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Version != 1 || rec.NodeID != "n1" || len(rec.Lineage) != 1 || notified != 1 {
		t.Fatalf("edición inicial inesperada: rec=%+v notified=%d", rec, notified)
	}

	// R9: si el disco falla, la edición local devuelve error y NO cambia memoria.
	ms.mu.Lock()
	ms.failSave = true
	ms.mu.Unlock()

	if _, err := st.PutLocal(model.KindClient, cid, model.ClientData{Name: "Cambio", Enabled: true}, false); err == nil {
		t.Fatal("R9: debía fallar si SQLite falla")
	}
	cv, ok := st.Snapshot().ClientByID(cid)
	if !ok || cv.Data.Name != "Srv" {
		t.Fatalf("R9: memoria no debía cambiar tras fallo de disco: %+v", cv)
	}

	// R10: un cambio remoto SÍ se aplica en memoria aunque falle SQLite.
	remData, _ := model.MarshalData(model.ClientData{Name: "Remoto", Enabled: true})
	rem := model.Record{
		Kind:      model.KindClient,
		ID:        cid,
		Version:   2,
		NodeID:    "n2",
		UpdatedAt: model.FormatTime(time.Now()),
		Lineage:   []model.LineageEntry{{Version: 1, NodeID: "n1"}, {Version: 2, NodeID: "n2"}},
		Data:      remData,
	}
	acc, _, _, pErr := st.ApplyRemote([]model.Record{rem})
	if pErr == nil {
		t.Fatal("R10: esperaba error de persistencia reportado")
	}
	if len(acc) != 1 {
		t.Fatalf("R10: debía aplicar en memoria: acc=%d", len(acc))
	}
	cv, _ = st.Snapshot().ClientByID(cid)
	if cv.Data.Name != "Remoto" {
		t.Fatalf("R10: snapshot debía reflejar Remoto, obtuve %q", cv.Data.Name)
	}
}

func TestCascadeAndLookup_R7_R13_M6_L5(t *testing.T) {
	t.Parallel()
	st := New("n1", nil, nil, time.Now)

	cid, _ := model.GenerateID(model.KindClient)
	tid, _ := model.GenerateID(model.KindToken)
	did, _ := model.GenerateID(model.KindDestination)
	rid, _ := model.GenerateID(model.KindRoute)
	_, prefix, hash, _ := model.GenerateTokenSecret()
	tgCfg, _ := json.Marshal(model.TelegramConfig{ChatID: "-100"})

	if _, err := st.PutLocal(model.KindClient, cid, model.ClientData{Name: "C", Enabled: true}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutLocal(model.KindToken, tid, model.TokenData{ClientID: cid, Hash: hash, Prefix: prefix, RateLimit: 60, Enabled: true}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutLocal(model.KindDestination, did, model.DestinationData{Name: "D", Type: model.DestinationTelegram, Enabled: true, Config: tgCfg, Secrets: model.DestinationSecrets{BotToken: "t"}}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutLocal(model.KindRoute, rid, model.RouteData{TokenID: tid, Category: "alertas", DestinationID: did}, false); err != nil {
		t.Fatal(err)
	}

	// R13 y M6: consultas por hash y categoría sin fallback.
	if _, ok := st.Snapshot().TokenByHash(hash); !ok {
		t.Fatal("TokenByHash debía encontrar el token activo")
	}
	if got := st.Snapshot().DestinationsFor(tid, "alertas"); len(got) != 1 {
		t.Fatalf("esperaba 1 destino, obtuve %d", len(got))
	}
	if got := st.Snapshot().DestinationsFor(tid, "otra"); len(got) != 0 {
		t.Fatalf("M6: categoría sin ruta no debe caer a defecto, obtuve %d", len(got))
	}

	// R13: cliente deshabilitado invalida el token.
	if _, err := st.PutLocal(model.KindClient, cid, model.ClientData{Name: "C", Enabled: false}, false); err != nil {
		t.Fatal(err)
	}
	if _, ok := st.Snapshot().TokenByHash(hash); ok {
		t.Fatal("R13: token de cliente deshabilitado debe ser inválido")
	}

	// R7: borrar cliente en cascada borra token y ruta.
	changed, err := st.DeleteClientCascade(cid)
	if err != nil {
		t.Fatal(err)
	}
	if len(changed) != 3 {
		t.Fatalf("R7: esperaba 3 registros borrados en cascada, obtuve %d", len(changed))
	}
	if got := st.Snapshot().DestinationsFor(tid, "alertas"); len(got) != 0 {
		t.Fatal("R7: ruta hacia token/cliente borrado debe ignorarse")
	}

	// L5: orden circular de nodos habilitados desde uno dado.
	pub := base64.StdEncoding.EncodeToString(make([]byte, 32))
	for _, nid := range []string{"n1", "n2", "n3"} {
		u := "https://" + nid + ".ejemplo.com"
		if _, err := st.PutLocal(model.KindNode, nid, model.NodeData{URL: &u, PublicKey: pub, Enabled: true}, false); err != nil {
			t.Fatal(err)
		}
	}
	order := st.Snapshot().EnabledNodesCircular("n2")
	if len(order) != 2 || order[0].Record.ID != "n3" || order[1].Record.ID != "n1" {
		t.Fatalf("L5: orden circular inesperado desde n2: %+v", order)
	}

	// L5 y N16: el orden sigue siendo circular desde un dueño que ya no está habilitado.
	if _, err := st.PutLocal(model.KindNode, "n2", model.NodeData{PublicKey: pub, Enabled: false}, false); err != nil {
		t.Fatal(err)
	}
	for from, want := range map[string]string{"n2": "n3", "n0": "n1", "n9": "n1"} {
		order := st.Snapshot().EnabledNodesCircular(from)
		if len(order) != 2 || order[0].Record.ID != want {
			t.Fatalf("L5: orden circular inesperado desde %s: %+v", from, order)
		}
	}
}

func TestConflictDetection_R8(t *testing.T) {
	t.Parallel()
	// R8: si el perdedor no está en el linaje del ganador, se registra conflicto sin secretos.
	st := New("n1", nil, nil, time.Now)
	did, _ := model.GenerateID(model.KindDestination)
	cfg, _ := json.Marshal(model.TelegramConfig{ChatID: "-100"})
	if _, err := st.PutLocal(model.KindDestination, did, model.DestinationData{
		Name: "Ops A", Type: model.DestinationTelegram, Enabled: true, Config: cfg,
		Secrets: model.DestinationSecrets{BotToken: "secreto-a"},
	}, false); err != nil {
		t.Fatal(err)
	}

	dataB, _ := model.MarshalData(model.DestinationData{
		Name: "Ops B", Type: model.DestinationTelegram, Enabled: true, Config: cfg,
		Secrets: model.DestinationSecrets{BotToken: "secreto-b"},
	})
	rem := model.Record{
		Kind:      model.KindDestination,
		ID:        did,
		Version:   1,
		NodeID:    "n2",
		UpdatedAt: model.FormatTime(time.Now()),
		Lineage:   []model.LineageEntry{{Version: 1, NodeID: "n2"}},
		Data:      dataB,
	}
	_, _, conflicts, _ := st.ApplyRemote([]model.Record{rem})
	if len(conflicts) != 1 {
		t.Fatalf("R8: esperaba 1 conflicto, obtuve %d", len(conflicts))
	}
	c := conflicts[0]
	if c.WinnerNode != "n2" || c.LoserNode != "n1" {
		t.Fatalf("ganador/perdedor inesperados: %+v", c)
	}
	raw, _ := json.Marshal(c.Discarded)
	if string(raw) != `{"name":"Ops A"}` {
		t.Fatalf("R8: campos descartados inesperados (no deben incluir secretos): %s", raw)
	}
}

func TestMergePropertiesThreeNodes_R4_R5(t *testing.T) {
	t.Parallel()
	// R4, R5: propiedad de convergencia y no resurrección de borrados (salvo nodos)
	// sobre miles de historias aleatorias entregadas en distinto orden y con repeticiones.
	rng := rand.New(rand.NewPCG(42, 99))
	nodes := []string{"n1", "n2", "n3"}

	for iter := 0; iter < 1500; iter++ {
		var kind model.Kind
		var id string
		switch iter % 3 {
		case 0:
			kind = model.KindClient
			id = fmt.Sprintf("cl_%032x", iter)
		case 1:
			kind = model.KindToken
			id = fmt.Sprintf("tk_%032x", iter)
		default:
			kind = model.KindNode
			id = "n2"
		}

		// Generar entre 4 y 10 eventos distintos (cada par (versión, nodo) representa una edición única).
		nEvents := 4 + rng.IntN(7)
		events := make([]model.Record, 0, nEvents)
		seenPair := make(map[string]struct{}, nEvents)
		hasDeleted := false
		for len(events) < nEvents {
			ver := int64(1 + rng.IntN(6))
			author := nodes[rng.IntN(len(nodes))]
			pairKey := fmt.Sprintf("%d:%s", ver, author)
			if _, dup := seenPair[pairKey]; dup {
				continue
			}
			seenPair[pairKey] = struct{}{}
			e := len(events)
			del := rng.IntN(4) == 0
			if del {
				hasDeleted = true
			}
			var raw json.RawMessage
			switch kind {
			case model.KindClient:
				raw, _ = model.MarshalData(model.ClientData{Name: fmt.Sprintf("c-%d", e), Enabled: !del})
			case model.KindToken:
				raw, _ = model.MarshalData(model.TokenData{
					ClientID: "cl_0123456789abcdef0123456789abcdef",
					Hash:     fmt.Sprintf("%064x", e+1),
					Prefix:   "nt_abcd", RateLimit: 60, Enabled: !del,
				})
			case model.KindNode:
				raw, _ = model.MarshalData(model.NodeData{Enabled: !del})
			}
			rec := model.Record{
				Kind:      kind,
				ID:        id,
				Version:   ver,
				NodeID:    author,
				UpdatedAt: "2026-12-26T10:00:00.000Z",
				Deleted:   del,
				Lineage:   []model.LineageEntry{{Version: ver, NodeID: author}},
				Data:      raw,
			}
			if del {
				rec, _ = model.SanitizeTombstone(rec)
			}
			events = append(events, rec)
		}

		// Aplicar los mismos eventos (con duplicados) en orden distinto en 3 nodos.
		states := [3]*State{
			New("n1", nil, nil, time.Now),
			New("n2", nil, nil, time.Now),
			New("n3", nil, nil, time.Now),
		}
		for s := 0; s < 3; s++ {
			stream := make([]model.Record, 0, len(events)*2)
			stream = append(stream, events...)
			// Añadir repeticiones aleatorias.
			for r := 0; r < len(events); r++ {
				stream = append(stream, events[rng.IntN(len(events))])
			}
			rng.Shuffle(len(stream), func(i, j int) { stream[i], stream[j] = stream[j], stream[i] })
			states[s].ApplyRemote(stream)
		}

		r0, ok0 := states[0].Snapshot().Record(kind, id)
		r1, ok1 := states[1].Snapshot().Record(kind, id)
		r2, ok2 := states[2].Snapshot().Record(kind, id)
		if !ok0 || !ok1 || !ok2 {
			t.Fatalf("iter %d: falta registro en algún nodo", iter)
		}
		if r0.Version != r1.Version || r1.Version != r2.Version ||
			r0.NodeID != r1.NodeID || r1.NodeID != r2.NodeID ||
			r0.Deleted != r1.Deleted || r1.Deleted != r2.Deleted {
			t.Fatalf("R4 iter %d: los tres nodos no convergieron: %+v | %+v | %+v", iter, r0, r1, r2)
		}
		if kind != model.KindNode && hasDeleted && !r0.Deleted {
			t.Fatalf("R5 iter %d: registro borrado de %s revivió: %+v", iter, kind, r0)
		}
	}
}

func TestRespondDigest(t *testing.T) {
	t.Parallel()
	stA := New("n1", nil, nil, time.Now)
	stB := New("n2", nil, nil, time.Now)

	c1, _ := model.GenerateID(model.KindClient)
	c2, _ := model.GenerateID(model.KindClient)
	_, _ = stA.PutLocal(model.KindClient, c1, model.ClientData{Name: "A", Enabled: true}, false)
	_, _ = stB.PutLocal(model.KindClient, c2, model.ClientData{Name: "B", Enabled: true}, false)

	send, want := stA.RespondDigest(stB.Snapshot().DigestEntries())
	if len(send) != 1 || send[0].ID != c1 {
		t.Fatalf("send inesperado: %+v", send)
	}
	if len(want) != 1 || want[0].ID != c2 {
		t.Fatalf("want inesperado: %+v", want)
	}
}

func TestConcurrentReadsAndEdits_R11(t *testing.T) {
	t.Parallel()
	// R11: lecturas concurrentes del snapshot mientras se realizan ediciones.
	st := New("n1", nil, nil, time.Now)
	cid, _ := model.GenerateID(model.KindClient)
	_, _ = st.PutLocal(model.KindClient, cid, model.ClientData{Name: "Init", Enabled: true}, false)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					snap := st.Snapshot()
					if _, ok := snap.ClientByID(cid); !ok {
						t.Errorf("cliente desapareció durante lectura concurrente")
					}
					_ = snap.DigestEntries()
				}
			}
		}()
	}

	for i := 0; i < 50; i++ {
		if _, err := st.PutLocal(model.KindClient, cid, model.ClientData{Name: fmt.Sprintf("v%d", i), Enabled: true}, false); err != nil {
			close(stop)
			wg.Wait()
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
}

func TestSnapshotImmutability_R11(t *testing.T) {
	t.Parallel()
	// R11: modificar los valores devueltos por cualquier consulta de Snapshot
	// no debe mutar el estado en memoria compartido.
	st := New("n1", nil, nil, time.Now)
	cid, _ := model.GenerateID(model.KindClient)
	tid, _ := model.GenerateID(model.KindToken)
	did, _ := model.GenerateID(model.KindDestination)
	rid, _ := model.GenerateID(model.KindRoute)
	_, prefix, hash, _ := model.GenerateTokenSecret()
	tgCfg, _ := json.Marshal(model.TelegramConfig{ChatID: "-100123"})
	u := "https://n1.ejemplo.com"
	pub := base64.StdEncoding.EncodeToString(make([]byte, 32))

	_, _ = st.PutLocal(model.KindNode, "n1", model.NodeData{URL: &u, PublicKey: pub, Enabled: true}, false)
	_, _ = st.PutLocal(model.KindClient, cid, model.ClientData{Name: "C", Enabled: true}, false)
	_, _ = st.PutLocal(model.KindToken, tid, model.TokenData{ClientID: cid, Hash: hash, Prefix: prefix, RateLimit: 60, Enabled: true}, false)
	_, _ = st.PutLocal(model.KindDestination, did, model.DestinationData{Name: "D", Type: model.DestinationTelegram, Enabled: true, Config: tgCfg, Secrets: model.DestinationSecrets{BotToken: "tok"}}, false)
	_, _ = st.PutLocal(model.KindRoute, rid, model.RouteData{TokenID: tid, Category: "a", DestinationID: did}, false)

	snap := st.Snapshot()

	// Intentar mutar TokenByHash.
	tv, ok := snap.TokenByHash(hash)
	if !ok {
		t.Fatal("esperaba encontrar token")
	}
	tv.Record.Lineage[0].Version = 999
	tv.Record.Data[0] = 'X'

	// Intentar mutar DestinationsFor.
	dests := snap.DestinationsFor(tid, "a")
	if len(dests) != 1 {
		t.Fatal("esperaba 1 destino")
	}
	dests[0].Record.Lineage[0].Version = 888
	dests[0].Record.Data[0] = 'Y'
	dests[0].Data.Config[0] = 'Z'

	// Intentar mutar NodeByID URL.
	nv, ok := snap.NodeByID("n1")
	if !ok || nv.Data.URL == nil {
		t.Fatal("esperaba nodo n1 con URL")
	}
	*nv.Data.URL = "https://corrompido.ejemplo.com"

	// Verificar que el snapshot sigue intacto.
	tv2, _ := snap.TokenByHash(hash)
	if tv2.Record.Lineage[0].Version != 1 || tv2.Record.Data[0] == 'X' {
		t.Fatalf("R11: TokenByHash permitió mutar snapshot: %+v", tv2.Record)
	}
	dests2 := snap.DestinationsFor(tid, "a")
	if dests2[0].Record.Lineage[0].Version != 1 || dests2[0].Record.Data[0] == 'Y' || dests2[0].Data.Config[0] == 'Z' {
		t.Fatalf("R11: DestinationsFor permitió mutar snapshot: cfg=%q lineage=%+v", string(dests2[0].Data.Config), dests2[0].Record.Lineage)
	}
	nv2, _ := snap.NodeByID("n1")
	if *nv2.Data.URL != "https://n1.ejemplo.com" {
		t.Fatalf("R11: NodeByID permitió mutar URL del snapshot: %q", *nv2.Data.URL)
	}
}

func TestMergeTrimmedLineageAndRevoke_R2_R4_R5_R8(t *testing.T) {
	t.Parallel()
	// R4, R5, R8: con linajes recortados a 16 pares y una revocación simultánea
	// frente a ediciones posteriores de versión mucho mayor en otro nodo, el
	// token no revive y los tres nodos convergen en cualquier orden y repeticiones.
	tid, _ := model.GenerateID(model.KindToken)
	cid, _ := model.GenerateID(model.KindClient)
	_, prefix, hash, _ := model.GenerateTokenSecret()
	now := "2026-12-26T10:00:00.000Z"

	mkToken := func(ver int64, node string, lin []model.LineageEntry, del bool, rl int) model.Record {
		d := model.TokenData{ClientID: cid, Hash: hash, Prefix: prefix, RateLimit: rl, Enabled: !del}
		raw, _ := model.MarshalData(d)
		rec := model.Record{Kind: model.KindToken, ID: tid, Version: ver, NodeID: node, UpdatedAt: now, Deleted: del, Lineage: lin, Data: raw}
		if del {
			rec, _ = model.SanitizeTombstone(rec)
		}
		return rec
	}

	// Base v1 -> rama n2 avanza hasta v25 (linaje recortado a 16 pares: v10..v25).
	linB := []model.LineageEntry{{Version: 1, NodeID: "n1"}}
	var branchB []model.Record
	branchB = append(branchB, mkToken(1, "n1", linB, false, 60))
	for v := int64(2); v <= 25; v++ {
		linB = model.AppendLineage(linB, model.LineageEntry{Version: v, NodeID: "n2"})
		branchB = append(branchB, mkToken(v, "n2", linB, false, int(60+v)))
	}
	// Rama n1 revoca en v2 (mucho menor que v25).
	linRev := model.AppendLineage([]model.LineageEntry{{Version: 1, NodeID: "n1"}}, model.LineageEntry{Version: 2, NodeID: "n1"})
	revoked := mkToken(2, "n1", linRev, true, 60)

	all := append(append([]model.Record{}, branchB...), revoked)
	rng := rand.New(rand.NewPCG(7, 13))
	states := [3]*State{New("n1", nil, nil, time.Now), New("n2", nil, nil, time.Now), New("n3", nil, nil, time.Now)}
	for i := range states {
		stream := make([]model.Record, 0, len(all)*2)
		stream = append(stream, all...)
		stream = append(stream, all...)
		rng.Shuffle(len(stream), func(a, b int) { stream[a], stream[b] = stream[b], stream[a] })
		states[i].ApplyRemote(stream)
	}
	for i, s := range states {
		rec, ok := s.Snapshot().Record(model.KindToken, tid)
		if !ok || !rec.Deleted || rec.Version != 2 || rec.NodeID != "n1" {
			t.Fatalf("R5 nodo %d: revocación no ganó a v25 con linaje recortado: ok=%v rec=%+v", i, ok, rec)
		}
	}

	// R8: reenviar el mismo registro perdedor no debe duplicar conflictos.
	stC := New("n1", nil, []model.Record{revoked}, time.Now)
	_, _, c1, _ := stC.ApplyRemote([]model.Record{branchB[len(branchB)-1]})
	_, _, c2, _ := stC.ApplyRemote([]model.Record{branchB[len(branchB)-1]})
	if len(c1) != 1 || len(c2) != 1 {
		t.Fatalf("R8: esperaba 1 conflicto en cada llegada, c1=%d c2=%d", len(c1), len(c2))
	}
	if c1[0].ID != c2[0].ID {
		t.Fatalf("R8: el mismo conflicto debería tener ID idempotente, obtuve %q y %q", c1[0].ID, c2[0].ID)
	}
}

func TestApplyRemoteRejectsCorruptAndDedupes_R4_R8(t *testing.T) {
	t.Parallel()
	st := New("n1", nil, nil, time.Now)
	cid, _ := model.GenerateID(model.KindClient)

	// Registro corrupto (NodeID vacío y JSON inválido) no debe contaminar memoria.
	bad := model.Record{Kind: model.KindClient, ID: cid, Version: 1, NodeID: "", UpdatedAt: model.FormatTime(time.Now()), Data: json.RawMessage(`{bad`)}
	acc, _, _, _ := st.ApplyRemote([]model.Record{bad})
	if len(acc) != 0 {
		t.Fatalf("no debía aceptar registro corrupto: %+v", acc)
	}
	if _, ok := st.Snapshot().Record(model.KindClient, cid); ok {
		t.Fatal("registro corrupto no debía entrar al snapshot")
	}

	// Múltiples versiones del mismo registro en un solo lote: accepted solo debe reportar el ganador final.
	d1, _ := model.MarshalData(model.ClientData{Name: "v1", Enabled: true})
	d2, _ := model.MarshalData(model.ClientData{Name: "v2", Enabled: true})
	r1 := model.Record{Kind: model.KindClient, ID: cid, Version: 1, NodeID: "n1", UpdatedAt: model.FormatTime(time.Now()), Lineage: []model.LineageEntry{{Version: 1, NodeID: "n1"}}, Data: d1}
	r2 := model.Record{Kind: model.KindClient, ID: cid, Version: 2, NodeID: "n2", UpdatedAt: model.FormatTime(time.Now()), Lineage: []model.LineageEntry{{Version: 1, NodeID: "n1"}, {Version: 2, NodeID: "n2"}}, Data: d2}
	acc, _, _, _ = st.ApplyRemote([]model.Record{r1, r2})
	if len(acc) != 1 || acc[0].Version != 2 {
		t.Fatalf("accepted debía deduplicar al ganador final (v2), obtuve %+v", acc)
	}

	// RespondDigest con entradas duplicadas no debe duplicar want.
	_, want := st.RespondDigest([]model.DigestEntry{
		{Kind: model.KindClient, ID: "cl_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Version: 1, NodeID: "n2"},
		{Kind: model.KindClient, ID: "cl_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Version: 1, NodeID: "n2"},
	})
	if len(want) != 1 {
		t.Fatalf("RespondDigest no debe duplicar want: %+v", want)
	}
}

func TestDeleteTokenAndDestCascadeAndTokenStates_R7_R13(t *testing.T) {
	t.Parallel()
	st := New("n1", nil, nil, time.Now)
	cid, _ := model.GenerateID(model.KindClient)
	tid, _ := model.GenerateID(model.KindToken)
	did, _ := model.GenerateID(model.KindDestination)
	rid1, _ := model.GenerateID(model.KindRoute)
	rid2, _ := model.GenerateID(model.KindRoute)
	_, prefix, hash, _ := model.GenerateTokenSecret()
	tgCfg, _ := json.Marshal(model.TelegramConfig{ChatID: "-100"})

	_, _ = st.PutLocal(model.KindClient, cid, model.ClientData{Name: "C", Enabled: true}, false)
	_, _ = st.PutLocal(model.KindToken, tid, model.TokenData{ClientID: cid, Hash: hash, Prefix: prefix, RateLimit: 60, Enabled: true}, false)
	_, _ = st.PutLocal(model.KindDestination, did, model.DestinationData{Name: "D", Type: model.DestinationTelegram, Enabled: true, Config: tgCfg, Secrets: model.DestinationSecrets{BotToken: "t"}}, false)
	_, _ = st.PutLocal(model.KindRoute, rid1, model.RouteData{TokenID: tid, Category: "a", DestinationID: did}, false)
	_, _ = st.PutLocal(model.KindRoute, rid2, model.RouteData{TokenID: tid, Category: "b", DestinationID: did}, false)

	// R13: pausar token invalida TokenByHash y reactivar lo habilita.
	_, _ = st.PutLocal(model.KindToken, tid, model.TokenData{ClientID: cid, Hash: hash, Prefix: prefix, RateLimit: 60, Enabled: false}, false)
	if _, ok := st.Snapshot().TokenByHash(hash); ok {
		t.Fatal("R13: token pausado debe ser inválido")
	}
	_, _ = st.PutLocal(model.KindToken, tid, model.TokenData{ClientID: cid, Hash: hash, Prefix: prefix, RateLimit: 60, Enabled: true}, false)
	if _, ok := st.Snapshot().TokenByHash(hash); !ok {
		t.Fatal("R13: token reactivado debe ser válido")
	}

	// R7: borrar destino borra sus rutas.
	changed, err := st.DeleteDestinationCascade(did)
	if err != nil || len(changed) != 3 {
		t.Fatalf("R7 DeleteDestinationCascade esperaba 3 cambios, obtuve len=%d err=%v", len(changed), err)
	}
	// Crear nuevo destino y ruta para probar DeleteTokenCascade.
	did2, _ := model.GenerateID(model.KindDestination)
	rid3, _ := model.GenerateID(model.KindRoute)
	_, _ = st.PutLocal(model.KindDestination, did2, model.DestinationData{Name: "D2", Type: model.DestinationTelegram, Enabled: true, Config: tgCfg, Secrets: model.DestinationSecrets{BotToken: "t"}}, false)
	_, _ = st.PutLocal(model.KindRoute, rid3, model.RouteData{TokenID: tid, Category: "c", DestinationID: did2}, false)
	changed, err = st.DeleteTokenCascade(tid)
	if err != nil || len(changed) != 2 {
		t.Fatalf("R7 DeleteTokenCascade esperaba 2 cambios, obtuve len=%d err=%v", len(changed), err)
	}
	if _, ok := st.Snapshot().TokenByHash(hash); ok {
		t.Fatal("R13: token revocado debe ser inválido")
	}
}

func TestApplyRemoteValidatesPerRecord_R4(t *testing.T) {
	t.Parallel()
	// (3) Un registro remoto con datos inválidos se descarta solo sin impedir guardar los demás.
	st := New("n1", nil, nil, time.Now)
	cid, _ := model.GenerateID(model.KindClient)
	tid, _ := model.GenerateID(model.KindToken)
	_, prefix, hash, _ := model.GenerateTokenSecret()
	now := model.FormatTime(time.Now())

	badData, _ := model.MarshalData(model.TokenData{ClientID: cid, Hash: hash, Prefix: prefix, RateLimit: -5, Enabled: true})
	goodData, _ := model.MarshalData(model.ClientData{Name: "Valido", Enabled: true})
	badRec := model.Record{Kind: model.KindToken, ID: tid, Version: 1, NodeID: "n2", UpdatedAt: now, Lineage: []model.LineageEntry{{Version: 1, NodeID: "n2"}}, Data: badData}
	goodRec := model.Record{Kind: model.KindClient, ID: cid, Version: 1, NodeID: "n2", UpdatedAt: now, Lineage: []model.LineageEntry{{Version: 1, NodeID: "n2"}}, Data: goodData}

	acc, _, _, err := st.ApplyRemote([]model.Record{badRec, goodRec})
	if err != nil {
		t.Fatalf("error inesperado: %v", err)
	}
	if len(acc) != 1 || acc[0].ID != cid {
		t.Fatalf("esperaba aceptar solo el cliente válido, obtuve %+v", acc)
	}
	if _, ok := st.Snapshot().TokenByID(tid); ok {
		t.Fatal("el token inválido no debía entrar al snapshot")
	}
}

func TestPutLocalNoReviveAndEditLocal_R5_R9(t *testing.T) {
	t.Parallel()
	// (5) PutBatchLocal no revive un registro borrado (salvo nodos) -> ErrNotFound.
	// (6) EditLocal recibe la copia vigente dentro del candado.
	st := New("n1", nil, nil, time.Now)
	cid, _ := model.GenerateID(model.KindClient)
	_, err := st.PutLocal(model.KindClient, cid, model.ClientData{Name: "Orig", Enabled: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	// Editar usando EditLocal sobre el estado vigente.
	updated, err := st.EditLocal(model.KindClient, cid, func(cur model.Record) (any, bool, error) {
		var d model.ClientData
		if err := json.Unmarshal(cur.Data, &d); err != nil {
			return nil, false, err
		}
		d.Name = d.Name + "-edit"
		return d, false, nil
	})
	if err != nil || updated.Version != 2 {
		t.Fatalf("EditLocal falló: rec=%+v err=%v", updated, err)
	}
	// Error devuelto por fn no cambia nada.
	if _, err := st.EditLocal(model.KindClient, cid, func(cur model.Record) (any, bool, error) {
		return nil, false, errors.New("abortado")
	}); err == nil {
		t.Fatal("EditLocal debía propagar error de fn")
	}
	// Borrar cliente e intentar revivir con PutLocal -> ErrNotFound.
	if _, err := st.DeleteClientCascade(cid); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutLocal(model.KindClient, cid, model.ClientData{Name: "Revivido", Enabled: true}, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("R5: esperaba ErrNotFound al intentar revivir cliente borrado, obtuve %v", err)
	}
	if _, err := st.EditLocal(model.KindClient, cid, func(cur model.Record) (any, bool, error) {
		return model.ClientData{Name: "X", Enabled: true}, false, nil
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("EditLocal sobre cliente borrado debía devolver ErrNotFound, obtuve %v", err)
	}

	// Nodos SÍ pueden readmitirse tras borrado (R5 / N7).
	pub := base64.StdEncoding.EncodeToString(make([]byte, 32))
	u := "https://n2.ejemplo.com"
	_, _ = st.PutLocal(model.KindNode, "n2", model.NodeData{URL: &u, PublicKey: pub, Enabled: true}, false)
	_, _ = st.PutLocal(model.KindNode, "n2", model.NodeData{URL: &u, PublicKey: pub, Enabled: false}, true)
	if _, err := st.PutLocal(model.KindNode, "n2", model.NodeData{URL: &u, PublicKey: pub, Enabled: true}, false); err != nil {
		t.Fatalf("R5: un nodo borrado sí debe poder readmitirse: %v", err)
	}
}

func TestTrimmedLineageNoFalseConflict_R8(t *testing.T) {
	t.Parallel()
	// (7) R8 con linaje lleno (16): si la versión del perdedor es anterior a la más
	// vieja conservada en el linaje del ganador, se trata como atraso y no conflicto.
	cid, _ := model.GenerateID(model.KindClient)
	now := model.FormatTime(time.Now())
	mk := func(ver int64, node string, lin []model.LineageEntry, name string) model.Record {
		raw, _ := model.MarshalData(model.ClientData{Name: name, Enabled: true})
		return model.Record{Kind: model.KindClient, ID: cid, Version: ver, NodeID: node, UpdatedAt: now, Lineage: lin, Data: raw}
	}

	lin := []model.LineageEntry{}
	for v := int64(1); v <= 20; v++ {
		lin = model.AppendLineage(lin, model.LineageEntry{Version: v, NodeID: "n1"})
	}
	// lin tiene v5..v20 (16 entradas).
	v20 := mk(20, "n1", lin, "v20")
	v1 := mk(1, "n1", []model.LineageEntry{{Version: 1, NodeID: "n1"}}, "v1")
	v12Fork := mk(12, "n2", []model.LineageEntry{{Version: 12, NodeID: "n2"}}, "fork")

	st := New("n1", nil, []model.Record{v1}, time.Now)
	_, _, conflicts, _ := st.ApplyRemote([]model.Record{v20})
	if len(conflicts) != 0 {
		t.Fatalf("R8: v1 frente a v20 con linaje lleno (v5..v20) es atraso, no conflicto: %+v", conflicts)
	}
	// Una bifurcación v12 de n2 que NO está en el linaje y >= oldest (5) SÍ es conflicto.
	_, _, conflicts, _ = st.ApplyRemote([]model.Record{v12Fork})
	if len(conflicts) != 1 {
		t.Fatalf("R8: bifurcación v12(n2) no presente en el linaje debía generar 1 conflicto, obtuve %d", len(conflicts))
	}
}
