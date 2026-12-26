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
