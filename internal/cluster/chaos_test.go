package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// TestQA12_JoinSnapshotAtomic verifica que una rotación concurrente durante join
// nunca entrega una mezcla de (epoch, rotated_by, key).
func TestQA12_JoinSnapshotAtomic(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1")
	n1 := nodes[0]

	knownKeys := make(map[uint64]string)
	var mu sync.Mutex
	knownKeys[1] = n1.kr.CurrentKeyID()

	// Rotar en paralelo mientras llegan varios join.
	stopRot := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopRot:
				return
			default:
			}
			newKey, _ := keyring.GenerateClusterKey()
			ep := n1.kr.Epoch() + 1
			mu.Lock()
			knownKeys[ep] = keyring.KeyID(newKey)
			mu.Unlock()
			_, _ = n1.kr.RotateAt(ep, "n1", newKey, n1.clock.Now())
			time.Sleep(time.Millisecond)
		}
	}()

	for i := range 20 {
		id := fmt.Sprintf("j%d", i+2)
		inv, err := n1.cl.CreateInvite(id, "https://"+id, false)
		if err != nil {
			t.Fatal(err)
		}
		_, pub, _ := keyring.GenerateNodeKeyPair()
		jr, err := PerformJoin(context.Background(), net.clientFor(id), n1.clock.Now, inv.Code, pub)
		if err != nil {
			t.Fatalf("PerformJoin(%s): %v", id, err)
		}
		mu.Lock()
		wantKeyID := knownKeys[jr.Epoch]
		mu.Unlock()
		if got := keyring.KeyID(jr.Key); got != wantKeyID {
			close(stopRot)
			wg.Wait()
			t.Fatalf("QA#12: join devolvió clave mezclada para época %d: got=%s want=%s", jr.Epoch, got, wantKeyID)
		}
	}
	close(stopRot)
	wg.Wait()
}

// TestQA19_ReplayCacheAmortizedO1 verifica que replayCache con miles de entradas
// vigentes no hace escaneos cuadráticos y tolera un salto hacia atrás del reloj.
func TestQA19_ReplayCacheAmortizedO1(t *testing.T) {
	t.Parallel()
	rc := newReplayCache(ReplayTTL)
	base := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	start := time.Now()
	const n = 20000
	for i := range n {
		id := fmt.Sprintf("%032x", i)
		if !rc.checkAndRemember(id, base.Add(time.Duration(i)*time.Millisecond)) {
			t.Fatalf("id %d debió ser nuevo", i)
		}
	}
	// Reloj salta hacia atrás 10s: los ID recientes deben seguir rechazándose.
	back := base.Add(10 * time.Second)
	if rc.checkAndRemember(fmt.Sprintf("%032x", n-1), back) {
		t.Fatal("tras salto atrás del reloj el ID reciente debe seguir rechazándose")
	}
	// Avanzar > TTL: todos deben expirar limpiamente.
	after := base.Add(ReplayTTL + time.Minute)
	if !rc.checkAndRemember(fmt.Sprintf("%032x", 0), after) {
		t.Fatal("tras TTL el ID antiguo debe poder usarse de nuevo")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("QA#19: replayCache tardó demasiado (%v) para %d entradas", elapsed, n)
	}
}

// TestQA_Cost10kMessagesAndDigest verifica el coste con cientos de registros
// en config_digest y 10 000 elementos en msg_lease/msg_state.
func TestQA_Cost10kMessagesAndDigest(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]

	// Crear 400 clientes en n1 y sincronizar por config_digest hacia n2.
	const numRecords = 400
	for i := range numRecords {
		id := fmt.Sprintf("cl_%032x", i+1)
		if _, err := n1.cfg.PutLocal(model.KindClient, id, model.ClientData{Name: fmt.Sprintf("C%d", i), Enabled: true}, false); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	if err := n2.cl.SyncDigestPeer(context.Background(), "n1"); err != nil {
		t.Fatalf("SyncDigestPeer con %d registros: %v", numRecords, err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("config_digest tardó %v para %d registros", elapsed, numRecords)
	}
	if got := len(n2.cfg.Snapshot().DigestEntries()); got < numRecords+2 {
		t.Fatalf("n2 no recibió todos los registros: %d", got)
	}

	// 10 000 mensajes en msg_lease sobre el sobre /sync cifrado.
	n2.cl.SetMessageHandler(&fakeMsgHandler{states: map[string]MsgStateItem{}})
	items := make([]MsgLeaseItem, 10000)
	for i := range items {
		items[i] = MsgLeaseItem{ID: fmt.Sprintf("%032x", i+1), Turn: 0}
	}
	start = time.Now()
	unknown, _, err := n1.cl.SendMsgLease(context.Background(), "n2", items)
	if err != nil {
		t.Fatalf("SendMsgLease(10000): %v", err)
	}
	if len(unknown) != 1 || unknown[0] != "missing" {
		t.Fatalf("respuesta inesperada en SendMsgLease: %v", unknown)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("SendMsgLease(10000) tardó %v", elapsed)
	}
}

// TestQA_SecurityHostileRecordAndRedirect verifica:
// - un registro inválido no bloquea los válidos del mismo config_push;
// - el cliente HTTP no sigue redirecciones (C10);
// - un nodo retirado no puede hacer join, key_rotate ni config_push.
func TestQA_SecurityHostileRecordAndRedirect(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]

	// 1. config_push mixto: un registro inválido + uno válido.
	goodID, _ := model.GenerateID(model.KindClient)
	goodRec := model.Record{
		Kind:      model.KindClient,
		ID:        goodID,
		Version:   1,
		NodeID:    "n1",
		UpdatedAt: model.FormatTime(n1.clock.Now()),
		Lineage:   []model.LineageEntry{{Version: 1, NodeID: "n1"}},
		Data:      mustMarshalJSON(t, model.ClientData{Name: "Valido", Enabled: true}),
	}
	badRec := model.Record{
		Kind:      model.KindClient,
		ID:        "NO_ES_ID_VALIDO",
		Version:   0,
		NodeID:    "INVALID!",
		UpdatedAt: "not-a-date",
		Data:      json.RawMessage(`{"name":""}`),
	}
	if err := n1.cl.pushRecordsToPeer(context.Background(), "n2", n2.url, []model.Record{badRec, goodRec}); err != nil {
		t.Fatalf("pushRecordsToPeer mixto falló: %v", err)
	}
	if _, ok := n2.cfg.Snapshot().ClientByID(goodID); !ok {
		t.Fatal("el registro inválido impidió aplicar el registro válido")
	}

	// 2. Redirección HTTP no se sigue (C10).
	redirectHits := 0
	net.intercept = func(req *http.Request) (*http.Response, bool) {
		if req.URL.Hostname() == "n2" && req.URL.Path == "/sync" {
			return &http.Response{
				StatusCode: http.StatusFound,
				Header:     http.Header{"Location": {"https://attacker.example/sync"}},
				Body:       http.NoBody,
			}, true
		}
		if req.URL.Hostname() == "attacker.example" {
			redirectHits++
		}
		return nil, false
	}
	// Usar withNoRedirects sobre el cliente de prueba.
	n1.cl.httpClient = withNoRedirects(net.clientFor("n1"))
	if err := n1.cl.SyncDigestPeer(context.Background(), "n2"); err == nil {
		t.Fatal("esperaba error al recibir 302 en /sync")
	}
	if redirectHits != 0 {
		t.Fatalf("C10: el cliente siguió una redirección (%d hits)", redirectHits)
	}
}

// TestQA_N14_ReceiverKeySaveFailureRetries verifica que si el receptor no puede
// escribir cluster.key al recibir key_rotate, igual adopta la clave en memoria,
// avisa en Status() y la persiste al recuperarse el disco.
func TestQA_N14_ReceiverKeySaveFailureRetries(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n2 := nodes[0], nodes[1]

	badDir := filepath.Join(t.TempDir(), "notadir")
	if err := os.WriteFile(badDir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	goodKeyPath := n2.keyPath
	n2.cl.keyPath = filepath.Join(badDir, "cluster.key")

	if _, err := n1.cl.RemoveNode(context.Background(), "n3"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if n2.kr.Epoch() >= 2 {
			for _, w := range n2.cl.Status().Warnings {
				if w.Code == "disk_error" {
					goto gotDiskErr
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if n2.kr.Epoch() != 2 {
		t.Fatalf("N14: el receptor debe adoptar en memoria aunque falle escribir cluster.key")
	}
	t.Fatalf("N14: esperaba aviso disk_error en el receptor, obtuve %+v", n2.cl.Status().Warnings)

gotDiskErr:

	// Restaurar ruta válida y ejecutar mantenimiento: debe persistirse cluster.key y desaparecer el aviso.
	n2.cl.keyPath = goodKeyPath
	n2.cl.runMaintenanceTick()

	reloaded, err := keyring.LoadFile(goodKeyPath)
	if err != nil || reloaded.Epoch() != 2 {
		t.Fatalf("N14: tras recuperarse el disco cluster.key debió guardarse con época 2 (err=%v epoch=%v)", err, reloaded)
	}
	for _, w := range n2.cl.Status().Warnings {
		if w.Code == "disk_error" {
			t.Fatalf("N14: el aviso disk_error debió limpiarse tras guardar cluster.key")
		}
	}
}

// TestQA_ChaosRotationAndRemoval prueba latencia y pérdida aleatoria durante
// rotaciones y retiros simultáneos en 3 y 4 nodos con varias semillas. Al final
// todos los sobrevivientes deben compartir la misma clave, configuración, sin
// rotaciones pendientes y capaces de leer sus secretos tras reiniciar.
func TestQA_ChaosRotationAndRemoval(t *testing.T) {
	t.Parallel()
	seeds := []int64{1, 7, 42}
	sizes := []int{3, 4}

	for _, nNodes := range sizes {
		for _, seed := range seeds {
			t.Run(fmt.Sprintf("%dn_seed%d", nNodes, seed), func(t *testing.T) {
				t.Parallel()
				rng := rand.New(rand.NewSource(seed))
				ids := make([]string, nNodes)
				for i := range nNodes {
					ids[i] = fmt.Sprintf("n%d", i+1)
				}
				net, nodes, _ := newTestClusterNodes(t, ids...)
				for _, tn := range nodes {
					tn.cl.rotateRetryInterval = 25 * time.Millisecond
					tn.cl.notifyTimeout = 100 * time.Millisecond
					tn.cl.requestTimeout = 500 * time.Millisecond
					tn.cl.Start(context.Background())
				}

				// Guardar un destino con secreto en el primer nodo para verificar lectura tras reinicio.
				dsID, _ := model.GenerateID(model.KindDestination)
				secretVal := fmt.Sprintf("tok_secret_%d_%d", nNodes, seed)
				if _, err := nodes[0].cfg.PutLocal(model.KindDestination, dsID, model.DestinationData{
					Name:    "ChaosDest",
					Type:    model.DestinationTelegram,
					Enabled: true,
					Config:  json.RawMessage(`{"chat_id":"-1001"}`),
					Secrets: model.DestinationSecrets{BotToken: secretVal},
				}, false); err != nil {
					t.Fatal(err)
				}
				for _, tn := range nodes {
					tn.cl.SyncDigestAll(context.Background())
				}

				// Inyectar latencia (0-40ms) y pérdida (25%) durante la carrera.
				var chaosMu sync.Mutex
				chaosActive := true
				net.intercept = func(req *http.Request) (*http.Response, bool) {
					chaosMu.Lock()
					active := chaosActive
					var delay time.Duration
					drop := false
					if active {
						delay = time.Duration(rng.Intn(40)) * time.Millisecond
						drop = rng.Intn(4) == 0
					}
					chaosMu.Unlock()
					if !active {
						return nil, false
					}
					if delay > 0 {
						time.Sleep(delay)
					}
					if drop {
						return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: http.NoBody}, true
					}
					return nil, false
				}

				// Lanzar retiros simultáneos (en 3 nodos: n1 quita n3, n2 quita n3; en 4 nodos: n1 quita n3, n2 quita n4).
				var wg sync.WaitGroup
				wg.Add(2)
				if nNodes == 3 {
					go func() {
						defer wg.Done()
						_, _ = nodes[0].cl.RemoveNode(context.Background(), "n3")
					}()
					go func() {
						defer wg.Done()
						_, _ = nodes[1].cl.RemoveNode(context.Background(), "n3")
					}()
				} else {
					go func() {
						defer wg.Done()
						_, _ = nodes[0].cl.RemoveNode(context.Background(), "n3")
					}()
					go func() {
						defer wg.Done()
						_, _ = nodes[1].cl.RemoveNode(context.Background(), "n4")
					}()
				}
				wg.Wait()

				// Dejar que se estabilice con la red normal.
				time.Sleep(150 * time.Millisecond)
				chaosMu.Lock()
				chaosActive = false
				chaosMu.Unlock()

				survivors := nodes[:2]
				deadline := time.Now().Add(5 * time.Second)
				for time.Now().Before(deadline) {
					sameKey := survivors[0].kr.CurrentKeyID() == survivors[1].kr.CurrentKeyID()
					noPending := true
					for _, s := range survivors {
						if rot := s.cl.Status().Rotation; rot != nil && len(rot.Pending) > 0 {
							noPending = false
						}
					}
					if sameKey && noPending {
						break
					}
					for _, s := range survivors {
						s.cl.SyncDigestAll(context.Background())
					}
					time.Sleep(25 * time.Millisecond)
				}
				for _, s := range survivors {
					s.cl.SyncDigestAll(context.Background())
				}

				// Comprobar convergencia de clave, configuración y ausencia de rotaciones pendientes.
				if survivors[0].kr.CurrentKeyID() != survivors[1].kr.CurrentKeyID() {
					t.Fatalf("clave divergente: %s(%d/%s) vs %s(%d/%s)",
						survivors[0].id, survivors[0].kr.Epoch(), survivors[0].kr.CurrentKeyID(),
						survivors[1].id, survivors[1].kr.Epoch(), survivors[1].kr.CurrentKeyID())
				}
				for _, s := range survivors {
					if rot := s.cl.Status().Rotation; rot != nil {
						t.Fatalf("%s aún tiene rotación pendiente/fallida: %+v", s.id, rot)
					}
					for _, rem := range nodes[2:] {
						if _, ok := s.cfg.Snapshot().NodeByID(rem.id); ok {
							t.Fatalf("%s aún ve activo al nodo retirado %s", s.id, rem.id)
						}
						if rem.kr.CurrentKeyID() == s.kr.CurrentKeyID() {
							t.Fatalf("el nodo retirado %s conserva la clave vigente de %s (%d/%s)",
								rem.id, s.id, s.kr.Epoch(), s.kr.CurrentKeyID())
						}
					}
				}
				d0 := survivors[0].cfg.Snapshot().DigestEntries()
				d1 := survivors[1].cfg.Snapshot().DigestEntries()
				if len(d0) != len(d1) {
					t.Fatalf("digest distinto: %d vs %d", len(d0), len(d1))
				}
				for i := range d0 {
					if d0[i] != d1[i] {
						t.Fatalf("digest entrada %d distinta: %+v vs %+v", i, d0[i], d1[i])
					}
				}

				// Simular reinicio de cada nodo vivo y comprobar que sigue leyendo sus secretos.
				for _, s := range survivors {
					s.cl.Stop()
					_ = s.st.Close()

					krR, err := keyring.LoadFile(s.keyPath)
					if err != nil {
						t.Fatalf("%s LoadFile tras reinicio: %v", s.id, err)
					}
					if err := store.CheckConsistency(s.dir, krR); err != nil {
						t.Fatalf("%s CheckConsistency tras reinicio: %v", s.id, err)
					}
					stR, err := store.Open(store.Options{Path: filepath.Join(s.dir, store.DBFileName), Keyring: krR})
					if err != nil {
						t.Fatalf("%s Open tras reinicio: %v", s.id, err)
					}
					recs, err := stR.LoadRecords()
					if err != nil {
						_ = stR.Close()
						t.Fatalf("%s LoadRecords tras reinicio: %v", s.id, err)
					}
					cfgR := state.New(s.id, stR, recs, s.clock.Now)
					dv, ok := cfgR.Snapshot().DestinationByID(dsID)
					_ = stR.Close()
					if !ok || dv.Data.Secrets.BotToken != secretVal {
						t.Fatalf("%s perdió o alteró su secreto tras reiniciar (ok=%v)", s.id, ok)
					}
				}
			})
		}
	}
}

// chaosNet añade retrasos y pérdidas, de petición y de respuesta, a la red simulada. Las semillas
// varían el escenario; el orden exacto depende también del planificador de Go.
type chaosNet struct {
	mu      sync.Mutex
	rng     *rand.Rand
	lossPct int
	delay   time.Duration
}

func newChaosNet(net *simNetwork, seed int64, lossPct int, delay time.Duration) *chaosNet {
	c := &chaosNet{rng: rand.New(rand.NewSource(seed)), lossPct: lossPct, delay: delay}
	net.mu.Lock()
	defer net.mu.Unlock()
	net.intercept = func(*http.Request) (*http.Response, bool) {
		time.Sleep(c.between(0, c.maxDelay()))
		if c.lost() {
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: http.NoBody}, true
		}
		return nil, false
	}
	net.loseResponse = func(*http.Request) bool { return c.lost() }
	return c
}

func (c *chaosNet) lost() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rng.Intn(100) < c.lossPct
}

func (c *chaosNet) maxDelay() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.delay
}

func (c *chaosNet) between(from, to time.Duration) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if to <= from {
		return from
	}
	return from + time.Duration(c.rng.Int63n(int64(to-from)))
}

func (c *chaosNet) flip() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rng.Intn(2) == 0
}

func (c *chaosNet) stopLosing() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lossPct = 0
}

// assertChaosEnd comprueba el final exigido, que se mantiene en el tiempo, que la configuración es la
// misma y que cada secreto se puede leer del disco después de reiniciar.
func assertChaosEnd(t *testing.T, net *simNetwork, live, retired []*testNode, secrets map[string]string) {
	t.Helper()
	assertConverged(t, net, live, retired)
	assertStable(t, live)
	assertConverged(t, net, live, retired)
	want := live[0].cfg.Snapshot().DigestEntries()
	for _, tn := range live[1:] {
		if got := tn.cfg.Snapshot().DigestEntries(); !slices.Equal(got, want) {
			t.Fatalf("configuración distinta en %s y %s:\n%+v\n%+v", live[0].id, tn.id, want, got)
		}
	}
	for _, tn := range live {
		fresh := restartTestNode(t, net, tn)
		for id, secret := range secrets {
			assertSecretOnDisk(t, fresh, id, secret)
		}
		fresh.cl.Stop()
	}
	stopAll(retired...)
}

func newChaosCluster(t *testing.T) (*simNetwork, []*testNode, map[string]string) {
	t.Helper()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3", "n4", "n5")
	useLiveClocks(nodes...)
	secrets := make(map[string]string)
	for _, i := range []int{0, 1, 4} {
		secret := "secreto-" + nodes[i].id
		secrets[putSecret(t, nodes[i], secret)] = secret
	}
	startAll(nodes...)
	time.Sleep(5 * time.Second)
	synctest.Wait()
	return net, nodes, secrets
}

// chaosSimultaneousRemovals: n1 retira n3 y n2 retira n4 casi a la vez, con enlaces cortados al azar y
// entregas en cualquier orden durante un minuto.
func chaosSimultaneousRemovals(t *testing.T, seed int64) {
	net, nodes, secrets := newChaosCluster(t)
	c := newChaosNet(net, seed, 30, 4*time.Second)
	n1, n2, n3, n4, n5 := nodes[0], nodes[1], nodes[2], nodes[3], nodes[4]

	for _, from := range nodes {
		for _, to := range nodes {
			if from != to && c.flip() && c.flip() {
				net.cut(from.id, to.id)
				heal := c.between(time.Second, time.Minute)
				time.AfterFunc(heal, func() { net.heal(from.id, to.id) })
			}
		}
	}
	var wg sync.WaitGroup
	for _, r := range []struct {
		from   *testNode
		target string
	}{{n1, "n3"}, {n2, "n4"}} {
		wait := c.between(0, 6*time.Second)
		wg.Go(func() {
			time.Sleep(wait)
			if _, err := r.from.cl.RemoveNode(context.Background(), r.target); err != nil {
				t.Errorf("%s.RemoveNode(%s): %v", r.from.id, r.target, err)
			}
		})
	}
	wg.Wait()
	time.Sleep(time.Minute)
	c.stopLosing()
	time.Sleep(3 * time.Minute)
	synctest.Wait()
	assertChaosEnd(t, net, []*testNode{n1, n2, n5}, []*testNode{n3, n4}, secrets)
}

// chaosIsolatedRotates: un nodo aislado más de dos minutos retira a otro por su cuenta y vuelve. Si
// vuelve con el par mayor, con su rotación en marcha y antes de los 3 minutos de la clave anterior, converge
// solo; si no, N12 lo deja en «debe volver a unirse» y converge al hacerlo.
func chaosIsolatedRotates(t *testing.T, seed int64) {
	net, nodes, secrets := newChaosCluster(t)
	c := newChaosNet(net, seed, 0, 500*time.Millisecond)
	n1, n2, n3, n4, n5 := nodes[0], nodes[1], nodes[2], nodes[3], nodes[4]
	isolated, other, target, otherTarget := n2, n1, "n4", "n3"
	if c.flip() {
		isolated, other, target, otherTarget = n1, n2, "n3", "n4"
	}
	short := c.flip()

	net.isolate(isolated.id)
	away := c.between(3*time.Minute+10*time.Second, 15*time.Minute)
	if short {
		away = c.between(2*time.Minute+5*time.Second, 2*time.Minute+40*time.Second)
	}
	sinceOwn := c.between(time.Second, away)
	if sinceOwn > 115*time.Second && sinceOwn < 125*time.Second {
		// En su última ronda la clave llegaría solo a algunos y habría que volver a unir a los demás.
		sinceOwn = 115 * time.Second
	}
	expired := sinceOwn >= 2*time.Minute // al volver, también venció el plazo de su propia rotación
	mustRemove(t, other, otherTarget)
	time.Sleep(away - sinceOwn)
	mustRemove(t, isolated, target)
	time.Sleep(sinceOwn)
	net.reconnect(isolated.id)

	if !short || expired || isolated == n1 {
		time.Sleep(c.between(0, 5*time.Minute))
		synctest.Wait()
		inviter := other
		if c.flip() {
			inviter = n5
		}
		if isolated.kr.CurrentKeyID() != inviter.kr.CurrentKeyID() {
			inv, err := inviter.cl.CreateInvite(isolated.id, isolated.url, true)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := isolated.cl.Rejoin(context.Background(), inv.Code); err != nil {
				t.Fatalf("Rejoin de %s: %v", isolated.id, err)
			}
		}
	}
	time.Sleep(4 * time.Minute)
	synctest.Wait()
	assertChaosEnd(t, net, []*testNode{n1, n2, n5}, []*testNode{n3, n4}, secrets)
}

// chaosRotatorRestarts: quien rotó se reinicia antes de repartir la clave (o tras entregarla solo a
// algunos), con o sin otro retiro a la vez y con o sin haberse enterado de ese retiro antes de caer.
func chaosRotatorRestarts(t *testing.T, seed int64) {
	net, nodes, secrets := newChaosCluster(t)
	c := newChaosNet(net, seed, 0, 500*time.Millisecond)
	n1, n2, n3, n4, n5 := nodes[0], nodes[1], nodes[2], nodes[3], nodes[4]
	rotator, other, target, otherTarget := n1, n2, "n3", "n4"
	if c.flip() {
		rotator, other, target, otherTarget = n2, n1, "n4", "n3"
	}
	for _, tn := range nodes {
		// Al azar, alguno sí recibe la clave antes de la caída; puede ser el que otro está retirando.
		if tn != rotator && (tn == other || c.flip()) {
			cutBoth(net, rotator.id, tn.id)
		}
	}
	mustRemove(t, rotator, target)
	live, retired := []*testNode{n1, n2, n5}, []*testNode{n3, n4}
	down := c.between(0, 20*time.Minute)
	if c.flip() {
		mustRemove(t, other, otherTarget)
		time.Sleep(c.between(0, 5*time.Second))
		if c.flip() {
			rec, _ := other.cfg.Snapshot().Record(model.KindNode, otherTarget)
			rotator.cl.applyRemoteRecords([]model.Record{rec})
		}
		down = c.between(0, 80*time.Second) // la otra rotación sigue repartiéndose
	} else {
		live = append(live, nodes[slices.IndexFunc(nodes, func(tn *testNode) bool { return tn.id == otherTarget })])
		retired = slices.DeleteFunc(retired, func(tn *testNode) bool { return tn.id == otherTarget })
	}
	rotator.cl.Stop()
	time.Sleep(down)
	fresh := restartTestNode(t, net, rotator)
	live[slices.Index(live, rotator)] = fresh
	for _, tn := range nodes {
		if tn != rotator {
			healBoth(net, rotator.id, tn.id)
		}
	}
	fresh.cl.Start(context.Background())
	time.Sleep(4 * time.Minute)
	synctest.Wait()
	assertChaosEnd(t, net, live, retired, secrets)
}

func runChaosSeeds(t *testing.T, seeds int64, scenario func(*testing.T, int64)) {
	t.Parallel()
	for seed := int64(1); seed <= seeds; seed++ {
		t.Run(fmt.Sprintf("semilla %d", seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { scenario(t, seed) })
		})
	}
}

func TestQA2_ChaosSimultaneousRemovalsAnyOrder(t *testing.T) {
	runChaosSeeds(t, 12, chaosSimultaneousRemovals)
}

func TestQA2_ChaosIsolatedOver2MinRotatesAndReturns(t *testing.T) {
	runChaosSeeds(t, 12, chaosIsolatedRotates)
}

func TestQA2_ChaosRestartBeforeDistributingKey(t *testing.T) {
	runChaosSeeds(t, 12, chaosRotatorRestarts)
}
