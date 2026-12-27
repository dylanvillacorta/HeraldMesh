package cluster

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

type syncVectorFile struct {
	BodyCategory          string   `json:"body_category"`
	BodyHash              string   `json:"body_hash"`
	BodyMessage           string   `json:"body_message"`
	BodyTitle             string   `json:"body_title"`
	ClusterKeyHex         string   `json:"cluster_key_hex"`
	InviteCode            string   `json:"invite_code"`
	InviteSecretHex       string   `json:"invite_secret_hex"`
	JoinKeyHex            string   `json:"join_key_hex"`
	JoinKeyID             string   `json:"join_key_id"`
	KeyID                 string   `json:"key_id"`
	MessageID             string   `json:"message_id"`
	MessageIdempotencyKey string   `json:"message_idempotency_key"`
	MessageTokenID        string   `json:"message_token_id"`
	RequestAAD            string   `json:"request_aad"`
	RequestEnvelope       Envelope `json:"request_envelope"`
	RequestNonceHex       string   `json:"request_nonce_hex"`
	RequestPlaintext      string   `json:"request_plaintext"`
	ResponseAAD           string   `json:"response_aad"`
	ResponseEnvelope      Envelope `json:"response_envelope"`
	ResponseNonceHex      string   `json:"response_nonce_hex"`
	ResponsePlaintext     string   `json:"response_plaintext"`
	RotateAAD             string   `json:"rotate_aad"`
	RotateEpoch           uint64   `json:"rotate_epoch"`
	RotateReceiver        string   `json:"rotate_receiver"`
	RotateSender          string   `json:"rotate_sender"`
	RotateSharedHex       string   `json:"rotate_shared_hex"`
	RotateWrapKeyHex      string   `json:"rotate_wrap_key_hex"`
	StorageKeyHex         string   `json:"storage_key_hex"`
	SyncKeyN1Hex          string   `json:"sync_key_n1_hex"`
	SyncKeyN2Hex          string   `json:"sync_key_n2_hex"`
}

func TestSyncVectors(t *testing.T) {
	t.Parallel()
	vecPath := filepath.Join("..", "..", "test", "acceptance", "testdata", "sync-vectors.json")
	raw, err := osReadFile(vecPath)
	if err != nil {
		t.Fatalf("leer vectores: %v", err)
	}
	var v syncVectorFile
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("parsear vectores: %v", err)
	}

	clusterKey := mustDecodeHex(t, v.ClusterKeyHex)
	if got := keyring.KeyID(clusterKey); got != v.KeyID {
		t.Fatalf("key_id: got %s want %s", got, v.KeyID)
	}
	syncN1, err := keyring.DeriveSyncKey(clusterKey, "n1")
	if err != nil || hex.EncodeToString(syncN1) != v.SyncKeyN1Hex {
		t.Fatalf("sync_key_n1 mismatch: err=%v got=%x", err, syncN1)
	}
	syncN2, err := keyring.DeriveSyncKey(clusterKey, "n2")
	if err != nil || hex.EncodeToString(syncN2) != v.SyncKeyN2Hex {
		t.Fatalf("sync_key_n2 mismatch: err=%v got=%x", err, syncN2)
	}
	storageKey, err := keyring.DeriveStorageKey(clusterKey)
	if err != nil || hex.EncodeToString(storageKey) != v.StorageKeyHex {
		t.Fatalf("storage_key mismatch: err=%v got=%x", err, storageKey)
	}

	invSecret := mustDecodeHex(t, v.InviteSecretHex)
	joinKey, err := keyring.DeriveJoinKey(invSecret)
	if err != nil || hex.EncodeToString(joinKey) != v.JoinKeyHex {
		t.Fatalf("join_key mismatch: err=%v got=%x", err, joinKey)
	}
	if got := keyring.JoinKeyID(invSecret); got != v.JoinKeyID {
		t.Fatalf("join_key_id: got %s want %s", got, v.JoinKeyID)
	}
	decodedInv, decodedSecret, err := DecodeInviteCode(v.InviteCode)
	if err != nil {
		t.Fatalf("DecodeInviteCode: %v", err)
	}
	if !bytes.Equal(decodedSecret, invSecret) || decodedInv.Inviter != "n1" || decodedInv.NodeID != "n2" {
		t.Fatalf("invitación decodificada inesperada: %+v", decodedInv)
	}
	reencoded, err := EncodeInviteCode(decodedInv.URL, decodedInv.Inviter, decodedInv.NodeID, invSecret)
	if err != nil {
		t.Fatalf("EncodeInviteCode: %v", err)
	}
	p2, s2, err := DecodeInviteCode(reencoded)
	if err != nil || p2 != decodedInv || !bytes.Equal(s2, invSecret) {
		t.Fatalf("roundtrip invitación falló: %v %+v", err, p2)
	}

	rotShared := mustDecodeHex(t, v.RotateSharedHex)
	rotKey, err := keyring.DeriveRotateKey(rotShared, v.RotateSender, v.RotateReceiver, v.RotateEpoch)
	if err != nil || hex.EncodeToString(rotKey) != v.RotateWrapKeyHex {
		t.Fatalf("rotate_wrap_key mismatch: err=%v got=%x", err, rotKey)
	}

	// Request AAD & envelope.
	reqAAD := BuildSyncAAD(syncDirRequest, v.RequestEnvelope.KeyID, v.RequestEnvelope.From, v.RequestEnvelope.To, v.RequestEnvelope.TS, v.RequestEnvelope.ID)
	if string(reqAAD) != v.RequestAAD {
		t.Fatalf("request AAD mismatch: got %q want %q", reqAAD, v.RequestAAD)
	}
	reqNonce := mustDecodeHex(t, v.RequestNonceHex)
	sealedReq, err := SealEnvelope(syncN1, syncDirRequest, v.KeyID, "n1", "n2", v.RequestEnvelope.TS, v.RequestEnvelope.ID, reqNonce, []byte(v.RequestPlaintext))
	if err != nil {
		t.Fatalf("SealEnvelope req: %v", err)
	}
	if sealedReq != v.RequestEnvelope {
		t.Fatalf("request envelope mismatch:\ngot  %+v\nwant %+v", sealedReq, v.RequestEnvelope)
	}
	ptReq, err := OpenEnvelope(syncN1, syncDirRequest, v.RequestEnvelope)
	if err != nil || string(ptReq) != v.RequestPlaintext {
		t.Fatalf("OpenEnvelope req: err=%v pt=%q", err, ptReq)
	}

	// Response AAD & envelope.
	resAAD := BuildSyncAAD(syncDirResponse, v.ResponseEnvelope.KeyID, v.ResponseEnvelope.From, v.ResponseEnvelope.To, v.ResponseEnvelope.TS, v.ResponseEnvelope.ID)
	if string(resAAD) != v.ResponseAAD {
		t.Fatalf("response AAD mismatch: got %q want %q", resAAD, v.ResponseAAD)
	}
	resNonce := mustDecodeHex(t, v.ResponseNonceHex)
	sealedRes, err := SealEnvelope(syncN2, syncDirResponse, v.KeyID, "n2", "n1", v.ResponseEnvelope.TS, v.ResponseEnvelope.ID, resNonce, []byte(v.ResponsePlaintext))
	if err != nil {
		t.Fatalf("SealEnvelope res: %v", err)
	}
	if sealedRes != v.ResponseEnvelope {
		t.Fatalf("response envelope mismatch:\ngot  %+v\nwant %+v", sealedRes, v.ResponseEnvelope)
	}
	ptRes, err := OpenEnvelope(syncN2, syncDirResponse, v.ResponseEnvelope)
	if err != nil || string(ptRes) != v.ResponsePlaintext {
		t.Fatalf("OpenEnvelope res: err=%v pt=%q", err, ptRes)
	}

	if got := model.MessageID(v.MessageTokenID, v.MessageIdempotencyKey); got != v.MessageID {
		t.Fatalf("message_id mismatch: got %s want %s", got, v.MessageID)
	}
	if got := model.BodyHash(v.BodyTitle, v.BodyMessage, v.BodyCategory); got != v.BodyHash {
		t.Fatalf("body_hash mismatch: got %s want %s", got, v.BodyHash)
	}
}

func mustDecodeHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("hex inválido %q: %v", s, err)
	}
	return b
}

// testNode encapsula un nodo real en memoria con Store SQLite, State, Keyring y Cluster.
type testNode struct {
	id      string
	url     string
	dir     string
	keyPath string
	kr      *keyring.Keyring
	st      *store.Store
	cfg     *state.State
	cl      *Cluster
	priv    []byte
	pub     []byte
	clock   *fakeClock
	logs    *syncBuffer
	mux     *http.ServeMux
	handler MessageHandler
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type fakeClock struct {
	mu   sync.Mutex
	now  time.Time
	live bool // sigue a time.Now, que en una burbuja de synctest es el tiempo simulado
}

func (fc *fakeClock) Now() time.Time {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if fc.live {
		return time.Now()
	}
	return fc.now
}

func (fc *fakeClock) Set(t time.Time) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.now = t.UTC()
}

func (fc *fakeClock) Advance(d time.Duration) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.now = fc.now.Add(d)
}

// simNetwork enruta peticiones HTTP entre testNodes en memoria y permite cortar enlaces.
type simNetwork struct {
	mu           sync.RWMutex
	nodes        map[string]*testNode
	blocked      map[string]bool // "from->to"
	dropAll      map[string]bool // nodeID -> dropped
	intercept    func(req *http.Request) (*http.Response, bool)
	loseResponse func(req *http.Request) bool // la petición se atiende, pero la respuesta no vuelve
	dateOverride map[string]time.Time
	keysSeen     map[string]map[string]bool // nodeID -> key_id que ha tenido al atender peticiones
}

func newSimNetwork() *simNetwork {
	return &simNetwork{
		nodes:        make(map[string]*testNode),
		blocked:      make(map[string]bool),
		dropAll:      make(map[string]bool),
		dateOverride: make(map[string]time.Time),
		keysSeen:     make(map[string]map[string]bool),
	}
}

func (n *simNetwork) noteKey(id, keyID string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.keysSeen[id] == nil {
		n.keysSeen[id] = make(map[string]bool)
	}
	n.keysSeen[id][keyID] = true
}

func (n *simNetwork) hasSeenKey(id, keyID string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.keysSeen[id][keyID]
}

func (n *simNetwork) add(node *testNode) {
	n.mu.Lock()
	n.nodes[node.id] = node
	n.mu.Unlock()
}

func (n *simNetwork) cut(from, to string) {
	n.mu.Lock()
	n.blocked[from+"->"+to] = true
	n.mu.Unlock()
}

func (n *simNetwork) heal(from, to string) {
	n.mu.Lock()
	delete(n.blocked, from+"->"+to)
	n.mu.Unlock()
}

func (n *simNetwork) isolate(id string) {
	n.mu.Lock()
	n.dropAll[id] = true
	n.mu.Unlock()
}

func (n *simNetwork) reconnect(id string) {
	n.mu.Lock()
	delete(n.dropAll, id)
	n.mu.Unlock()
}

func (n *simNetwork) clientFor(fromID string) *http.Client {
	return &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.Context().Err() != nil {
				return nil, req.Context().Err()
			}
			// intercept puede esperar: se llama sin el candado para no bloquear los cambios de la red.
			n.mu.RLock()
			intercept, loseResponse := n.intercept, n.loseResponse
			n.mu.RUnlock()
			if intercept != nil {
				if resp, handled := intercept(req); handled {
					return resp, nil
				}
			}
			n.mu.RLock()
			targetID := req.URL.Hostname()
			if n.dropAll[fromID] || n.dropAll[targetID] || n.blocked[fromID+"->"+targetID] {
				n.mu.RUnlock()
				return nil, fmt.Errorf("red cortada entre %s y %s", fromID, targetID)
			}
			target := n.nodes[targetID]
			overrideDate, hasDate := n.dateOverride[targetID]
			n.mu.RUnlock()

			if target == nil {
				return nil, fmt.Errorf("nodo destino %s desconocido", targetID)
			}
			rec := httptest.NewRecorder()
			if hasDate {
				rec.Header().Set("Date", overrideDate.UTC().Format(http.TimeFormat))
			} else {
				rec.Header().Set("Date", target.clock.Now().UTC().Format(http.TimeFormat))
			}
			target.mux.ServeHTTP(rec, req)
			n.noteKey(targetID, target.kr.CurrentKeyID())
			if loseResponse != nil && loseResponse(req) {
				return nil, fmt.Errorf("respuesta perdida de %s a %s", targetID, fromID)
			}
			res := rec.Result()
			return res, nil
		}),
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newTestClusterNodes(t *testing.T, ids ...string) (*simNetwork, []*testNode, []byte) {
	t.Helper()
	baseTime := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	clusterKey, err := keyring.GenerateClusterKey()
	if err != nil {
		t.Fatal(err)
	}
	net := newSimNetwork()
	nodes := make([]*testNode, 0, len(ids))

	// Generar pares X25519 y registros de nodo iniciales compartidos.
	privs := make([][]byte, len(ids))
	pubs := make([][]byte, len(ids))
	initRecs := make([]model.Record, len(ids))
	for i, id := range ids {
		priv, pub, err := keyring.GenerateNodeKeyPair()
		if err != nil {
			t.Fatal(err)
		}
		privs[i], pubs[i] = priv, pub
		u := fmt.Sprintf("https://%s", id)
		data, err := model.MarshalData(model.NodeData{
			URL:       &u,
			PublicKey: base64.StdEncoding.EncodeToString(pub),
			Enabled:   true,
		})
		if err != nil {
			t.Fatal(err)
		}
		initRecs[i] = model.Record{
			Kind:      model.KindNode,
			ID:        id,
			Version:   1,
			NodeID:    ids[0],
			UpdatedAt: model.FormatTime(baseTime),
			Deleted:   false,
			Lineage:   []model.LineageEntry{{Version: 1, NodeID: ids[0]}},
			Data:      data,
		}
	}

	for i, id := range ids {
		dir := t.TempDir()
		keyPath := filepath.Join(dir, keyring.FileName)
		kr, err := keyring.New(1, ids[0], clusterKey, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := kr.SaveFile(keyPath); err != nil {
			t.Fatal(err)
		}
		logs := &syncBuffer{}
		logger := slog.New(slog.NewJSONHandler(logs, nil))
		clock := &fakeClock{now: baseTime}
		st, err := store.Open(store.Options{
			Path:    filepath.Join(dir, store.DBFileName),
			Keyring: kr,
			Logger:  logger,
			Now:     clock.Now,
		})
		if err != nil {
			t.Fatal(err)
		}
		privEnc, err := kr.Encrypt("local", privs[i])
		if err != nil {
			t.Fatal(err)
		}
		if err := st.SaveLocal(model.LocalState{NodeID: id, PrivateKeyEnc: privEnc, HistoryDays: 30}); err != nil {
			t.Fatal(err)
		}
		if err := st.SaveRecords(initRecs); err != nil {
			t.Fatal(err)
		}
		cfg := state.New(id, st, initRecs, clock.Now)
		cl, err := New(Options{
			NodeID:              id,
			Keyring:             kr,
			KeyPath:             keyPath,
			PrivateKey:          privs[i],
			State:               cfg,
			Store:               st,
			HTTPClient:          net.clientFor(id),
			Logger:              logger,
			Now:                 clock.Now,
			StartedAt:           baseTime.Add(-time.Second),
			DigestInterval:      time.Minute,
			RotateRetryInterval: 5 * time.Second,
			RotateMaxDuration:   2 * time.Minute,
			RequestTimeout:      10 * time.Second,
			NotifyTimeout:       3 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		mux.Handle("/sync", cl)
		mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		})
		tn := &testNode{
			id:      id,
			url:     fmt.Sprintf("https://%s", id),
			dir:     dir,
			keyPath: keyPath,
			kr:      kr,
			st:      st,
			cfg:     cfg,
			cl:      cl,
			priv:    privs[i],
			pub:     pubs[i],
			clock:   clock,
			logs:    logs,
			mux:     mux,
		}
		net.add(tn)
		nodes = append(nodes, tn)
		t.Cleanup(func() {
			cl.Stop()
			_ = st.Close()
		})
	}
	return net, nodes, clusterKey
}

// useLiveClocks hace que los nodos sigan a time.Now (el tiempo simulado dentro de synctest).
func useLiveClocks(nodes ...*testNode) {
	for _, tn := range nodes {
		tn.clock.mu.Lock()
		tn.clock.live = true
		tn.clock.mu.Unlock()
		tn.cl.startedAt = time.Now().UTC().Truncate(time.Millisecond)
	}
}

// restartTestNode detiene un nodo y lo vuelve a crear solo con lo que hay en su disco, como un
// arranque nuevo del proceso. Devuelve el nodo nuevo, aún sin Start; el anterior deja de usarse.
func restartTestNode(t *testing.T, net *simNetwork, tn *testNode) *testNode {
	t.Helper()
	tn.cl.Stop()
	if err := tn.st.Close(); err != nil {
		t.Fatalf("%s: cerrar almacén: %v", tn.id, err)
	}
	kr, err := keyring.LoadFile(filepath.Join(tn.dir, keyring.FileName))
	if err != nil {
		t.Fatalf("%s: leer cluster.key al reiniciar: %v", tn.id, err)
	}
	if err := store.CheckConsistency(tn.dir, kr); err != nil {
		t.Fatalf("%s: el nodo no podría arrancar con lo que hay en disco: %v", tn.id, err)
	}
	st, err := store.Open(store.Options{Path: filepath.Join(tn.dir, store.DBFileName), Keyring: kr, Now: tn.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	recs, err := st.LoadRecords()
	if err != nil {
		t.Fatalf("%s: cargar registros al reiniciar: %v", tn.id, err)
	}
	local, _, err := st.LoadLocal()
	if err != nil {
		t.Fatal(err)
	}
	priv, err := kr.Decrypt("local", local.PrivateKeyEnc)
	if err != nil {
		t.Fatal(err)
	}
	cfg := state.New(tn.id, st, recs, tn.clock.Now)
	cl, err := New(Options{
		NodeID:              tn.id,
		Keyring:             kr,
		KeyPath:             filepath.Join(tn.dir, keyring.FileName),
		PrivateKey:          priv,
		State:               cfg,
		Store:               st,
		HTTPClient:          net.clientFor(tn.id),
		Now:                 tn.clock.Now,
		StartedAt:           tn.clock.Now().Truncate(time.Millisecond),
		DigestInterval:      tn.cl.digestInterval,
		RotateRetryInterval: tn.cl.rotateRetryInterval,
		RotateMaxDuration:   tn.cl.rotateMaxDuration,
		PreviousKeyTTL:      tn.cl.previousKeyTTL,
		RequestTimeout:      tn.cl.requestTimeout,
		NotifyTimeout:       tn.cl.notifyTimeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Stop)
	if err := cl.RecoverIfNeeded(); err != nil {
		t.Fatalf("%s: RecoverIfNeeded al reiniciar: %v", tn.id, err)
	}
	mux := http.NewServeMux()
	mux.Handle("/sync", cl)
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	fresh := &testNode{
		id: tn.id, url: tn.url, dir: tn.dir, keyPath: cl.keyPath,
		kr: kr, st: st, cfg: cfg, cl: cl, priv: priv, pub: tn.pub,
		clock: tn.clock, logs: tn.logs, mux: mux,
	}
	net.add(fresh)
	return fresh
}

func postRawEnvelope(t *testing.T, target *testNode, env Envelope) *http.Response {
	t.Helper()
	b, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, target.url+"/sync", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	target.mux.ServeHTTP(rec, req)
	return rec.Result()
}

func assertIdentical404(t *testing.T, label string, resp *http.Response) {
	t.Helper()
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("%s: esperaba 404, obtuve %d (cuerpo=%q)", label, resp.StatusCode, body)
	}
	if len(body) != 0 {
		t.Fatalf("%s: esperaba cuerpo vacío en 404, obtuve %q", label, body)
	}
}

func makeValidEnvelope(t *testing.T, kr *keyring.Keyring, from, to string, ts time.Time, op string, body any) (Envelope, []byte) {
	t.Helper()
	keyID, syncKey, err := kr.CurrentSyncKey(from)
	if err != nil {
		t.Fatal(err)
	}
	rawBody, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	pt, err := json.Marshal(Request{Op: op, Body: rawBody})
	if err != nil {
		t.Fatal(err)
	}
	reqID, err := GenerateRequestID()
	if err != nil {
		t.Fatal(err)
	}
	nonce, err := GenerateNonce()
	if err != nil {
		t.Fatal(err)
	}
	env, err := SealEnvelope(syncKey, syncDirRequest, keyID, from, to, ts.UnixMilli(), reqID, nonce, pt)
	if err != nil {
		t.Fatal(err)
	}
	return env, syncKey
}

// TestEnvelopeRejectionAndReplay verifica C5 y C6: alterar cada campo del sobre,
// repetirlo, cambiar emisor/receptor, usar respuesta de otra petición y usar petición como respuesta.
func TestEnvelopeRejectionAndReplay_C5_C6(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n2 := nodes[0], nodes[1]
	now := n1.clock.Now()

	// Petición válida baseline.
	validEnv, syncKeyN1 := makeValidEnvelope(t, n1.kr, "n1", "n2", now, OpConfigDigest, ConfigDigestRequest{Entries: []model.DigestEntry{}})
	resp := postRawEnvelope(t, n2, validEnv)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("sobre válido debería responder 200, obtuve %d", resp.StatusCode)
	}
	respBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var validRespEnv Envelope
	if err := json.Unmarshal(respBody, &validRespEnv); err != nil {
		t.Fatal(err)
	}

	// C6: repetir el mismo sobre debe dar 404.
	assertIdentical404(t, "replay", postRawEnvelope(t, n2, validEnv))

	// C5: alterar cada campo del sobre.
	fresh, _ := makeValidEnvelope(t, n1.kr, "n1", "n2", now, OpConfigDigest, ConfigDigestRequest{Entries: []model.DigestEntry{}})
	mutations := []struct {
		name string
		mod  func(*Envelope)
	}{
		{"v", func(e *Envelope) { e.V = 2 }},
		{"key_id", func(e *Envelope) { e.KeyID = "0000000000000000" }},
		{"from", func(e *Envelope) { e.From = "n3" }},
		{"from_unknown", func(e *Envelope) { e.From = "n9" }},
		{"to", func(e *Envelope) { e.To = "n3" }},
		{"ts", func(e *Envelope) { e.TS += 1 }},
		{"ts_future_61s", func(e *Envelope) { e.TS = now.Add(61 * time.Second).UnixMilli() }},
		{"id", func(e *Envelope) { e.ID = "ffffffffffffffffffffffffffffffff" }},
		{"nonce", func(e *Envelope) {
			nb, _ := base64.StdEncoding.DecodeString(e.Nonce)
			nb[0] ^= 0xff
			e.Nonce = base64.StdEncoding.EncodeToString(nb)
		}},
		{"data", func(e *Envelope) {
			db, _ := base64.StdEncoding.DecodeString(e.Data)
			db[0] ^= 0xff
			e.Data = base64.StdEncoding.EncodeToString(db)
		}},
	}
	for _, m := range mutations {
		cp := fresh
		m.mod(&cp)
		assertIdentical404(t, "alterar "+m.name, postRawEnvelope(t, n2, cp))
	}

	// C5: comprobar que un sobre con firma inválida NO consume el ID en la memoria de repeticiones.
	badSig := fresh
	db, _ := base64.StdEncoding.DecodeString(badSig.Data)
	db[len(db)-1] ^= 0x01
	badSig.Data = base64.StdEncoding.EncodeToString(db)
	assertIdentical404(t, "firma inválida", postRawEnvelope(t, n2, badSig))
	if respOK := postRawEnvelope(t, n2, fresh); respOK.StatusCode != http.StatusOK {
		t.Fatalf("un sobre alterado no debió contaminar el replay cache; obtuve %d", respOK.StatusCode)
	} else {
		_ = respOK.Body.Close()
	}

	// C6: rechazar petición con timestamp anterior al arranque del proceso.
	beforeStart, _ := makeValidEnvelope(t, n1.kr, "n1", "n2", n2.cl.startedAt.Add(-time.Millisecond), OpConfigDigest, ConfigDigestRequest{Entries: []model.DigestEntry{}})
	assertIdentical404(t, "ts anterior al arranque", postRawEnvelope(t, n2, beforeStart))

	// C5: desvío de >60s autenticado correctamente -> 404.
	oldTS, _ := makeValidEnvelope(t, n1.kr, "n1", "n2", now.Add(65*time.Second), OpConfigDigest, ConfigDigestRequest{Entries: []model.DigestEntry{}})
	assertIdentical404(t, "reloj desviado >60s", postRawEnvelope(t, n2, oldTS))

	// C5: usar una respuesta válida como petición -> debe rechazarse (AAD dir res != req).
	reqFromResp := validRespEnv
	reqFromResp.From = "n1"
	reqFromResp.To = "n2"
	assertIdentical404(t, "respuesta usada como petición", postRawEnvelope(t, n2, reqFromResp))

	// C4: usar una petición como respuesta -> el cliente la rechaza.
	reqAsResp := validEnv
	reqAsResp.From = "n2"
	reqAsResp.To = "n1"
	if _, err := OpenEnvelope(syncKeyN1, syncDirResponse, reqAsResp); err == nil {
		t.Fatal("una petición no debe poder abrirse como respuesta")
	}

	// C4: usar una respuesta de otra petición (ID distinto) -> el cliente la rechaza.
	otherReqID, _ := GenerateRequestID()
	net := newSimNetwork()
	net.add(n2)
	net.intercept = func(req *http.Request) (*http.Response, bool) {
		wrong := validRespEnv
		wrong.ID = otherReqID
		b, _ := json.Marshal(wrong)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}, "Date": {now.Format(http.TimeFormat)}},
			Body:       io.NopCloser(bytes.NewReader(b)),
		}, true
	}
	n1.cl.httpClient = net.clientFor("n1")
	if err := n1.cl.SyncDigestPeer(context.Background(), "n2"); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("respuesta de otra petición debe dar ErrUnauthorized, obtuve %v", err)
	}
	// Y emisor desconocido o borrado -> 404.
	_ = ecdh.X25519()
	if _, err := n1.cfg.EditLocal(model.KindNode, "n3", func(cur model.Record) (any, bool, error) {
		var d model.NodeData
		_ = json.Unmarshal(cur.Data, &d)
		return d, true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := n2.cfg.EditLocal(model.KindNode, "n3", func(cur model.Record) (any, bool, error) {
		var d model.NodeData
		_ = json.Unmarshal(cur.Data, &d)
		return d, true, nil
	}); err != nil {
		t.Fatal(err)
	}
	fromDeleted, _ := makeValidEnvelope(t, n1.kr, "n3", "n2", now, OpConfigDigest, ConfigDigestRequest{Entries: []model.DigestEntry{}})
	assertIdentical404(t, "emisor borrado", postRawEnvelope(t, n2, fromDeleted))
}

// TestClockSkewWarnings verifica C9: TS del sobre válido con >30s aviso warning,
// y Date en 404 con >60s aviso critical.
func TestClockSkewWarnings_C9(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]
	base := n1.clock.Now()

	// Desvío de 45s en el reloj real de n2 (TS del sobre) -> warning aunque Date sea exacta.
	net.mu.Lock()
	net.dateOverride["n2"] = base
	net.mu.Unlock()
	n2.clock.Set(base.Add(45 * time.Second))
	if err := n1.cl.SyncDigestPeer(context.Background(), "n2"); err != nil {
		t.Fatalf("SyncDigestPeer: %v", err)
	}
	st := n1.cl.Status()
	foundWarn := false
	for _, w := range st.Warnings {
		if w.Code == "clock_skew" && w.Severity == "warning" && w.NodeID != nil && *w.NodeID == "n2" {
			foundWarn = true
		}
	}
	if !foundWarn {
		t.Fatalf("esperaba aviso warning clock_skew, obtuve %+v", st.Warnings)
	}

	// Desvío de 75s en cabecera Date tras 404 -> critical.
	net.mu.Lock()
	net.dateOverride["n2"] = base.Add(75 * time.Second)
	net.mu.Unlock()
	n2.clock.Set(base.Add(75 * time.Second))
	_ = n1.cl.SyncDigestPeer(context.Background(), "n2")
	st = n1.cl.Status()
	foundCrit := false
	for _, w := range st.Warnings {
		if w.Code == "clock_skew" && w.Severity == "critical" && w.NodeID != nil && *w.NodeID == "n2" {
			foundCrit = true
		}
	}
	if !foundCrit {
		t.Fatalf("esperaba aviso critical clock_skew tras 404, obtuve %+v", st.Warnings)
	}
}

// TestReplayCacheTTLWithSynctest verifica C6: el ID se recuerda 150s y luego expira.
func TestReplayCacheTTLWithSynctest_C6(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rc := newReplayCache(ReplayTTL)
		id := "0123456789abcdef0123456789abcdef"
		if !rc.checkAndRemember(id, time.Now()) {
			t.Fatal("primer uso debe aceptarse")
		}
		if rc.checkAndRemember(id, time.Now()) {
			t.Fatal("repetición inmediata debe rechazarse")
		}
		time.Sleep(149 * time.Second)
		if rc.checkAndRemember(id, time.Now()) {
			t.Fatal("repetición a los 149s debe rechazarse")
		}
		time.Sleep(2 * time.Second)
		if !rc.checkAndRemember(id, time.Now()) {
			t.Fatal("tras 150s el ID debe volver a aceptarse")
		}
	})
}

type fakeMsgHandler struct {
	mu      sync.Mutex
	putErr  error
	puts    []model.Message
	leases  []MsgLeaseItem
	dones   []string
	states  map[string]MsgStateItem
	putFrom string
}

func (f *fakeMsgHandler) HandleMsgPut(_ context.Context, fromNode string, msg model.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return f.putErr
	}
	f.putFrom = fromNode
	f.puts = append(f.puts, msg)
	return nil
}

func (f *fakeMsgHandler) HandleMsgLease(_ context.Context, _ string, items []MsgLeaseItem) ([]string, []MsgStaleItem) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.leases = append(f.leases, items...)
	return []string{"missing"}, []MsgStaleItem{{ID: "old", Turn: 2, Owner: "n2"}}
}

func (f *fakeMsgHandler) HandleMsgDone(_ context.Context, _ string, id string, _ int, _ []model.Delivery) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dones = append(f.dones, id)
}

func (f *fakeMsgHandler) HandleMsgState(_ context.Context, _ string, ids []string) []MsgStateItem {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []MsgStateItem
	for _, id := range ids {
		if it, ok := f.states[id]; ok {
			out = append(out, it)
		}
	}
	return out
}

func TestMsgOperationsDelegation(t *testing.T) {
	t.Parallel()
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]
	fh := &fakeMsgHandler{
		states: map[string]MsgStateItem{
			"m1": {ID: "m1", Turn: 1, Owner: "n2", Deliveries: []model.Delivery{}},
		},
	}
	n2.cl.SetMessageHandler(fh)

	nowStr := model.FormatTime(n1.clock.Now())
	msg := model.Message{
		ID: "m1", TokenID: "tk_0123456789abcdef0123456789abcdef",
		IdempotencyKey: "k1", BodyHash: model.BodyHash("T", "M", ""),
		Title: "T", Message: "M", CreatedAt: nowStr, ExpiresAt: nowStr,
		Owner: "n1", Turn: 0, Deliveries: []model.Delivery{},
	}
	if err := n1.cl.SendMsgPut(context.Background(), "n2", msg); err != nil {
		t.Fatalf("SendMsgPut: %v", err)
	}
	fh.mu.Lock()
	if len(fh.puts) != 1 || fh.putFrom != "n1" {
		t.Fatalf("esperaba 1 msg_put de n1, got=%d from=%s", len(fh.puts), fh.putFrom)
	}
	fh.putErr = ErrMsgConflict
	fh.mu.Unlock()

	if err := n1.cl.SendMsgPut(context.Background(), "n2", msg); !errors.Is(err, ErrMsgConflict) {
		t.Fatalf("esperaba ErrMsgConflict, obtuve %v", err)
	}

	unknown, stale, err := n1.cl.SendMsgLease(context.Background(), "n2", []MsgLeaseItem{{ID: "m1", Turn: 0}})
	if err != nil {
		t.Fatalf("SendMsgLease: %v", err)
	}
	if len(unknown) != 1 || unknown[0] != "missing" || len(stale) != 1 || stale[0].ID != "old" {
		t.Fatalf("respuesta msg_lease inesperada: unknown=%v stale=%v", unknown, stale)
	}

	if err := n1.cl.SendMsgDone(context.Background(), "n2", "m1", 1, nil); err != nil {
		t.Fatalf("SendMsgDone: %v", err)
	}

	items, err := n1.cl.SendMsgState(context.Background(), "n2", []string{"m1", "nope"})
	if err != nil {
		t.Fatalf("SendMsgState: %v", err)
	}
	if len(items) != 1 || items[0].ID != "m1" {
		t.Fatalf("respuesta msg_state inesperada: %+v", items)
	}
}

func TestDownNodeDoesNotDelayOthers(t *testing.T) {
	t.Parallel()
	net, nodes, _ := newTestClusterNodes(t, "n1", "n2", "n3")
	n1, n3 := nodes[0], nodes[2]
	net.isolate("n2")

	clID, _ := model.GenerateID(model.KindClient)
	rec, err := n1.cfg.PutLocal(model.KindClient, clID, model.ClientData{Name: "A", Enabled: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	n1.cl.PushRecords(context.Background(), []model.Record{rec})

	if cv, ok := n3.cfg.Snapshot().ClientByID(clID); !ok || cv.Data.Name != "A" {
		t.Fatalf("n3 debía recibir el registro aunque n2 estuviera caído")
	}
}

func osReadFile(path string) ([]byte, error) {
	return osReadFileImpl(path)
}

var osReadFileImpl = func(path string) ([]byte, error) {
	return readFileStd(path)
}
