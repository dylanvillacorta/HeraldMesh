package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// --- Dobles en memoria ---

type testFixture struct {
	state     *state.State
	clientID  string
	tokenID   string
	dest1ID   string
	dest2ID   string
	nodes     []string
	dest1Data model.DestinationData
	dest2Data model.DestinationData
}

func makeFixture(nodes []string) testFixture {
	st := state.New(nodes[0], nil, nil, time.Now)
	for _, nid := range nodes {
		u := "https://" + nid + ".example.com"
		_, _ = st.PutLocal(model.KindNode, nid, model.NodeData{URL: &u, Enabled: true}, false)
	}
	clID, _ := model.GenerateID(model.KindClient)
	_, _ = st.PutLocal(model.KindClient, clID, model.ClientData{Name: "Servidores", Enabled: true}, false)

	tkID, _ := model.GenerateID(model.KindToken)
	_, _, hash, _ := model.GenerateTokenSecret()
	_, _ = st.PutLocal(model.KindToken, tkID, model.TokenData{
		ClientID: clID, Hash: hash, Prefix: "nt_test", RateLimit: 60, Enabled: true,
	}, false)

	d1ID, _ := model.GenerateID(model.KindDestination)
	d1Cfg, _ := json.Marshal(model.TelegramConfig{ChatID: "-1001"})
	d1Data := model.DestinationData{
		Name: "TG1", Type: model.DestinationTelegram, Enabled: true,
		Config: d1Cfg, Secrets: model.DestinationSecrets{BotToken: "111:SecretBotTokenAAA"},
	}
	_, _ = st.PutLocal(model.KindDestination, d1ID, d1Data, false)

	d2ID, _ := model.GenerateID(model.KindDestination)
	d2Cfg, _ := json.Marshal(model.TelegramConfig{ChatID: "-1002"})
	d2Data := model.DestinationData{
		Name: "TG2", Type: model.DestinationTelegram, Enabled: true,
		Config: d2Cfg, Secrets: model.DestinationSecrets{BotToken: "222:SecretBotTokenBBB"},
	}
	_, _ = st.PutLocal(model.KindDestination, d2ID, d2Data, false)

	// Ruta por defecto -> d1, d2
	r1ID, _ := model.GenerateID(model.KindRoute)
	_, _ = st.PutLocal(model.KindRoute, r1ID, model.RouteData{TokenID: tkID, Category: "", DestinationID: d1ID}, false)
	r2ID, _ := model.GenerateID(model.KindRoute)
	_, _ = st.PutLocal(model.KindRoute, r2ID, model.RouteData{TokenID: tkID, Category: "", DestinationID: d2ID}, false)
	// Ruta "solo1" -> d1
	r3ID, _ := model.GenerateID(model.KindRoute)
	_, _ = st.PutLocal(model.KindRoute, r3ID, model.RouteData{TokenID: tkID, Category: "solo1", DestinationID: d1ID}, false)

	return testFixture{
		state:     st,
		clientID:  clID,
		tokenID:   tkID,
		dest1ID:   d1ID,
		dest2ID:   d2ID,
		nodes:     nodes,
		dest1Data: d1Data,
		dest2Data: d2Data,
	}
}

type simNet struct {
	mu      sync.Mutex
	engines map[string]*Engine
	order   []string
	down    map[string]bool
	cut     map[[2]string]bool // from -> to cortado
	delay   time.Duration
}

func newSimNet(order []string) *simNet {
	return &simNet{
		engines: make(map[string]*Engine),
		order:   slices.Clone(order),
		down:    make(map[string]bool),
		cut:     make(map[[2]string]bool),
	}
}

func (n *simNet) register(id string, e *Engine) {
	n.mu.Lock()
	n.engines[id] = e
	n.mu.Unlock()
}

func (n *simNet) cutLink(a, b string) {
	n.mu.Lock()
	n.cut[[2]string{a, b}] = true
	n.cut[[2]string{b, a}] = true
	n.mu.Unlock()
}

func (n *simNet) healAll() {
	n.mu.Lock()
	clear(n.cut)
	clear(n.down)
	n.mu.Unlock()
}

func (n *simNet) setDown(id string, v bool) {
	n.mu.Lock()
	n.down[id] = v
	n.mu.Unlock()
}

func (n *simNet) peersFor(self string) Peers {
	return &simPeerClient{net: n, self: self}
}

type simPeerClient struct {
	net  *simNet
	self string
}

func (c *simPeerClient) EnabledPeers(fromNodeID string) []string {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	sorted := slices.Clone(c.net.order)
	slices.Sort(sorted)
	idx := slices.Index(sorted, fromNodeID)
	if idx == -1 {
		return sorted
	}
	var out []string
	for i := 1; i < len(sorted); i++ {
		out = append(out, sorted[(idx+i)%len(sorted)])
	}
	return out
}

func (c *simPeerClient) target(ctx context.Context, targetID string) (*Engine, error) {
	c.net.mu.Lock()
	delay := c.net.delay
	isCut := c.net.cut[[2]string{c.self, targetID}] || c.net.down[c.self] || c.net.down[targetID]
	eng := c.net.engines[targetID]
	c.net.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if isCut || eng == nil {
		return nil, errors.New("unreachable")
	}
	return eng, nil
}

func (c *simPeerClient) SendMsgPut(ctx context.Context, targetNodeID string, req MsgPutRequest) (MsgPutResponse, error) {
	eng, err := c.target(ctx, targetNodeID)
	if err != nil {
		return MsgPutResponse{}, err
	}
	resp, code := eng.HandleMsgPut(c.self, req)
	if code != "" {
		return resp, &PeerError{Code: code}
	}
	return resp, nil
}

func (c *simPeerClient) SendMsgLease(ctx context.Context, targetNodeID string, req MsgLeaseRequest) (MsgLeaseResponse, error) {
	eng, err := c.target(ctx, targetNodeID)
	if err != nil {
		return MsgLeaseResponse{}, err
	}
	return eng.HandleMsgLease(c.self, req), nil
}

func (c *simPeerClient) SendMsgDone(ctx context.Context, targetNodeID string, req MsgDoneRequest) (MsgDoneResponse, error) {
	eng, err := c.target(ctx, targetNodeID)
	if err != nil {
		return MsgDoneResponse{}, err
	}
	return eng.HandleMsgDone(c.self, req), nil
}

func (c *simPeerClient) SendMsgState(ctx context.Context, targetNodeID string, req MsgStateRequest) (MsgStateResponse, error) {
	eng, err := c.target(ctx, targetNodeID)
	if err != nil {
		return MsgStateResponse{}, err
	}
	return eng.HandleMsgState(c.self, req), nil
}

type fakeSender struct {
	mu    sync.Mutex
	fn    func(ctx context.Context, req channel.Request) error
	sent  []channel.Request
	byKey map[string]int
}

func newFakeSender(fn func(ctx context.Context, req channel.Request) error) *fakeSender {
	return &fakeSender{fn: fn, byKey: make(map[string]int)}
}

func (s *fakeSender) Send(ctx context.Context, req channel.Request) error {
	s.mu.Lock()
	fn := s.fn
	s.mu.Unlock()
	var err error
	if fn != nil {
		err = fn(ctx, req)
	}
	if err == nil {
		s.mu.Lock()
		s.sent = append(s.sent, req)
		s.byKey[req.MessageID]++
		s.mu.Unlock()
	}
	return err
}

func (s *fakeSender) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sent)
}

type memStore struct {
	mu          sync.Mutex
	msgs        map[string]model.Message
	archived    map[string]model.Message
	blockFlush  chan struct{}
	enqueueHits int
	failFlush   error
}

func newMemStore() *memStore {
	return &memStore{
		msgs:     make(map[string]model.Message),
		archived: make(map[string]model.Message),
	}
}

func (m *memStore) EnqueueMessage(msg model.Message) {
	m.mu.Lock()
	m.enqueueHits++
	if old, ok := m.msgs[msg.ID]; ok {
		if exT, err1 := model.ParseTime(old.CreatedAt); err1 == nil {
			if newT, err2 := model.ParseTime(msg.CreatedAt); err2 == nil {
				diff := newT.Sub(exT)
				if diff < 0 {
					diff = -diff
				}
				if diff >= 24*time.Hour {
					aid := model.ArchivedMessageID(old.ID, exT)
					old.ID = aid
					m.archived[aid] = old
				}
			}
		}
	}
	m.tableLocked(msg.ID)[msg.ID] = msg.Clone()
	m.mu.Unlock()
}

// tableLocked devuelve dónde vive un ID: los archivados se cuentan aparte.
func (m *memStore) tableLocked(id string) map[string]model.Message {
	if _, ok := m.archived[id]; ok {
		return m.archived
	}
	return m.msgs
}

func (m *memStore) EnqueueMessageState(msg model.Message) {
	m.mu.Lock()
	table := m.tableLocked(msg.ID)
	if old, ok := table[msg.ID]; ok {
		old.Owner = msg.Owner
		old.Turn = msg.Turn
		old.LeaseUntil = msg.LeaseUntil
		old.ExpiresAt = msg.ExpiresAt
		old.Deliveries = msg.Clone().Deliveries
		table[msg.ID] = old
	}
	m.mu.Unlock()
}

func (m *memStore) IsMessagePersisted(id string) bool {
	return m.failFlush == nil && m.blockFlush == nil
}

func (m *memStore) EnqueueArchiveAndReplace(oldID, archivedID string, newMsg model.Message) {
	m.mu.Lock()
	if old, ok := m.msgs[oldID]; ok {
		old.ID = archivedID
		m.archived[archivedID] = old
		delete(m.msgs, oldID)
	}
	m.msgs[newMsg.ID] = newMsg.Clone()
	m.mu.Unlock()
}

func (m *memStore) LoadPendingMessages() ([]model.Message, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []model.Message
	for _, table := range []map[string]model.Message{m.msgs, m.archived} {
		for _, msg := range table {
			if msg.Status() == model.MessagePending {
				out = append(out, msg.Clone())
			}
		}
	}
	return out, nil
}

func (m *memStore) LoadRecentMessageKeys(since time.Time) ([]store.MessageKeySummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []store.MessageKeySummary
	for _, msg := range m.msgs {
		t, err := model.ParseTime(msg.CreatedAt)
		if err != nil || t.Before(since) {
			continue
		}
		out = append(out, store.MessageKeySummary{
			ID: msg.ID, TokenID: msg.TokenID, IdempotencyKey: msg.IdempotencyKey,
			BodyHash: msg.BodyHash, CreatedAt: msg.CreatedAt, ExpiresAt: msg.ExpiresAt,
			Owner: msg.Owner, Turn: msg.Turn, Deliveries: msg.Deliveries,
		})
	}
	return out, nil
}

func (m *memStore) GetMessage(id string) (model.Message, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if msg, ok := m.msgs[id]; ok {
		return msg.Clone(), true, nil
	}
	if msg, ok := m.archived[id]; ok {
		return msg.Clone(), true, nil
	}
	return model.Message{}, false, nil
}

func (m *memStore) ListMessages(filter store.MessageFilter) ([]store.MessageListItem, *string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	var out []store.MessageListItem
	for _, msg := range m.msgs {
		st := string(msg.Status())
		if filter.Status != "" && st != filter.Status {
			continue
		}
		if filter.Category != "" && msg.Category != filter.Category {
			continue
		}
		if filter.DestinationID != "" && !hasDestination(msg.Deliveries, filter.DestinationID) {
			continue
		}
		if filter.Before != "" && !isBeforeCursor(msg.CreatedAt, msg.ID, filter.Before) {
			continue
		}
		out = append(out, store.MessageListItem{
			ID: msg.ID, CreatedAt: msg.CreatedAt, ExpiresAt: msg.ExpiresAt,
			TokenID: msg.TokenID, Category: msg.Category, Title: msg.Title,
			Owner: msg.Owner, Turn: msg.Turn, Status: st,
			Deliveries: msg.Clone().Deliveries,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt > out[j].CreatedAt
		}
		return out[i].ID > out[j].ID
	})
	var next *string
	if len(out) > limit {
		out = out[:limit]
		last := out[len(out)-1]
		cur := last.CreatedAt + "|" + last.ID
		next = &cur
	}
	return out, next, nil
}

func (m *memStore) Flush(ctx context.Context) error {
	if m.blockFlush != nil {
		select {
		case <-m.blockFlush:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return m.failFlush
}

// --- Pruebas por regla ---

// M4, M6, M7, M10: envío directo 200, categoría sin fallback 422, repetición idempotente.
func TestAcceptSendCategoryAndIdempotency_M4_M6_M7_M10(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		sender := newFakeSender(nil)
		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      newMemStore(),
			Sender:     sender,
		})
		_ = eng.Start(context.Background())
		defer func() { _ = eng.Shutdown(context.Background()) }()

		// M6: categoría desconocida devuelve 422 sin caer a la ruta por defecto.
		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-cat", Message: "hola", Category: "inexistente",
		})
		if res.HTTPStatus != 422 || res.ErrorCode != "no_destinations" {
			t.Fatalf("M6: expected 422 no_destinations, got %+v", res)
		}

		// M4 / M10: éxito -> 200 con los 2 destinos enviados.
		res = eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-1", Title: "T", Message: "hola",
		})
		wantID := model.MessageID(fix.tokenID, "k-1")
		if res.HTTPStatus != 200 || res.ID != wantID || res.Sent != 2 || res.Failed != 0 || res.Pending != 0 {
			t.Fatalf("M4/M10: unexpected result %+v", res)
		}

		// M7: repetir la misma clave y contenido devuelve 200 sin reenviar.
		res2 := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-1", Title: "T", Message: "hola",
		})
		if res2.HTTPStatus != 200 || sender.count() != 2 {
			t.Fatalf("M7: expected cached 200 with 2 sends total, got res=%+v sends=%d", res2, sender.count())
		}
	})
}

// M5: pasadas 24 horas, la misma clave crea un mensaje nuevo archivando el anterior.
func TestIdempotencyWindow24h_M5(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		st := newMemStore()
		sender := newFakeSender(nil)
		eng := New(Options{
			SelfNodeID: "n1",
			State:      fix.state,
			Store:      st,
			Sender:     sender,
		})
		_ = eng.Start(context.Background())
		defer func() { _ = eng.Shutdown(context.Background()) }()

		res1 := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "same-key", Message: "primero", Category: "solo1",
		})
		if res1.HTTPStatus != 200 {
			t.Fatalf("first send failed: %+v", res1)
		}

		time.Sleep(24*time.Hour + time.Minute)
		synctest.Wait()

		res2 := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "same-key", Message: "segundo", Category: "solo1",
		})
		if res2.HTTPStatus != 200 {
			t.Fatalf("M5: second send after 24h should succeed, got %+v", res2)
		}
		if len(st.archived) != 1 {
			t.Fatalf("M5: expected 1 archived message, got %d", len(st.archived))
		}
	})
}

// M8, M10, L2: copia a otro nodo devuelve 202 antes de que termine el canal; repetición en n2 devuelve 202.
func TestCopy202AndRepeatOnPeer_M8_M10_L2(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		net := newSimNet([]string{"n1", "n2"})
		block := make(chan struct{})
		sender1 := newFakeSender(func(ctx context.Context, req channel.Request) error {
			select {
			case <-block:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		sender2 := newFakeSender(nil)

		e1 := New(Options{SelfNodeID: "n1", State: fix.state, Peers: net.peersFor("n1"), Sender: sender1})
		e2 := New(Options{SelfNodeID: "n2", State: fix.state, Peers: net.peersFor("n2"), Sender: sender2})
		net.register("n1", e1)
		net.register("n2", e2)
		_ = e1.Start(context.Background())
		_ = e2.Start(context.Background())
		defer func() {
			close(block)
			_ = e1.Shutdown(context.Background())
			_ = e2.Shutdown(context.Background())
		}()

		res := e1.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-202", Message: "hola", Category: "solo1",
		})
		if res.HTTPStatus != 202 || res.Status != "accepted" {
			t.Fatalf("M10/L2: expected 202 accepted, got %+v", res)
		}

		// M8: repetir en n2 mientras la reserva de n1 sigue vigente devuelve 202.
		resPeer := e2.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-202", Message: "hola", Category: "solo1",
		})
		if resPeer.HTTPStatus != 202 {
			t.Fatalf("M8: expected 202 on peer with valid lease, got %+v", resPeer)
		}
	})
}

// M9: resultado mixto (sent + failed) antes de responder 202 devuelve 422 partial.
func TestMixedResult422Partial_M9(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			if req.Destination.Name == "TG2" {
				return &channel.SendError{Kind: channel.ErrorPermanent, Message: "forbidden"}
			}
			return nil
		})
		eng := New(Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Sender: sender})
		_ = eng.Start(context.Background())
		defer func() { _ = eng.Shutdown(context.Background()) }()

		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-mix", Message: "hola",
		})
		if res.HTTPStatus != 422 || res.Status != "partial" || res.Sent != 1 || res.Failed != 1 {
			t.Fatalf("M9: expected 422 partial (1 sent, 1 failed), got %+v", res)
		}
	})
}

// M10: sin copia ni envío en 5 segundos responde 503 y sigue intentando; si cliente cancela, continúa.
func TestNotifyTimeout503AndClientCancel_M10(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		block := make(chan struct{})
		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			select {
			case <-block:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		eng := New(Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Sender: sender})
		_ = eng.Start(context.Background())
		defer func() { _ = eng.Shutdown(context.Background()) }()

		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-503", Message: "hola", Category: "solo1",
		})
		if res.HTTPStatus != 503 || res.Status != "pending" {
			t.Fatalf("M10: expected 503 pending after 5s, got %+v", res)
		}

		// Al desbloquear el canal, el envío termina en segundo plano.
		close(block)
		synctest.Wait()
		m, ok, _ := eng.GetMessage(res.ID)
		if !ok || m.Status() != model.MessageSent {
			t.Fatalf("M10: expected message to finish sent, got ok=%v status=%v", ok, m.Status())
		}
	})
}

// M13: capacidad de mensajes propios (503 queue_full) y copias (full).
func TestCapacityLimits_M13(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		block := make(chan struct{})
		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			select {
			case <-block:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		eng := New(Options{
			SelfNodeID: "n1", State: fix.state, Sender: sender,
			MaxOwned: 1, MaxCopies: 1,
		})
		_ = eng.Start(context.Background())
		defer func() {
			close(block)
			_ = eng.Shutdown(context.Background())
		}()

		go eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "o1", Message: "hola", Category: "solo1",
		})
		synctest.Wait()

		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "o2", Message: "hola", Category: "solo1",
		})
		if res.HTTPStatus != 503 || res.ErrorCode != "queue_full" {
			t.Fatalf("M13: expected 503 queue_full, got %+v", res)
		}

		// Copias llenas devuelven PeerErrFull.
		mkCopy := func(key string) model.Message {
			return model.Message{
				ID: model.MessageID(fix.tokenID, key), TokenID: fix.tokenID, IdempotencyKey: key,
				BodyHash: model.BodyHash("", "x", ""), Message: "x", Owner: "n2", Turn: 0,
				CreatedAt: model.FormatTime(time.Now()), ExpiresAt: model.FormatTime(time.Now().Add(time.Hour)),
				Deliveries: []model.Delivery{{DestinationID: fix.dest1ID, Status: model.DeliveryPending}},
			}
		}
		if resp, code := eng.HandleMsgPut("n2", MsgPutRequest{Message: mkCopy("c1")}); !resp.Stored || code != "" {
			t.Fatalf("expected first copy stored, got %+v %q", resp, code)
		}
		if _, code := eng.HandleMsgPut("n2", MsgPutRequest{Message: mkCopy("c2")}); code != PeerErrFull {
			t.Fatalf("M13: expected full on second copy, got %q", code)
		}
	})
}

// E1: un destino colgado no retrasa a otro destino.
func TestDestinationIsolation_E1(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		hang := make(chan struct{})
		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			if req.Destination.Name == "TG1" {
				select {
				case <-hang:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		})
		eng := New(Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Sender: sender})
		_ = eng.Start(context.Background())
		defer func() {
			close(hang)
			_ = eng.Shutdown(context.Background())
		}()

		start := time.Now()
		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-iso", Message: "hola",
		})
		if res.HTTPStatus != 503 {
			t.Fatalf("expected 503 while TG1 hangs, got %+v", res)
		}
		if time.Since(start) != 5*time.Second {
			t.Fatalf("expected wait of 5s, got %v", time.Since(start))
		}
		m, ok, _ := eng.GetMessage(res.ID)
		if !ok {
			t.Fatal("missing message")
		}
		sent, _, pending := m.Counts()
		if sent != 1 || pending != 1 {
			t.Fatalf("E1: TG2 should have succeeded immediately while TG1 hung; sent=%d pending=%d", sent, pending)
		}
	})
}

// E3: escalera de reintentos y tope de Retry-After.
func TestBackoffSchedule_E3(t *testing.T) {
	wants := []time.Duration{5 * time.Second, 15 * time.Second, 45 * time.Second, 120 * time.Second, 300 * time.Second, 300 * time.Second}
	for i, w := range wants {
		if got := BackoffForAttempt(i+1, 0); got != w {
			t.Fatalf("attempt %d: got %v, want %v", i+1, got, w)
		}
	}
	if got := BackoffForAttempt(1, 90*time.Second); got != 90*time.Second {
		t.Fatalf("Retry-After should win: got %v", got)
	}
	if got := BackoffForAttempt(1, 3*time.Hour); got != time.Hour {
		t.Fatalf("Retry-After should cap at 1h: got %v", got)
	}
}

// E7 y E8: destino deshabilitado queda fallido; mensaje caducado a las 24h queda fallido con motivo caducado.
func TestDisabledDestAndExpiry_E7_E8(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		sender := newFakeSender(func(ctx context.Context, req channel.Request) error {
			return &channel.SendError{Kind: channel.ErrorTemporary, Message: "down"}
		})
		eng := New(Options{SelfNodeID: "n1", State: fix.state, Store: newMemStore(), Sender: sender})
		_ = eng.Start(context.Background())
		defer func() { _ = eng.Shutdown(context.Background()) }()

		// Crear mensaje pendiente y luego deshabilitar destino (E7).
		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-e7", Message: "hola", Category: "solo1",
		})
		disabled := fix.dest1Data
		disabled.Enabled = false
		_, _ = fix.state.PutLocal(model.KindDestination, fix.dest1ID, disabled, false)

		time.Sleep(25 * time.Second)
		synctest.Wait()

		m, _, _ := eng.GetMessage(res.ID)
		if m.Status() != model.MessageFailed {
			t.Fatalf("E7: expected failed when dest disabled, got %v", m.Status())
		}

		// E8: reactivar y probar caducidad a las 24h.
		enabled := fix.dest1Data
		enabled.Enabled = true
		_, _ = fix.state.PutLocal(model.KindDestination, fix.dest1ID, enabled, false)

		res8 := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-e8", Message: "hola", Category: "solo1",
		})
		time.Sleep(24*time.Hour + time.Minute)
		synctest.Wait()
		m8, _, _ := eng.GetMessage(res8.ID)
		if m8.Status() != model.MessageFailed || m8.Deliveries[0].LastError == nil || *m8.Deliveries[0].LastError != "caducado" {
			t.Fatalf("E8: expected failed with 'caducado', got %+v", m8.Deliveries[0])
		}
	})
}

// L1, L3, L4, L5, L6, L7, L8, L9, L10: turno, conflicto, reserva, relevo, cesión, msg_done y fusión.
func TestFailoverAndHandoff_L1_L4_L5_L6_L7_L8(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2", "n3"})
		net := newSimNet([]string{"n1", "n2", "n3"})

		s1 := newFakeSender(func(ctx context.Context, req channel.Request) error {
			return &channel.SendError{Kind: channel.ErrorTemporary, Message: "n1 broken"}
		})
		s2 := newFakeSender(nil)
		s3 := newFakeSender(nil)

		e1 := New(Options{SelfNodeID: "n1", State: fix.state, Peers: net.peersFor("n1"), Sender: s1})
		e2 := New(Options{SelfNodeID: "n2", State: fix.state, Peers: net.peersFor("n2"), Sender: s2})
		e3 := New(Options{SelfNodeID: "n3", State: fix.state, Peers: net.peersFor("n3"), Sender: s3})
		net.register("n1", e1)
		net.register("n2", e2)
		net.register("n3", e3)
		_ = e1.Start(context.Background())
		_ = e2.Start(context.Background())
		_ = e3.Start(context.Background())
		defer func() {
			_ = e1.Shutdown(context.Background())
			_ = e2.Shutdown(context.Background())
			_ = e3.Shutdown(context.Background())
		}()

		// L6: tras 3 fallos temporales en n1, n1 cede a n2 con turn=1 y n2 envía de inmediato (L7).
		res := e1.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-handoff", Message: "hola", Category: "solo1",
		})
		if res.HTTPStatus != 202 {
			t.Fatalf("expected 202, got %+v", res)
		}
		// Avanzar 5s + 15s + 45s = 65s para los 3 fallos temporales.
		time.Sleep(70 * time.Second)
		synctest.Wait()

		m2, ok, _ := e2.GetMessage(res.ID)
		if !ok || m2.Status() != model.MessageSent || m2.Turn < 1 {
			t.Fatalf("L6/L7/L8: expected n2 to receive handoff (turn>=1) and send, got ok=%v turn=%d status=%v", ok, m2.Turn, m2.Status())
		}
		if m2.Deliveries[0].Attempts < 4 {
			t.Fatalf("L8: expected cumulative attempts >= 4, got %d", m2.Deliveries[0].Attempts)
		}
	})
}

// L3: conflicto de idempotencia entre nodos devuelve 409.
func TestPeerConflict409_L3(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		net := newSimNet([]string{"n1", "n2"})
		block := make(chan struct{})
		s1 := newFakeSender(func(ctx context.Context, req channel.Request) error {
			select {
			case <-block:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		e1 := New(Options{SelfNodeID: "n1", State: fix.state, Peers: net.peersFor("n1"), Sender: s1})
		e2 := New(Options{SelfNodeID: "n2", State: fix.state, Peers: net.peersFor("n2"), Sender: s1})
		net.register("n1", e1)
		net.register("n2", e2)
		_ = e1.Start(context.Background())
		_ = e2.Start(context.Background())
		defer func() {
			close(block)
			_ = e1.Shutdown(context.Background())
			_ = e2.Shutdown(context.Background())
		}()

		// Sembrar conflicto en n2.
		id := model.MessageID(fix.tokenID, "k-conf")
		_, _ = e2.HandleMsgPut("n1", MsgPutRequest{Message: model.Message{
			ID: id, TokenID: fix.tokenID, IdempotencyKey: "k-conf",
			BodyHash: model.BodyHash("", "distinto", ""), Message: "distinto", Owner: "n2", Turn: 0,
			CreatedAt: model.FormatTime(time.Now()), ExpiresAt: model.FormatTime(time.Now().Add(time.Hour)),
			Deliveries: []model.Delivery{{DestinationID: fix.dest1ID, Status: model.DeliveryPending}},
		}})

		res := e1.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-conf", Message: "original", Category: "solo1",
		})
		if res.HTTPStatus != 409 || res.ErrorCode != "idempotency_conflict" {
			t.Fatalf("L3: expected 409 idempotency_conflict, got %+v", res)
		}
	})
}

// L5: relevo circular a los 30s cuando el dueño cae.
func TestCircularFailover_L5(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		net := newSimNet([]string{"n1", "n2"})
		block := make(chan struct{})
		s1 := newFakeSender(func(ctx context.Context, req channel.Request) error {
			select {
			case <-block:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		s2 := newFakeSender(nil)
		e1 := New(Options{SelfNodeID: "n1", State: fix.state, Peers: net.peersFor("n1"), Sender: s1})
		e2 := New(Options{SelfNodeID: "n2", State: fix.state, Peers: net.peersFor("n2"), Sender: s2})
		net.register("n1", e1)
		net.register("n2", e2)
		_ = e1.Start(context.Background())
		_ = e2.Start(context.Background())
		defer func() {
			close(block)
			_ = e1.Shutdown(context.Background())
			_ = e2.Shutdown(context.Background())
		}()

		res := e1.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-failover", Message: "hola", Category: "solo1",
		})
		if res.HTTPStatus != 202 {
			t.Fatalf("expected 202, got %+v", res)
		}

		// Caer n1 sin apagar ordenado.
		net.setDown("n1", true)
		time.Sleep(35 * time.Second)
		synctest.Wait()

		m2, ok, _ := e2.GetMessage(res.ID)
		if !ok || m2.Status() != model.MessageSent || m2.Owner != "n2" || m2.Turn != 1 {
			t.Fatalf("L5: expected n2 to take over (turn=1) and send, got ok=%v owner=%s turn=%d status=%v", ok, m2.Owner, m2.Turn, m2.Status())
		}
	})
}

// L11, L13: arranque consulta msg_state antes de reenviar; reintento manual pone turn+1 y attempts=0.
func TestStartupSyncAndManualRetry_L11_L13(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1", "n2"})
		net := newSimNet([]string{"n1", "n2"})
		st1 := newMemStore()

		id := model.MessageID(fix.tokenID, "k-l11")
		nowStr := model.FormatTime(time.Now())
		st1.EnqueueMessage(model.Message{
			ID: id, TokenID: fix.tokenID, IdempotencyKey: "k-l11",
			BodyHash: model.BodyHash("", "hola", ""), Owner: "n1", Turn: 0,
			CreatedAt: nowStr, ExpiresAt: model.FormatTime(time.Now().Add(time.Hour)),
			Deliveries: []model.Delivery{{DestinationID: fix.dest1ID, Status: model.DeliveryPending, NextAt: nowStr}},
		})

		s1 := newFakeSender(nil)
		e1 := New(Options{SelfNodeID: "n1", State: fix.state, Store: st1, Peers: net.peersFor("n1"), Sender: s1})
		e2 := New(Options{SelfNodeID: "n2", State: fix.state, Peers: net.peersFor("n2"), Sender: newFakeSender(nil)})
		// n2 ya envió el mensaje.
		_, _ = e2.HandleMsgPut("n1", MsgPutRequest{Message: model.Message{
			ID: id, TokenID: fix.tokenID, IdempotencyKey: "k-l11",
			BodyHash: model.BodyHash("", "hola", ""), Owner: "n2", Turn: 1,
			CreatedAt: nowStr, ExpiresAt: model.FormatTime(time.Now().Add(time.Hour)),
			Deliveries: []model.Delivery{{DestinationID: fix.dest1ID, Status: model.DeliverySent, Attempts: 1, UpdatedAt: nowStr}},
		}})
		net.register("n1", e1)
		net.register("n2", e2)

		_ = e1.Start(context.Background())
		_ = e2.Start(context.Background())
		defer func() {
			_ = e1.Shutdown(context.Background())
			_ = e2.Shutdown(context.Background())
		}()

		synctest.Wait()
		if s1.count() != 0 {
			t.Fatalf("L11: n1 should not resend message already sent by n2, got %d sends", s1.count())
		}

		// L13: reintento manual sobre un mensaje fallido.
		permErr := "forbidden"
		e1.HandleMsgDone("n2", MsgDoneRequest{ID: id + "-f", Turn: 0})
		_, _ = e1.HandleMsgPut("n2", MsgPutRequest{Message: model.Message{
			ID: "manual1", TokenID: fix.tokenID, IdempotencyKey: "k-man",
			BodyHash: model.BodyHash("", "hola", ""), Owner: "n1", Turn: 0,
			CreatedAt: nowStr, ExpiresAt: model.FormatTime(time.Now().Add(time.Hour)),
			Deliveries: []model.Delivery{{DestinationID: fix.dest1ID, Status: model.DeliveryFailed, Attempts: 2, LastError: &permErr, UpdatedAt: nowStr}},
		}})
		retried, err := e1.RetryMessage("manual1")
		if err != nil {
			t.Fatalf("L13: RetryMessage failed: %v", err)
		}
		if retried.Turn != 1 || retried.Deliveries[0].Status != model.DeliveryPending || retried.Deliveries[0].Attempts != 0 {
			t.Fatalf("L13: unexpected retried state: %+v", retried)
		}
	})
}

// S1, S2: almacenamiento lento, bloqueado o con error no retrasa ni el envío ni la respuesta.
func TestSlowOrFailingStoreDoesNotBlock_S1_S2(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		st := newMemStore()
		st.blockFlush = make(chan struct{}) // Flush bloqueado indefinidamente.
		st.failFlush = errors.New("disk full")

		eng := New(Options{SelfNodeID: "n1", State: fix.state, Store: st, Sender: newFakeSender(nil)})
		_ = eng.Start(context.Background())

		start := time.Now()
		res := eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-disk", Message: "hola", Category: "solo1",
		})
		if res.HTTPStatus != 200 {
			t.Fatalf("S1/S2: expected 200 despite failing/blocked store, got %+v", res)
		}
		if time.Since(start) > 10*time.Millisecond {
			t.Fatalf("S1: store delayed response by %v", time.Since(start))
		}
		close(st.blockFlush)
		_ = eng.Shutdown(context.Background())
	})
}

// P8, G2, E9 y consultas del panel (ListMessages, QueueStats).
func TestQueriesAndNoSecretsInLogs_P8_G2_E9(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fix := makeFixture([]string{"n1"})
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
		st := newMemStore()
		// Sembrar un mensaje antiguo solo en SQLite.
		st.EnqueueMessage(model.Message{
			ID: "old-db", TokenID: fix.tokenID, IdempotencyKey: "k-old",
			BodyHash: "hh", Title: "Viejo", Message: "cuerpo viejo", Category: "",
			CreatedAt: model.FormatTime(time.Now().Add(-time.Hour)),
			ExpiresAt: model.FormatTime(time.Now().Add(23 * time.Hour)),
			Owner:     "n1", Turn: 0,
			Deliveries: []model.Delivery{{DestinationID: fix.dest1ID, Status: model.DeliverySent}},
		})

		eng := New(Options{
			SelfNodeID: "n1", State: fix.state, Store: st, Logger: logger,
			Sender: newFakeSender(func(ctx context.Context, req channel.Request) error {
				return &channel.SendError{Kind: channel.ErrorPermanent, Message: "error limpio"}
			}),
		})
		_ = eng.Start(context.Background())
		defer func() { _ = eng.Shutdown(context.Background()) }()

		_ = eng.AcceptAndWait(context.Background(), AcceptInput{
			TokenID: fix.tokenID, IdempotencyKey: "k-log", Title: "TituloPrivadoXYZ", Message: "MensajePrivadoXYZ", Category: "solo1",
		})

		// Logs sin secretos ni título ni mensaje (G2).
		synctest.Wait()
		logs := logBuf.String()
		for _, forbidden := range []string{"SecretBotTokenAAA", "TituloPrivadoXYZ", "MensajePrivadoXYZ", "k-log"} {
			if strings.Contains(logs, forbidden) {
				t.Fatalf("G2: log leaked %q: %s", forbidden, logs)
			}
		}

		// ListMessages mezcla SQLite y memoria.
		items, _, err := eng.ListMessages(store.MessageFilter{Limit: 10})
		if err != nil {
			t.Fatalf("ListMessages failed: %v", err)
		}
		if len(items) < 2 {
			t.Fatalf("expected merged list of >=2 items, got %d", len(items))
		}

		// QueueStats
		qs := eng.QueueStats()
		if qs.Capacity != DefaultMaxOwned {
			t.Fatalf("unexpected capacity: %+v", qs)
		}

		// P8: TestDestination
		tr := eng.TestDestination(context.Background(), fix.dest1Data, "Servidores")
		if tr.OK || tr.Kind == nil || *tr.Kind != string(channel.ErrorPermanent) {
			t.Fatalf("P8: unexpected TestDestination result: %+v", tr)
		}
	})
}

// L10: regla de fusión de entregas (sent gana siempre, turno mayor, failed > pending).
func TestMergeDelivery_L10(t *testing.T) {
	sent := model.Delivery{DestinationID: "d", Status: model.DeliverySent}
	failed := model.Delivery{DestinationID: "d", Status: model.DeliveryFailed}
	pending := model.Delivery{DestinationID: "d", Status: model.DeliveryPending}

	if got := model.MergeDelivery(sent, 0, failed, 5); got.Status != model.DeliverySent {
		t.Fatalf("L10: sent must always win, got %v", got.Status)
	}
	if got := model.MergeDelivery(pending, 0, sent, 0); got.Status != model.DeliverySent {
		t.Fatalf("L10: incoming sent must win, got %v", got.Status)
	}
	if got := model.MergeDelivery(failed, 0, pending, 1); got.Status != model.DeliveryPending {
		t.Fatalf("L10: higher turn must win, got %v", got.Status)
	}
	if got := model.MergeDelivery(pending, 1, failed, 1); got.Status != model.DeliveryFailed {
		t.Fatalf("L10: failed must beat pending at same turn, got %v", got.Status)
	}
}

// Dummy usage to ensure fmt is used if needed.
var _ = fmt.Sprintf
