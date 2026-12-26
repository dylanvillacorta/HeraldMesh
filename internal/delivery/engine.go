package delivery

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
)

// Options configura un Engine de entrega.
type Options struct {
	SelfNodeID string
	State      *state.State
	Store      MessageStore
	Peers      Peers
	Sender     channel.Sender
	Logger     *slog.Logger
	Now        func() time.Time

	// Parámetros ajustables (0 usa los valores de diseno.md).
	NotifyWait           time.Duration
	MaxOwned             int
	MaxOwnedBytes        int
	MaxCopies            int
	MaxCopiesBytes       int
	MaxConcurrentPerDest int
	AttemptTimeout       time.Duration
	MessageTTL           time.Duration
	LeaseInterval        time.Duration
	FailoverStep         time.Duration
	CopyRetryInterval    time.Duration
	DoneRetryWindow      time.Duration
	DoneRetryInterval    time.Duration
	FailoverStateTimeout time.Duration
	StartupStateTimeout  time.Duration
	ShutdownWait         time.Duration
	HandoffThreshold     int
	// Operational permite consultar si el nodo está operativo (no retirado, etc.).
	Operational func() bool
}

type config struct {
	notifyWait           time.Duration
	MaxOwned             int
	MaxOwnedBytes        int
	MaxCopies            int
	MaxCopiesBytes       int
	MaxConcurrentPerDest int
	AttemptTimeout       time.Duration
	MessageTTL           time.Duration
	LeaseInterval        time.Duration
	FailoverStep         time.Duration
	CopyRetryInterval    time.Duration
	DoneRetryWindow      time.Duration
	DoneRetryInterval    time.Duration
	FailoverStateTimeout time.Duration
	StartupStateTimeout  time.Duration
	ShutdownWait         time.Duration
	HandoffThreshold     int
}

type msgRecord struct {
	msg           model.Message
	bytes         int
	copyConfirmed bool
	conflict      bool
	copyPeers     map[string]bool // nodos que confirmaron msg_put
	nextCopyAt    time.Time
	lastLeaseAt   time.Time
	nextLeaseAt   time.Time
	consecTemp    map[string]int // fallos temporales seguidos por destino (L6)
	resumes       map[string]*channel.ResumeState
	inFlight      map[string]bool
	handoffQueued bool
	handoffActive bool
	donePending   map[string]time.Time // peer -> deadline hasta cuándo reintentar msg_done (L9)
	nextDoneAt    time.Time
	waiters       []chan NotifyResult
}

func (r *msgRecord) isOwnedPending(self string) bool {
	return r.msg.Owner == self && r.msg.Status() == model.MessagePending
}

func (r *msgRecord) isCopyPending(self string) bool {
	return r.msg.Owner != self && r.msg.Status() == model.MessagePending
}

func (r *msgRecord) hasAnyInFlight() bool {
	return len(r.inFlight) > 0
}

func (r *msgRecord) hasPendingDone(now time.Time) bool {
	for _, deadline := range r.donePending {
		if now.Before(deadline) {
			return true
		}
	}
	return false
}

type sendJob struct {
	msgID      string
	destID     string
	turn       int
	destData   model.DestinationData
	clientName string
	title      string
	message    string
	resume     *channel.ResumeState
}

type destPool struct {
	destID string
	ch     chan sendJob
	active int
	queue  []sendJob
}

// Engine gestiona la aceptación, cola en memoria, reintentos, reserva, relevo,
// cesión y operaciones msg_* (M4–M10, M13, E1–E9, L1–L13).
type Engine struct {
	self        string
	state       *state.State
	store       MessageStore
	peers       Peers
	sender      channel.Sender
	logger      *slog.Logger
	now         func() time.Time
	operational func() bool
	cfg         config

	mu           sync.Mutex
	msgs         map[string]*msgRecord
	ownedPending int
	ownedBytes   int
	copyPending  int
	copyBytes    int
	started      bool
	shuttingDown bool
	pools        map[string]*destPool

	// Control de ciclo de vida para cierre limpio sin goroutines colgadas.
	ctx      context.Context
	cancel   context.CancelFunc
	signalCh chan struct{}
	wg       sync.WaitGroup
}

// New crea un Engine listo para arrancar con Start.
func New(opts Options) *Engine {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	cfg := config{
		notifyWait:           orDefault(opts.NotifyWait, DefaultNotifyWait),
		MaxOwned:             orDefaultInt(opts.MaxOwned, DefaultMaxOwned),
		MaxOwnedBytes:        orDefaultInt(opts.MaxOwnedBytes, DefaultMaxOwnedBytes),
		MaxCopies:            orDefaultInt(opts.MaxCopies, DefaultMaxCopies),
		MaxCopiesBytes:       orDefaultInt(opts.MaxCopiesBytes, DefaultMaxCopiesBytes),
		MaxConcurrentPerDest: orDefaultInt(opts.MaxConcurrentPerDest, DefaultMaxConcurrentPerDest),
		AttemptTimeout:       orDefault(opts.AttemptTimeout, DefaultAttemptTimeout),
		MessageTTL:           orDefault(opts.MessageTTL, DefaultMessageTTL),
		LeaseInterval:        orDefault(opts.LeaseInterval, DefaultLeaseInterval),
		FailoverStep:         orDefault(opts.FailoverStep, DefaultFailoverStep),
		CopyRetryInterval:    orDefault(opts.CopyRetryInterval, DefaultCopyRetryInterval),
		DoneRetryWindow:      orDefault(opts.DoneRetryWindow, DefaultDoneRetryWindow),
		DoneRetryInterval:    orDefault(opts.DoneRetryInterval, DefaultDoneRetryInterval),
		FailoverStateTimeout: orDefault(opts.FailoverStateTimeout, DefaultFailoverStateTimeout),
		StartupStateTimeout:  orDefault(opts.StartupStateTimeout, DefaultStartupStateTimeout),
		ShutdownWait:         orDefault(opts.ShutdownWait, DefaultShutdownWait),
		HandoffThreshold:     orDefaultInt(opts.HandoffThreshold, DefaultHandoffThreshold),
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Engine{
		self:        opts.SelfNodeID,
		state:       opts.State,
		store:       opts.Store,
		peers:       opts.Peers,
		sender:      opts.Sender,
		logger:      logger,
		now:         nowFn,
		operational: opts.Operational,
		cfg:         cfg,
		msgs:        make(map[string]*msgRecord),
		pools:       make(map[string]*destPool),
		ctx:         ctx,
		cancel:      cancel,
		signalCh:    make(chan struct{}, 1),
	}
}

func orDefault(v, def time.Duration) time.Duration {
	if v <= 0 {
		return def
	}
	return v
}

func orDefaultInt(v, def int) int {
	if v <= 0 {
		return def
	}
	return v
}

func msgBytes(m model.Message) int {
	return len(m.Title) + len(m.Message) + len(m.Category) + len(m.IdempotencyKey)
}

func (e *Engine) newRecord(m model.Message, now time.Time) *msgRecord {
	return &msgRecord{
		msg:         m.Clone(),
		bytes:       msgBytes(m),
		copyPeers:   make(map[string]bool),
		consecTemp:  make(map[string]int),
		resumes:     make(map[string]*channel.ResumeState),
		inFlight:    make(map[string]bool),
		donePending: make(map[string]time.Time),
		lastLeaseAt: now,
		nextLeaseAt: now.Add(e.cfg.LeaseInterval),
	}
}

func (e *Engine) isEnabled() bool {
	if e.operational != nil && !e.operational() {
		return false
	}
	snap := e.state.Snapshot()
	nv, ok := snap.NodeByID(e.self)
	if !ok {
		return true
	}
	return nv.Data.Enabled
}

func (e *Engine) signalLoop() {
	select {
	case e.signalCh <- struct{}{}:
	default:
	}
}

func (e *Engine) persistLocked(m model.Message) {
	if e.store != nil {
		// S1: encolar en memoria sin bloquear nunca en SQLite.
		e.store.EnqueueMessage(m)
	}
}

func (e *Engine) archiveAndReplaceLocked(oldRec *msgRecord, newMsg model.Message, now time.Time) {
	oldCreated, err := model.ParseTime(oldRec.msg.CreatedAt)
	if err != nil {
		oldCreated = now
	}
	archivedID := model.ArchivedMessageID(oldRec.msg.ID, oldCreated)
	oldOwned := oldRec.isOwnedPending(e.self)
	oldCopy := oldRec.isCopyPending(e.self)
	if oldOwned {
		e.ownedPending--
		e.ownedBytes -= oldRec.bytes
	} else if oldCopy {
		e.copyPending--
		e.copyBytes -= oldRec.bytes
	}

	newRec := e.newRecord(newMsg, now)
	e.msgs[newMsg.ID] = newRec
	if newRec.isOwnedPending(e.self) {
		e.ownedPending++
		e.ownedBytes += newRec.bytes
	} else if newRec.isCopyPending(e.self) {
		e.copyPending++
		e.copyBytes += newRec.bytes
	}

	if e.store != nil {
		e.store.EnqueueArchiveAndReplace(oldRec.msg.ID, archivedID, newMsg)
	}
}

func (e *Engine) updateCountersDeltaLocked(rec *msgRecord, prevOwnedPending, prevCopyPending bool) {
	curOwned := rec.isOwnedPending(e.self)
	curCopy := rec.isCopyPending(e.self)

	if prevOwnedPending && !curOwned {
		e.ownedPending--
		e.ownedBytes -= rec.bytes
	} else if !prevOwnedPending && curOwned {
		e.ownedPending++
		e.ownedBytes += rec.bytes
	}
	if prevCopyPending && !curCopy {
		e.copyPending--
		e.copyBytes -= rec.bytes
	} else if !prevCopyPending && curCopy {
		e.copyPending++
		e.copyBytes += rec.bytes
	}
}

func (e *Engine) mergeDeliveriesLocked(rec *msgRecord, incoming []model.Delivery, incomingTurn int) bool {
	changed := false
	byDest := make(map[string]int, len(rec.msg.Deliveries))
	for i, d := range rec.msg.Deliveries {
		byDest[d.DestinationID] = i
	}
	for _, in := range incoming {
		idx, ok := byDest[in.DestinationID]
		if !ok {
			rec.msg.Deliveries = append(rec.msg.Deliveries, in.Clone())
			byDest[in.DestinationID] = len(rec.msg.Deliveries) - 1
			changed = true
			continue
		}
		merged := model.MergeDelivery(rec.msg.Deliveries[idx], rec.msg.Turn, in, incomingTurn)
		if merged.Status != rec.msg.Deliveries[idx].Status ||
			merged.Attempts != rec.msg.Deliveries[idx].Attempts ||
			merged.UpdatedAt != rec.msg.Deliveries[idx].UpdatedAt {
			rec.msg.Deliveries[idx] = merged
			changed = true
		}
	}
	return changed
}

func (e *Engine) isWindowExpired(m model.Message, now time.Time) bool {
	created, err := model.ParseTime(m.CreatedAt)
	if err != nil {
		return false
	}
	return !now.Before(created.Add(e.cfg.MessageTTL))
}

func (e *Engine) isMessageExpired(m model.Message, now time.Time) bool {
	exp, err := model.ParseTime(m.ExpiresAt)
	if err != nil {
		return e.isWindowExpired(m, now)
	}
	return !now.Before(exp)
}

func (e *Engine) buildResultLocked(rec *msgRecord) (NotifyResult, bool) {
	if rec.conflict {
		return NotifyResult{
			HTTPStatus:     409,
			ErrorCode:      "idempotency_conflict",
			ErrorMessage:   "la misma clave de idempotencia se usó con otro contenido",
			ID:             rec.msg.ID,
			IdempotencyKey: rec.msg.IdempotencyKey,
		}, true
	}

	sent, failed, pending := rec.msg.Counts()
	status := string(rec.msg.Status())
	if pending == 0 {
		if failed == 0 {
			return NotifyResult{
				HTTPStatus:     200,
				ID:             rec.msg.ID,
				IdempotencyKey: rec.msg.IdempotencyKey,
				Status:         status,
				Sent:           sent,
				Failed:         failed,
				Pending:        pending,
			}, true
		}
		// M9: si todos terminaron y alguno falló, 422 (failed o partial).
		return NotifyResult{
			HTTPStatus:     422,
			ID:             rec.msg.ID,
			IdempotencyKey: rec.msg.IdempotencyKey,
			Status:         status,
			Sent:           sent,
			Failed:         failed,
			Pending:        pending,
		}, true
	}

	if rec.copyConfirmed {
		return NotifyResult{
			HTTPStatus:     202,
			ID:             rec.msg.ID,
			IdempotencyKey: rec.msg.IdempotencyKey,
			Status:         "accepted",
			Sent:           sent,
			Failed:         failed,
			Pending:        pending,
		}, true
	}

	return NotifyResult{
		HTTPStatus:     503,
		ID:             rec.msg.ID,
		IdempotencyKey: rec.msg.IdempotencyKey,
		Status:         "pending",
		Sent:           sent,
		Failed:         failed,
		Pending:        pending,
	}, false
}

func (e *Engine) notifyWaitersLocked(rec *msgRecord) {
	if len(rec.waiters) == 0 {
		return
	}
	res, ready := e.buildResultLocked(rec)
	if !ready {
		return
	}
	waiters := rec.waiters
	rec.waiters = nil
	for _, ch := range waiters {
		ch <- res
		close(ch)
	}
}

// Start carga pendientes y claves recientes desde SQLite, consulta msg_state a
// los pares (L11) y arranca el bucle de planificación.
func (e *Engine) Start(ctx context.Context) error {
	e.mu.Lock()
	if e.started {
		e.mu.Unlock()
		return nil
	}
	e.started = true
	e.mu.Unlock()

	now := e.now().UTC()
	var loadedIDs []string

	if e.store != nil {
		if pending, err := e.store.LoadPendingMessages(); err == nil {
			e.mu.Lock()
			for _, m := range pending {
				rec := e.newRecord(m, now)
				e.msgs[m.ID] = rec
				if rec.isOwnedPending(e.self) {
					e.ownedPending++
					e.ownedBytes += rec.bytes
				} else if rec.isCopyPending(e.self) {
					e.copyPending++
					e.copyBytes += rec.bytes
				}
				loadedIDs = append(loadedIDs, m.ID)
			}
			e.mu.Unlock()
		} else {
			e.logger.Error("error cargando mensajes pendientes", "error", err.Error())
		}
		if keys, err := e.store.LoadRecentMessageKeys(now.Add(-e.cfg.MessageTTL)); err == nil {
			e.mu.Lock()
			for _, k := range keys {
				if _, exists := e.msgs[k.ID]; exists {
					continue
				}
				m := model.Message{
					ID:             k.ID,
					TokenID:        k.TokenID,
					IdempotencyKey: k.IdempotencyKey,
					BodyHash:       k.BodyHash,
					CreatedAt:      k.CreatedAt,
					ExpiresAt:      k.ExpiresAt,
					Owner:          k.Owner,
					Turn:           k.Turn,
					Deliveries:     k.Deliveries,
				}
				e.msgs[k.ID] = e.newRecord(m, now)
			}
			e.mu.Unlock()
		}
	}

	// L11: consultar msg_state a los demás con plazo de 3s antes de reenviar.
	if len(loadedIDs) > 0 && e.peers != nil {
		peers := e.peers.EnabledPeers(e.self)
		if len(peers) > 0 {
			stateCtx, cancel := context.WithTimeout(ctx, e.cfg.StartupStateTimeout)
			e.syncStatesFromPeers(stateCtx, peers, loadedIDs)
			cancel()
		}
	}

	e.wg.Add(1)
	go e.loop()
	return nil
}

func (e *Engine) syncStatesFromPeers(ctx context.Context, peers []string, ids []string) {
	if len(peers) == 0 || len(ids) == 0 {
		return
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var items []MsgStateItem
	for _, p := range peers {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			resp, err := e.peers.SendMsgState(ctx, peer, MsgStateRequest{IDs: ids})
			if err != nil {
				return
			}
			mu.Lock()
			items = append(items, resp.Messages...)
			mu.Unlock()
		}(p)
	}
	wg.Wait()

	if len(items) == 0 {
		return
	}
	now := e.now().UTC()
	e.mu.Lock()
	for _, it := range items {
		rec, ok := e.msgs[it.ID]
		if !ok {
			continue
		}
		prevOwned := rec.isOwnedPending(e.self)
		prevCopy := rec.isCopyPending(e.self)

		if incomingOwnershipWins(it.Turn, it.Owner, rec.msg.Turn, rec.msg.Owner) {
			rec.msg.Turn = it.Turn
			rec.msg.Owner = it.Owner
			rec.lastLeaseAt = now
		}
		e.mergeDeliveriesLocked(rec, it.Deliveries, it.Turn)
		e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
		e.persistLocked(rec.msg)
	}
	e.mu.Unlock()
}

// AcceptAndWait acepta un mensaje (M4–M10, M13) y devuelve el resultado cuando
// se cumple la primera condición (200, 202, 409 o 422) o pasan 5 segundos (503).
// Si ctx se cancela, el envío continúa en segundo plano (M10).
func (e *Engine) AcceptAndWait(ctx context.Context, in AcceptInput) NotifyResult {
	now := e.now().UTC()
	nowStr := model.FormatTime(now)
	msgID := model.MessageID(in.TokenID, in.IdempotencyKey)
	bodyHash := model.BodyHash(in.Title, in.Message, in.Category)

	e.mu.Lock()
	if e.shuttingDown {
		e.mu.Unlock()
		return NotifyResult{
			HTTPStatus:     503,
			ErrorCode:      "unavailable",
			ErrorMessage:   "el nodo se está apagando",
			ID:             msgID,
			IdempotencyKey: in.IdempotencyKey,
		}
	}

	if existing, exists := e.msgs[msgID]; exists {
		if !e.isWindowExpired(existing.msg, now) {
			// L3 / M7: misma clave dentro de la ventana de 24h.
			if existing.msg.BodyHash != bodyHash {
				e.mu.Unlock()
				return NotifyResult{
					HTTPStatus:     409,
					ErrorCode:      "idempotency_conflict",
					ErrorMessage:   "la misma clave de idempotencia se usó con otro contenido",
					ID:             msgID,
					IdempotencyKey: in.IdempotencyKey,
				}
			}

			// M8: si solo tenemos copia y la reserva venció, tomar propiedad.
			if existing.msg.Owner != e.self && existing.msg.Status() == model.MessagePending {
				if e.isLeaseExpiredLocked(existing, now) {
					prevCopy := existing.isCopyPending(e.self)
					existing.msg.Owner = e.self
					existing.msg.Turn++
					existing.copyConfirmed = true
					existing.lastLeaseAt = now
					existing.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
					for i := range existing.msg.Deliveries {
						d := &existing.msg.Deliveries[i]
						if d.Status == model.DeliveryPending && !slices.Contains(d.TriedBy, e.self) {
							d.NextAt = nowStr
						}
					}
					e.updateCountersDeltaLocked(existing, false, prevCopy)
					e.persistLocked(existing.msg)
					e.mu.Unlock()
					e.signalLoop()
					return NotifyResult{
						HTTPStatus:     202,
						ID:             msgID,
						IdempotencyKey: in.IdempotencyKey,
						Status:         "accepted",
					}
				}
				// M8: reserva del dueño sigue vigente -> 202.
				sent, failed, pending := existing.msg.Counts()
				e.mu.Unlock()
				return NotifyResult{
					HTTPStatus:     202,
					ID:             msgID,
					IdempotencyKey: in.IdempotencyKey,
					Status:         "accepted",
					Sent:           sent,
					Failed:         failed,
					Pending:        pending,
				}
			}

			res, ready := e.buildResultLocked(existing)
			if ready {
				e.mu.Unlock()
				return res
			}
			waitCh := make(chan NotifyResult, 1)
			existing.waiters = append(existing.waiters, waitCh)
			e.mu.Unlock()
			e.signalLoop()
			return e.waitForResult(ctx, waitCh, msgID, in.IdempotencyKey)
		}
		// M5: venció la ventana de 24h; caer a crear un mensaje nuevo archivando el anterior.
	}

	// M6: resolver destinos habilitados de la ruta (token, categoría).
	dests := e.state.Snapshot().DestinationsFor(in.TokenID, in.Category)
	if len(dests) == 0 {
		e.mu.Unlock()
		return NotifyResult{
			HTTPStatus:     422,
			ErrorCode:      "no_destinations",
			ErrorMessage:   "no hay destinos habilitados para este token y categoría",
			ID:             msgID,
			IdempotencyKey: in.IdempotencyKey,
		}
	}

	// M13: comprobar capacidad de mensajes propios pendientes.
	dels := make([]model.Delivery, len(dests))
	for i, dv := range dests {
		dels[i] = model.Delivery{
			DestinationID: dv.Record.ID,
			Status:        model.DeliveryPending,
			Attempts:      0,
			NextAt:        nowStr,
			LastError:     nil,
			TriedBy:       []string{},
			UpdatedAt:     nowStr,
		}
	}
	msg := model.Message{
		ID:             msgID,
		TokenID:        in.TokenID,
		IdempotencyKey: in.IdempotencyKey,
		BodyHash:       bodyHash,
		Title:          in.Title,
		Message:        in.Message,
		Category:       in.Category,
		CreatedAt:      nowStr,
		ExpiresAt:      model.FormatTime(now.Add(e.cfg.MessageTTL)),
		Owner:          e.self,
		Turn:           0,
		Deliveries:     dels,
	}
	size := msgBytes(msg)
	if e.ownedPending >= e.cfg.MaxOwned || e.ownedBytes+size > e.cfg.MaxOwnedBytes {
		e.mu.Unlock()
		return NotifyResult{
			HTTPStatus:     503,
			ErrorCode:      "queue_full",
			ErrorMessage:   "la cola de mensajes está llena",
			ID:             msgID,
			IdempotencyKey: in.IdempotencyKey,
		}
	}

	waitCh := make(chan NotifyResult, 1)
	if oldRec, exists := e.msgs[msgID]; exists {
		// M5: archivar el anterior de hace >24h y crear el nuevo.
		e.archiveAndReplaceLocked(oldRec, msg, now)
		e.msgs[msgID].waiters = append(e.msgs[msgID].waiters, waitCh)
	} else {
		rec := e.newRecord(msg, now)
		rec.waiters = append(rec.waiters, waitCh)
		e.msgs[msgID] = rec
		e.ownedPending++
		e.ownedBytes += rec.bytes
		e.persistLocked(msg)
	}
	e.mu.Unlock()

	e.signalLoop()
	return e.waitForResult(ctx, waitCh, msgID, in.IdempotencyKey)
}

func (e *Engine) waitForResult(ctx context.Context, waitCh <-chan NotifyResult, msgID, idemKey string) NotifyResult {
	timer := time.NewTimer(e.cfg.notifyWait)
	defer timer.Stop()

	select {
	case res := <-waitCh:
		return res
	case <-timer.C:
		return e.currentPendingResult(msgID, idemKey)
	case <-ctx.Done():
		// M10: si el cliente corta la conexión, el envío continúa.
		return e.currentPendingResult(msgID, idemKey)
	}
}

func (e *Engine) currentPendingResult(msgID, idemKey string) NotifyResult {
	e.mu.Lock()
	defer e.mu.Unlock()
	if rec, ok := e.msgs[msgID]; ok {
		res, _ := e.buildResultLocked(rec)
		return res
	}
	return NotifyResult{
		HTTPStatus:     503,
		ID:             msgID,
		IdempotencyKey: idemKey,
		Status:         "pending",
	}
}

// RetryMessage vuelve a poner en pendiente los destinos fallidos de un mensaje (L13).
func (e *Engine) RetryMessage(id string) (model.Message, error) {
	e.mu.Lock()
	rec, ok := e.msgs[id]
	if !ok && e.store != nil {
		e.mu.Unlock()
		m, found, err := e.store.GetMessage(id)
		if err != nil {
			return model.Message{}, err
		}
		if !found {
			return model.Message{}, ErrNotFound
		}
		e.mu.Lock()
		if existing, exists := e.msgs[id]; exists {
			rec = existing
		} else {
			rec = e.newRecord(m, e.now().UTC())
			e.msgs[id] = rec
		}
	}
	if rec == nil {
		e.mu.Unlock()
		return model.Message{}, ErrNotFound
	}

	hasFailed := false
	for _, d := range rec.msg.Deliveries {
		if d.Status == model.DeliveryFailed {
			hasFailed = true
			break
		}
	}
	if !hasFailed {
		e.mu.Unlock()
		return model.Message{}, ErrNothingToRetry
	}

	now := e.now().UTC()
	nowStr := model.FormatTime(now)
	prevOwned := rec.isOwnedPending(e.self)
	prevCopy := rec.isCopyPending(e.self)

	rec.msg.Owner = e.self
	rec.msg.Turn++
	rec.msg.ExpiresAt = model.FormatTime(now.Add(e.cfg.MessageTTL))
	rec.copyConfirmed = false
	rec.copyPeers = make(map[string]bool)
	rec.nextCopyAt = time.Time{}
	rec.consecTemp = make(map[string]int)
	rec.lastLeaseAt = now
	rec.nextLeaseAt = now.Add(e.cfg.LeaseInterval)

	for i := range rec.msg.Deliveries {
		d := &rec.msg.Deliveries[i]
		if d.Status == model.DeliveryFailed {
			d.Status = model.DeliveryPending
			d.Attempts = 0
			d.NextAt = nowStr
			d.LastError = nil
			d.TriedBy = []string{}
			d.UpdatedAt = nowStr
			delete(rec.resumes, d.DestinationID)
		}
	}
	e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
	e.persistLocked(rec.msg)
	out := rec.msg.Clone()
	e.mu.Unlock()

	e.signalLoop()
	return out, nil
}

// Shutdown realiza el apagado ordenado (L12):
// rechaza nuevos /notify (503), espera hasta ShutdownWait los envíos en curso,
// cede los pendientes al siguiente nodo que responda y vacía SQLite.
func (e *Engine) Shutdown(ctx context.Context) error {
	e.mu.Lock()
	e.shuttingDown = true
	// Despertar inmediatamente a quienes esperen en /notify.
	for _, rec := range e.msgs {
		if len(rec.waiters) > 0 {
			res, _ := e.buildResultLocked(rec)
			waiters := rec.waiters
			rec.waiters = nil
			for _, ch := range waiters {
				ch <- res
				close(ch)
			}
		}
	}
	e.mu.Unlock()

	// Esperar hasta ShutdownWait a que terminen los envíos en curso.
	waitDeadline := time.NewTimer(e.cfg.ShutdownWait)
	defer waitDeadline.Stop()
	for {
		e.mu.Lock()
		busy := false
		for _, rec := range e.msgs {
			if rec.hasAnyInFlight() {
				busy = true
				break
			}
		}
		e.mu.Unlock()
		if !busy {
			break
		}
		select {
		case <-waitDeadline.C:
			goto handoff
		case <-ctx.Done():
			goto handoff
		case <-time.After(10 * time.Millisecond):
		}
	}

handoff:
	// Ceder los mensajes propios pendientes al siguiente nodo que responda.
	if e.peers != nil {
		peers := e.peers.EnabledPeers(e.self)
		if len(peers) > 0 {
			e.mu.Lock()
			var toHandoff []model.Message
			for _, rec := range e.msgs {
				if rec.isOwnedPending(e.self) {
					m := rec.msg.Clone()
					m.Turn++
					toHandoff = append(toHandoff, m)
				}
			}
			e.mu.Unlock()

			for _, m := range toHandoff {
				for _, peer := range peers {
					m.Owner = peer
					hoCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
					resp, err := e.peers.SendMsgPut(hoCtx, peer, MsgPutRequest{Message: m})
					cancel()
					if err == nil && resp.Stored {
						break
					}
				}
			}
		}
	}

	e.cancel()
	e.wg.Wait()

	if e.store != nil {
		_ = e.store.Flush(ctx)
	}
	return nil
}

func (e *Engine) isLeaseExpiredLocked(rec *msgRecord, now time.Time) bool {
	if e.peers == nil {
		return false
	}
	order := e.state.Snapshot().EnabledNodesCircular(rec.msg.Owner)
	rank := 0
	for i, nv := range order {
		if nv.Record.ID == e.self {
			rank = i + 1
			break
		}
	}
	if rank == 0 {
		return false
	}
	timeout := time.Duration(rank) * e.cfg.FailoverStep
	return !now.Before(rec.lastLeaseAt.Add(timeout))
}

func (e *Engine) loop() {
	defer e.wg.Done()
	defer e.closePools()

	for {
		nextWake := e.step()
		if e.ctx.Err() != nil {
			return
		}
		if nextWake.IsZero() {
			select {
			case <-e.signalCh:
			case <-e.ctx.Done():
				return
			}
			continue
		}
		wait := nextWake.Sub(e.now().UTC())
		if wait <= 0 {
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-e.signalCh:
			timer.Stop()
		case <-e.ctx.Done():
			timer.Stop()
			return
		}
	}
}

func (e *Engine) closePools() {
	e.mu.Lock()
	pools := make([]*destPool, 0, len(e.pools))
	for _, p := range e.pools {
		pools = append(pools, p)
	}
	e.pools = make(map[string]*destPool)
	e.mu.Unlock()

	for _, p := range pools {
		close(p.ch)
	}
}

func (e *Engine) step() time.Time {
	now := e.now().UTC()
	nowStr := model.FormatTime(now)
	snap := e.state.Snapshot()
	var earliest time.Time
	updateEarliest := func(t time.Time) {
		if t.IsZero() {
			return
		}
		if earliest.IsZero() || t.Before(earliest) {
			earliest = t
		}
	}

	var jobs []sendJob
	var copyTargets []struct {
		msg   model.Message
		peers []string
	}
	var leaseItems []MsgLeaseItem
	var doneTargets []struct {
		req   MsgDoneRequest
		peers []string
	}
	var failoverIDs []string
	var handoffMsgs []model.Message

	e.mu.Lock()
	shuttingDown := e.shuttingDown

	var peers []string
	if e.peers != nil {
		peers = e.peers.EnabledPeers(e.self)
	}

	for _, rec := range e.msgs {
		if rec.conflict {
			e.notifyWaitersLocked(rec)
			continue
		}

		// E8: caducidad a las 24h (o desde el último reintento manual).
		if rec.msg.Status() == model.MessagePending {
			if e.isMessageExpired(rec.msg, now) {
				prevOwned := rec.isOwnedPending(e.self)
				prevCopy := rec.isCopyPending(e.self)
				reason := "caducado"
				for i := range rec.msg.Deliveries {
					d := &rec.msg.Deliveries[i]
					if d.Status == model.DeliveryPending {
						d.Status = model.DeliveryFailed
						d.LastError = &reason
						d.UpdatedAt = nowStr
					}
				}
				e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
				e.persistLocked(rec.msg)
				e.notifyWaitersLocked(rec)
				if len(peers) > 0 {
					e.markDonePendingLocked(rec, peers, now)
				}
			} else if exp, err := model.ParseTime(rec.msg.ExpiresAt); err == nil {
				updateEarliest(exp)
			}
		}

		// L9: reintentos de msg_done pendientes.
		if rec.hasPendingDone(now) && len(peers) > 0 {
			if rec.nextDoneAt.IsZero() || !now.Before(rec.nextDoneAt) {
				var targetPeers []string
				for p, dl := range rec.donePending {
					if now.Before(dl) {
						targetPeers = append(targetPeers, p)
					} else {
						delete(rec.donePending, p)
					}
				}
				if len(targetPeers) > 0 {
					dels := make([]model.Delivery, len(rec.msg.Deliveries))
					for i, d := range rec.msg.Deliveries {
						dels[i] = d.Clone()
					}
					doneTargets = append(doneTargets, struct {
						req   MsgDoneRequest
						peers []string
					}{
						req:   MsgDoneRequest{ID: rec.msg.ID, Turn: rec.msg.Turn, Deliveries: dels},
						peers: targetPeers,
					})
					rec.nextDoneAt = now.Add(e.cfg.DoneRetryInterval)
					updateEarliest(rec.nextDoneAt)
				}
			} else {
				updateEarliest(rec.nextDoneAt)
			}
		}

		// L4 / L9: mantener reserva si sigue pendiente o faltan confirmaciones msg_done.
		if rec.msg.Status() != model.MessagePending {
			e.notifyWaitersLocked(rec)
			if rec.msg.Owner == e.self && len(peers) > 0 && rec.hasPendingDone(now) {
				if !now.Before(rec.nextLeaseAt) {
					leaseItems = append(leaseItems, MsgLeaseItem{ID: rec.msg.ID, Turn: rec.msg.Turn})
					rec.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
				}
				updateEarliest(rec.nextLeaseAt)
			}
			continue
		}

		// L5: si es copia, comprobar si el dueño perdió la reserva.
		if rec.msg.Owner != e.self {
			if !shuttingDown && e.isEnabled() && e.isLeaseExpiredLocked(rec, now) {
				failoverIDs = append(failoverIDs, rec.msg.ID)
			} else if len(peers) > 0 {
				order := snap.EnabledNodesCircular(rec.msg.Owner)
				for i, nv := range order {
					if nv.Record.ID == e.self {
						updateEarliest(rec.lastLeaseAt.Add(time.Duration(i+1) * e.cfg.FailoverStep))
						break
					}
				}
			}
			continue
		}

		// L6: cesión pendiente esperando a que no haya envíos en curso.
		if rec.handoffQueued && !rec.handoffActive && !shuttingDown {
			if !rec.hasAnyInFlight() {
				rec.handoffQueued = false
				rec.handoffActive = true
				m := rec.msg.Clone()
				m.Turn++
				handoffMsgs = append(handoffMsgs, m)
				continue
			}
			continue
		}
		if rec.handoffActive {
			continue
		}

		// L2: enviar msg_put a los nodos habilitados que aún no confirmaron.
		if !rec.copyConfirmed && len(peers) > 0 {
			if rec.nextCopyAt.IsZero() || !now.Before(rec.nextCopyAt) {
				var missing []string
				for _, p := range peers {
					if !rec.copyPeers[p] {
						missing = append(missing, p)
					}
				}
				if len(missing) > 0 {
					copyTargets = append(copyTargets, struct {
						msg   model.Message
						peers []string
					}{msg: rec.msg.Clone(), peers: missing})
					rec.nextCopyAt = now.Add(e.cfg.CopyRetryInterval)
				}
			}
			updateEarliest(rec.nextCopyAt)
		}

		// L4 / L9: incluir en msg_lease mientras siga pendiente o falten msg_done.
		if len(peers) > 0 && (rec.msg.Status() == model.MessagePending || rec.hasPendingDone(now)) {
			if !now.Before(rec.nextLeaseAt) {
				leaseItems = append(leaseItems, MsgLeaseItem{ID: rec.msg.ID, Turn: rec.msg.Turn})
				rec.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
			}
			updateEarliest(rec.nextLeaseAt)
		}

		if shuttingDown {
			continue
		}

		// E1 / E7: despachar entregas pendientes listas.
		prevOwned := rec.isOwnedPending(e.self)
		changed := false
		for i := range rec.msg.Deliveries {
			d := &rec.msg.Deliveries[i]
			if d.Status != model.DeliveryPending || rec.inFlight[d.DestinationID] {
				continue
			}
			dv, ok := snap.DestinationByID(d.DestinationID)
			if !ok || !dv.Data.Enabled {
				// E7: destino borrado o deshabilitado -> fallido.
				reason := "destino eliminado o deshabilitado"
				d.Status = model.DeliveryFailed
				d.LastError = &reason
				d.UpdatedAt = nowStr
				changed = true
				continue
			}
			nextAt, err := model.ParseTime(d.NextAt)
			if err != nil {
				nextAt = now
			}
			if now.Before(nextAt) {
				updateEarliest(nextAt)
				continue
			}
			clientName := ""
			if tv, ok := snap.TokenByID(rec.msg.TokenID); ok {
				if cv, ok := snap.ClientByID(tv.Data.ClientID); ok {
					clientName = cv.Data.Name
				}
			}
			resume := rec.resumes[d.DestinationID]
			if resume == nil && dv.Data.Type == model.DestinationTelegram {
				resume = &channel.ResumeState{}
				rec.resumes[d.DestinationID] = resume
			}
			rec.inFlight[d.DestinationID] = true
			jobs = append(jobs, sendJob{
				msgID:      rec.msg.ID,
				destID:     d.DestinationID,
				turn:       rec.msg.Turn,
				destData:   dv.Data,
				clientName: clientName,
				title:      rec.msg.Title,
				message:    rec.msg.Message,
				resume:     resume,
			})
		}
		if changed {
			e.updateCountersDeltaLocked(rec, prevOwned, false)
			e.persistLocked(rec.msg)
			e.notifyWaitersLocked(rec)
			if len(peers) > 0 {
				e.markDonePendingLocked(rec, peers, now)
			}
		}
	}
	e.mu.Unlock()

	for _, job := range jobs {
		e.dispatchJob(job)
	}
	for _, ct := range copyTargets {
		e.launchCopy(ct.msg, ct.peers)
	}
	if len(leaseItems) > 0 && len(peers) > 0 {
		e.launchLease(leaseItems, peers)
	}
	for _, dt := range doneTargets {
		e.launchDone(dt.req, dt.peers)
	}
	for _, id := range failoverIDs {
		e.launchFailover(id, peers)
	}
	for _, m := range handoffMsgs {
		e.launchHandoff(m, peers)
	}

	return earliest
}

func (e *Engine) markDonePendingLocked(rec *msgRecord, peers []string, now time.Time) {
	dl := now.Add(e.cfg.DoneRetryWindow)
	for _, p := range peers {
		rec.donePending[p] = dl
	}
	rec.nextDoneAt = time.Time{}
}

func (e *Engine) dispatchJob(job sendJob) {
	e.mu.Lock()
	pool, ok := e.pools[job.destID]
	if !ok {
		pool = &destPool{
			destID: job.destID,
			ch:     make(chan sendJob, e.cfg.MaxConcurrentPerDest*4),
		}
		e.pools[job.destID] = pool
		for i := 0; i < e.cfg.MaxConcurrentPerDest; i++ {
			e.wg.Add(1)
			go e.destWorker(pool.ch)
		}
	}
	e.mu.Unlock()

	select {
	case pool.ch <- job:
	case <-e.ctx.Done():
		e.mu.Lock()
		if rec, ok := e.msgs[job.msgID]; ok {
			delete(rec.inFlight, job.destID)
		}
		e.mu.Unlock()
	}
}

func (e *Engine) destWorker(ch <-chan sendJob) {
	defer e.wg.Done()
	for job := range ch {
		// L3: cancelar envíos que aún no empezaron si se detectó conflicto.
		e.mu.Lock()
		rec, ok := e.msgs[job.msgID]
		cancelled := !ok || rec.conflict || rec.msg.Status() != model.MessagePending
		if cancelled && ok {
			delete(rec.inFlight, job.destID)
		}
		e.mu.Unlock()
		if cancelled {
			continue
		}

		attemptCtx, cancel := context.WithTimeout(e.ctx, e.cfg.AttemptTimeout)
		err := e.sender.Send(attemptCtx, channel.Request{
			MessageID:   job.msgID,
			Destination: job.destData,
			ClientName:  job.clientName,
			Title:       job.title,
			Message:     job.message,
			Resume:      job.resume,
		})
		cancel()
		e.handleSendResult(job, err)
	}
}

func (e *Engine) handleSendResult(job sendJob, err error) {
	now := e.now().UTC()
	nowStr := model.FormatTime(now)

	e.mu.Lock()
	rec, ok := e.msgs[job.msgID]
	if !ok {
		e.mu.Unlock()
		return
	}
	delete(rec.inFlight, job.destID)

	var peers []string
	if e.peers != nil {
		peers = e.peers.EnabledPeers(e.self)
	}

	idx := -1
	for i := range rec.msg.Deliveries {
		if rec.msg.Deliveries[i].DestinationID == job.destID {
			idx = i
			break
		}
	}
	if idx == -1 || rec.msg.Deliveries[idx].Status != model.DeliveryPending {
		e.notifyWaitersLocked(rec)
		e.mu.Unlock()
		e.signalLoop()
		return
	}

	prevOwned := rec.isOwnedPending(e.self)
	prevCopy := rec.isCopyPending(e.self)
	d := &rec.msg.Deliveries[idx]
	d.Attempts++
	d.UpdatedAt = nowStr
	if !slices.Contains(d.TriedBy, e.self) {
		d.TriedBy = append(d.TriedBy, e.self)
	}

	if err == nil {
		d.Status = model.DeliverySent
		d.LastError = nil
		rec.consecTemp[job.destID] = 0
		delete(rec.resumes, job.destID)
		if len(peers) > 0 {
			e.markDonePendingLocked(rec, peers, now)
		}
		e.logger.Info("mensaje enviado", "message_id", rec.msg.ID, "destination_id", job.destID, "attempts", d.Attempts, "status", "sent")
	} else {
		perm := false
		var retryAfter time.Duration
		errMsg := err.Error()
		if se, ok := err.(*channel.SendError); ok {
			perm = se.IsPermanent()
			retryAfter = se.RetryAfter
			errMsg = se.Message
		} else {
			errMsg = channel.SanitizeError(errMsg, []string{job.title, job.message}, channel.MaxErrorRunes)
		}
		d.LastError = &errMsg

		if perm {
			d.Status = model.DeliveryFailed
			rec.consecTemp[job.destID] = 0
			delete(rec.resumes, job.destID)
			if len(peers) > 0 {
				e.markDonePendingLocked(rec, peers, now)
			}
			e.logger.Warn("envío fallido definitivo", "message_id", rec.msg.ID, "destination_id", job.destID, "attempts", d.Attempts, "status", "failed")
		} else {
			wait := BackoffForAttempt(d.Attempts, retryAfter)
			d.NextAt = model.FormatTime(now.Add(wait))
			rec.consecTemp[job.destID]++
			// L6: tras 3 fallos temporales seguidos, ceder al siguiente nodo.
			if rec.consecTemp[job.destID] >= e.cfg.HandoffThreshold && len(peers) > 0 && rec.msg.Owner == e.self {
				rec.handoffQueued = true
				rec.consecTemp[job.destID] = 0
			}
			e.logger.Info("envío con fallo temporal", "message_id", rec.msg.ID, "destination_id", job.destID, "attempts", d.Attempts, "status", "pending")
		}
	}

	e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
	e.persistLocked(rec.msg)
	e.notifyWaitersLocked(rec)
	e.mu.Unlock()
	e.signalLoop()
}

func (e *Engine) launchCopy(msg model.Message, peers []string) {
	for _, peer := range peers {
		e.wg.Add(1)
		go func(target string) {
			defer e.wg.Done()
			ctx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
			defer cancel()
			resp, err := e.peers.SendMsgPut(ctx, target, MsgPutRequest{Message: msg})
			if err != nil {
				if err.Error() == PeerErrConflict {
					e.mu.Lock()
					if rec, ok := e.msgs[msg.ID]; ok {
						rec.conflict = true
						e.notifyWaitersLocked(rec)
					}
					e.mu.Unlock()
				}
				return
			}
			if !resp.Stored {
				return
			}
			e.mu.Lock()
			if rec, ok := e.msgs[msg.ID]; ok {
				rec.copyPeers[target] = true
				rec.copyConfirmed = true
				e.notifyWaitersLocked(rec)
			}
			e.mu.Unlock()
		}(peer)
	}
}

func (e *Engine) launchLease(items []MsgLeaseItem, peers []string) {
	for _, peer := range peers {
		e.wg.Add(1)
		go func(target string) {
			defer e.wg.Done()
			ctx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
			defer cancel()
			resp, err := e.peers.SendMsgLease(ctx, target, MsgLeaseRequest{Items: items})
			if err != nil {
				return
			}
			now := e.now().UTC()
			e.mu.Lock()
			for _, id := range resp.Unknown {
				if rec, ok := e.msgs[id]; ok {
					delete(rec.copyPeers, target)
					rec.nextCopyAt = time.Time{}
				}
			}
			for _, st := range resp.Stale {
				if rec, ok := e.msgs[st.ID]; ok {
					if incomingOwnershipWins(st.Turn, st.Owner, rec.msg.Turn, rec.msg.Owner) {
						prevOwned := rec.isOwnedPending(e.self)
						prevCopy := rec.isCopyPending(e.self)
						rec.msg.Turn = st.Turn
						rec.msg.Owner = st.Owner
						rec.lastLeaseAt = now
						e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
						e.persistLocked(rec.msg)
					}
				}
			}
			e.mu.Unlock()
			e.signalLoop()
		}(peer)
	}
}

func (e *Engine) launchDone(req MsgDoneRequest, peers []string) {
	for _, peer := range peers {
		e.wg.Add(1)
		go func(target string) {
			defer e.wg.Done()
			ctx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
			defer cancel()
			if _, err := e.peers.SendMsgDone(ctx, target, req); err != nil {
				return
			}
			e.mu.Lock()
			if rec, ok := e.msgs[req.ID]; ok {
				delete(rec.donePending, target)
			}
			e.mu.Unlock()
		}(peer)
	}
}

func (e *Engine) launchFailover(id string, peers []string) {
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		// L5: consultar msg_state a los demás con plazo de 2s antes de relevar.
		if len(peers) > 0 {
			stateCtx, cancel := context.WithTimeout(e.ctx, e.cfg.FailoverStateTimeout)
			e.syncStatesFromPeers(stateCtx, peers, []string{id})
			cancel()
		}
		now := e.now().UTC()
		nowStr := model.FormatTime(now)
		e.mu.Lock()
		rec, ok := e.msgs[id]
		if !ok || rec.msg.Status() != model.MessagePending || rec.msg.Owner == e.self || !e.isLeaseExpiredLocked(rec, now) {
			e.mu.Unlock()
			return
		}
		prevCopy := rec.isCopyPending(e.self)
		rec.msg.Owner = e.self
		rec.msg.Turn++
		rec.copyConfirmed = true
		rec.lastLeaseAt = now
		rec.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
		// L7: primer intento inmediato si este nodo no lo intentó aún.
		for i := range rec.msg.Deliveries {
			d := &rec.msg.Deliveries[i]
			if d.Status == model.DeliveryPending && !slices.Contains(d.TriedBy, e.self) {
				d.NextAt = nowStr
			}
		}
		e.updateCountersDeltaLocked(rec, false, prevCopy)
		e.persistLocked(rec.msg)
		e.mu.Unlock()
		e.signalLoop()
	}()
}

func (e *Engine) launchHandoff(m model.Message, peers []string) {
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		acceptedBy := ""
		for _, peer := range peers {
			candidate := m.Clone()
			candidate.Owner = peer
			ctx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
			resp, err := e.peers.SendMsgPut(ctx, peer, MsgPutRequest{Message: candidate})
			cancel()
			if err == nil && resp.Stored {
				acceptedBy = peer
				break
			}
		}
		now := e.now().UTC()
		e.mu.Lock()
		rec, ok := e.msgs[m.ID]
		if !ok {
			e.mu.Unlock()
			return
		}
		rec.handoffActive = false
		if acceptedBy != "" {
			prevOwned := rec.isOwnedPending(e.self)
			prevCopy := rec.isCopyPending(e.self)
			rec.msg.Owner = acceptedBy
			rec.msg.Turn = m.Turn
			rec.lastLeaseAt = now
			rec.copyConfirmed = true
			e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
			e.persistLocked(rec.msg)
		}
		e.mu.Unlock()
		e.signalLoop()
	}()
}
