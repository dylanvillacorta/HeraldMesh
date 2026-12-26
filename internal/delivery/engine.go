package delivery

import (
	"container/heap"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
)

const (
	maxPeerConcurrency     = 4
	maxShutdownHandoffConc = 16
	maxStateBatchIDs       = 500
	persistCheckInterval   = time.Second
	conflictErrorText      = "conflicto de clave de idempotencia"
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
	msg            model.Message
	bytes          int
	summary        bool // M14: solo metadatos en memoria; contenido vive en SQLite
	conflict       bool
	copyPeers      map[string]bool // nodos que confirmaron msg_put hoy
	nextCopyAt     time.Time
	lastLeaseAt    time.Time
	nextLeaseAt    time.Time
	consecTemp     map[string]int // fallos temporales seguidos por destino (L6)
	resumes        map[string]*channel.ResumeState
	inFlight       map[string]bool // en cola o ejecutándose hacia un destino
	executing      map[string]bool // ejecutando e.sender.Send ahora mismo (L12)
	handoffQueued  bool
	handoffActive  bool
	failoverActive bool
	donePending    map[string]time.Time // peer -> deadline hasta cuándo reintentar msg_done (L9)
	nextDoneAt     time.Time
	waiters        []chan NotifyResult

	// Índices internos para planificación O(log N) sin recorrer e.msgs.
	active   bool
	dirty    bool
	nextWake time.Time
	heapIdx  int
}

func (r *msgRecord) isOwnedPending(self string) bool {
	return !r.conflict && r.msg.Owner == self && r.msg.Status() == model.MessagePending
}

func (r *msgRecord) isCopyPending(self string) bool {
	return !r.conflict && r.msg.Owner != self && r.msg.Status() == model.MessagePending
}

func (r *msgRecord) hasAnyInFlight() bool {
	return len(r.inFlight) > 0
}

func (r *msgRecord) hasAnyExecuting() bool {
	return len(r.executing) > 0
}

func (r *msgRecord) hasCopyFrom(peers []string) bool {
	if len(r.copyPeers) == 0 || len(peers) == 0 {
		return false
	}
	for _, p := range peers {
		if r.copyPeers[p] {
			return true
		}
	}
	return false
}

func (r *msgRecord) hasPendingDone(now time.Time) bool {
	for _, deadline := range r.donePending {
		if now.Before(deadline) {
			return true
		}
	}
	return false
}

type wakeHeap []*msgRecord

func (h wakeHeap) Len() int           { return len(h) }
func (h wakeHeap) Less(i, j int) bool { return h[i].nextWake.Before(h[j].nextWake) }
func (h wakeHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIdx = i
	h[j].heapIdx = j
}
func (h *wakeHeap) Push(x any) {
	rec := x.(*msgRecord)
	rec.heapIdx = len(*h)
	*h = append(*h, rec)
}
func (h *wakeHeap) Pop() any {
	old := *h
	n := len(old)
	rec := old[n-1]
	old[n-1] = nil
	rec.heapIdx = -1
	*h = old[:n-1]
	return rec
}

type purgeItem struct {
	id      string
	purgeAt time.Time
}

type purgeHeap []purgeItem

func (h purgeHeap) Len() int           { return len(h) }
func (h purgeHeap) Less(i, j int) bool { return h[i].purgeAt.Before(h[j].purgeAt) }
func (h purgeHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *purgeHeap) Push(x any)        { *h = append(*h, x.(purgeItem)) }
func (h *purgeHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}

type sendJob struct {
	msgID  string
	destID string
	turn   int
}

type destPool struct {
	destID   string
	queue    []sendJob
	notifyCh chan struct{}
}

type peerTaskKind uint8

const (
	peerTaskCopy peerTaskKind = iota
	peerTaskDone
	peerTaskPutFinal
	peerTaskState
)

type peerTask struct {
	kind    peerTaskKind
	msg     model.Message
	doneReq MsgDoneRequest
	stateID string
}

type peerPool struct {
	peerID        string
	queue         []peerTask
	notifyCh      chan struct{}
	copyInFlight  map[string]bool
	doneInFlight  map[string]bool
	stateInFlight map[string]bool
	leaseActive   bool
}

// Engine gestiona la aceptación, cola en memoria, reintentos, reserva, relevo,
// cesión y operaciones msg_* (M4–M10, M13, M14, E1–E9, L1–L13).
type Engine struct {
	self        string
	state       *state.State
	store       MessageStore
	persist     messagePersistence
	peers       Peers
	sender      channel.Sender
	logger      *slog.Logger
	now         func() time.Time
	operational func() bool
	cfg         config

	mu             sync.Mutex
	msgs           map[string]*msgRecord
	active         map[string]*msgRecord
	dirtyIDs       map[string]struct{}
	wakeQ          wakeHeap
	purgeQ         purgeHeap
	lastSnap       *state.Snapshot
	lastPeers      []string
	ownedPending   int
	ownedBytes     int
	copyPending    int
	copyBytes      int
	executingCount int
	execDoneCh     chan struct{}
	started        bool
	shuttingDown   bool
	pools          map[string]*destPool
	peerPools      map[string]*peerPool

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
	var pers messagePersistence
	if opts.Store != nil {
		if mp, ok := opts.Store.(messagePersistence); ok {
			pers = mp
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Engine{
		self:        opts.SelfNodeID,
		state:       opts.State,
		store:       opts.Store,
		persist:     pers,
		peers:       opts.Peers,
		sender:      opts.Sender,
		logger:      logger,
		now:         nowFn,
		operational: opts.Operational,
		cfg:         cfg,
		msgs:        make(map[string]*msgRecord),
		active:      make(map[string]*msgRecord),
		dirtyIDs:    make(map[string]struct{}),
		pools:       make(map[string]*destPool),
		peerPools:   make(map[string]*peerPool),
		execDoneCh:  make(chan struct{}, 1),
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
		executing:   make(map[string]bool),
		donePending: make(map[string]time.Time),
		lastLeaseAt: now,
		nextLeaseAt: now.Add(e.cfg.LeaseInterval),
		heapIdx:     -1,
	}
}

func (e *Engine) addRecordLocked(rec *msgRecord, now time.Time) {
	e.msgs[rec.msg.ID] = rec
	if rec.summary && rec.msg.Status() != model.MessagePending {
		e.schedulePurgeLocked(rec, now)
	} else {
		e.active[rec.msg.ID] = rec
		rec.active = true
		e.markDirtyLocked(rec)
	}
	if rec.isOwnedPending(e.self) {
		e.ownedPending++
		e.ownedBytes += rec.bytes
	} else if rec.isCopyPending(e.self) {
		e.copyPending++
		e.copyBytes += rec.bytes
	}
}

func (e *Engine) markDirtyLocked(rec *msgRecord) {
	if rec == nil {
		return
	}
	if !rec.active {
		rec.active = true
		e.active[rec.msg.ID] = rec
	}
	if !rec.dirty {
		rec.dirty = true
		e.dirtyIDs[rec.msg.ID] = struct{}{}
	}
}

func (e *Engine) setWakeLocked(rec *msgRecord, t time.Time) {
	if t.IsZero() {
		if rec.heapIdx >= 0 {
			heap.Remove(&e.wakeQ, rec.heapIdx)
		}
		rec.nextWake = time.Time{}
		return
	}
	rec.nextWake = t
	if rec.heapIdx >= 0 {
		heap.Fix(&e.wakeQ, rec.heapIdx)
	} else {
		heap.Push(&e.wakeQ, rec)
	}
}

func (e *Engine) removeFromActiveLocked(rec *msgRecord) {
	if rec.active {
		delete(e.active, rec.msg.ID)
		rec.active = false
	}
	if rec.dirty {
		delete(e.dirtyIDs, rec.msg.ID)
		rec.dirty = false
	}
	e.setWakeLocked(rec, time.Time{})
}

func (e *Engine) schedulePurgeLocked(rec *msgRecord, now time.Time) {
	created, err := model.ParseTime(rec.msg.CreatedAt)
	if err != nil {
		return
	}
	purgeAt := created.Add(e.cfg.MessageTTL)
	if !now.Before(purgeAt) {
		// Ya cumplió 24h desde su creación: liberar inmediatamente.
		delete(e.msgs, rec.msg.ID)
		return
	}
	heap.Push(&e.purgeQ, purgeItem{id: rec.msg.ID, purgeAt: purgeAt})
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

func (e *Engine) isShuttingDown() bool {
	e.mu.Lock()
	v := e.shuttingDown
	e.mu.Unlock()
	return v
}

func (e *Engine) enabledPeerIDs() []string {
	if e.peers == nil {
		return nil
	}
	return e.peers.EnabledPeers(e.self)
}

// circularPeers devuelve los pares habilitados en el orden circular definido por
// la configuración (ordenado por ID desde fromNodeID), intersectado con peers (L5, L6, L12).
func (e *Engine) circularPeers(snap *state.Snapshot, peers []string) []string {
	if len(peers) == 0 {
		return nil
	}
	avail := make(map[string]bool, len(peers))
	for _, p := range peers {
		avail[p] = true
	}
	var out []string
	seen := make(map[string]bool, len(peers))
	for _, nv := range snap.EnabledNodesCircular(e.self) {
		id := nv.Record.ID
		if avail[id] && !seen[id] {
			out = append(out, id)
			seen[id] = true
		}
	}
	// Añadir cualquier peer no presente en el snapshot (p. ej. pruebas aisladas) al final, ordenado.
	var extra []string
	for _, p := range peers {
		if !seen[p] {
			extra = append(extra, p)
		}
	}
	if len(extra) > 0 {
		slices.Sort(extra)
		out = append(out, extra...)
	}
	return out
}

func (e *Engine) signalLoop() {
	select {
	case e.signalCh <- struct{}{}:
	default:
	}
}

// persistRecordLocked guarda el mensaje completo en disco si no es un resumen (M14).
func (e *Engine) persistRecordLocked(rec *msgRecord) {
	if e.store == nil {
		return
	}
	if rec.summary {
		e.persistStateLocked(rec)
		return
	}
	// S1: encolar en memoria sin bloquear nunca en SQLite.
	e.store.EnqueueMessage(rec.msg)
}

// persistStateLocked actualiza solo metadatos/entregas en SQLite cuando el registro
// es un resumen (M14), evitando escribir contenido vacío encima del mensaje completo.
func (e *Engine) persistStateLocked(rec *msgRecord) {
	if e.store == nil {
		return
	}
	if !rec.summary {
		e.store.EnqueueMessage(rec.msg)
		return
	}
	if e.persist != nil {
		e.persist.EnqueueMessageState(rec.msg)
	}
}

func (e *Engine) isPersisted(id string) bool {
	if e.store == nil || e.persist == nil {
		return true
	}
	return e.persist.IsMessagePersisted(id)
}

func (e *Engine) archiveAndReplaceLocked(oldRec *msgRecord, newMsg model.Message, fromPeer string, now time.Time) {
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
	e.removeFromActiveLocked(oldRec)

	newRec := e.newRecord(newMsg, now)
	if newRec.msg.Owner == e.self && fromPeer != "" {
		newRec.copyPeers[fromPeer] = true
		newRec.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
		e.applyTakeoverNextAtLocked(newRec, now)
	}
	e.addRecordLocked(newRec, now)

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

func deliveryEqual(a, b model.Delivery) bool {
	if a.DestinationID != b.DestinationID ||
		a.Status != b.Status ||
		a.Attempts != b.Attempts ||
		a.NextAt != b.NextAt ||
		a.UpdatedAt != b.UpdatedAt {
		return false
	}
	if (a.LastError == nil) != (b.LastError == nil) {
		return false
	}
	if a.LastError != nil && *a.LastError != *b.LastError {
		return false
	}
	return slices.Equal(a.TriedBy, b.TriedBy)
}

func (e *Engine) mergeDeliveriesLocked(rec *msgRecord, localTurn int, incoming []model.Delivery, incomingTurn int) bool {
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
		merged := model.MergeDelivery(rec.msg.Deliveries[idx], localTurn, in, incomingTurn)
		if !deliveryEqual(merged, rec.msg.Deliveries[idx]) {
			rec.msg.Deliveries[idx] = merged
			changed = true
		}
	}
	return changed
}

// markConflictLocked aplica L3: marca como fallidas las entregas que no empezaron,
// saca el mensaje de la capacidad pendiente, persiste, limpia donePending y
// notifica 409 a quienes esperen.
func (e *Engine) markConflictLocked(rec *msgRecord, now time.Time) {
	if rec.conflict {
		e.notifyWaitersLocked(rec)
		return
	}
	prevOwned := rec.isOwnedPending(e.self)
	prevCopy := rec.isCopyPending(e.self)
	rec.conflict = true
	reason := conflictErrorText
	nowStr := model.FormatTime(now)
	for i := range rec.msg.Deliveries {
		d := &rec.msg.Deliveries[i]
		if d.Status == model.DeliveryPending && !rec.executing[d.DestinationID] {
			d.Status = model.DeliveryFailed
			d.LastError = &reason
			d.UpdatedAt = nowStr
		}
	}
	clear(rec.donePending)
	rec.nextDoneAt = time.Time{}
	rec.handoffQueued = false
	rec.handoffActive = false
	rec.failoverActive = false
	e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
	e.persistRecordLocked(rec)
	e.notifyWaitersLocked(rec)
	e.markDirtyLocked(rec)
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

func (e *Engine) buildResultLocked(rec *msgRecord, peers []string) (NotifyResult, bool) {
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

	// L2: la garantía del 202 vale mientras al menos un nodo habilitado hoy tenga la copia.
	if rec.hasCopyFrom(peers) {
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
	res, ready := e.buildResultLocked(rec, e.enabledPeerIDs())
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
				e.addRecordLocked(rec, now)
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
				rec := e.newRecord(m, now)
				rec.summary = true // M14: solo metadatos; el contenido permanece en SQLite.
				rec.bytes = 0
				e.addRecordLocked(rec, now)
			}
			e.mu.Unlock()
		} else {
			e.logger.Error("error cargando claves recientes", "error", err.Error())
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

func (e *Engine) syncStatesFromPeers(ctx context.Context, peers []string, ids []string) map[string]map[string]bool {
	ownerConfirmed := make(map[string]map[string]bool) // msgID -> peer -> true
	if len(peers) == 0 || len(ids) == 0 {
		return ownerConfirmed
	}

	type peerResp struct {
		peer string
		msgs []MsgStateItem
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var results []peerResp
	for _, p := range peers {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			var all []MsgStateItem
			for start := 0; start < len(ids); start += maxStateBatchIDs {
				end := start + maxStateBatchIDs
				if end > len(ids) {
					end = len(ids)
				}
				resp, err := e.peers.SendMsgState(ctx, peer, MsgStateRequest{IDs: ids[start:end]})
				if err != nil {
					break
				}
				all = append(all, resp.Messages...)
			}
			if len(all) > 0 {
				mu.Lock()
				results = append(results, peerResp{peer: peer, msgs: all})
				mu.Unlock()
			}
		}(p)
	}
	wg.Wait()

	if len(results) == 0 {
		return ownerConfirmed
	}
	now := e.now().UTC()
	e.mu.Lock()
	for _, pr := range results {
		for _, it := range pr.msgs {
			if ownerConfirmed[it.ID] == nil {
				ownerConfirmed[it.ID] = make(map[string]bool)
			}
			ownerConfirmed[it.ID][pr.peer] = true

			rec, ok := e.msgs[it.ID]
			if !ok || rec.conflict {
				continue
			}
			prevTurn := rec.msg.Turn
			prevOwner := rec.msg.Owner
			prevOwned := rec.isOwnedPending(e.self)
			prevCopy := rec.isCopyPending(e.self)

			// Fusionar entregas usando el turno anterior antes de actualizar Turn/Owner (L10).
			e.mergeDeliveriesLocked(rec, prevTurn, it.Deliveries, it.Turn)
			if incomingOwnershipWins(it.Turn, it.Owner, prevTurn, prevOwner) {
				rec.msg.Turn = it.Turn
				rec.msg.Owner = it.Owner
				rec.lastLeaseAt = now
			} else if pr.peer == rec.msg.Owner && it.Turn == rec.msg.Turn {
				// L5: si contesta el propio dueño y lo sigue teniendo, cuenta como renovación.
				rec.lastLeaseAt = now
			}
			e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
			e.persistRecordLocked(rec)
			e.notifyWaitersLocked(rec)
			e.markDirtyLocked(rec)
		}
	}
	e.mu.Unlock()
	return ownerConfirmed
}

// AcceptAndWait acepta un mensaje (M4–M10, M13) y devuelve el resultado cuando
// se cumple la primera condición (200, 202, 409 o 422) o pasan 5 segundos (503).
// Si ctx se cancela, el envío continúa en segundo plano (M10).
func (e *Engine) AcceptAndWait(ctx context.Context, in AcceptInput) NotifyResult {
	now := e.now().UTC()
	nowStr := model.FormatTime(now)
	msgID := model.MessageID(in.TokenID, in.IdempotencyKey)
	bodyHash := model.BodyHash(in.Title, in.Message, in.Category)
	peers := e.enabledPeerIDs()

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
			if existing.msg.BodyHash != bodyHash || existing.conflict {
				e.mu.Unlock()
				return NotifyResult{
					HTTPStatus:     409,
					ErrorCode:      "idempotency_conflict",
					ErrorMessage:   "la misma clave de idempotencia se usó con otro contenido",
					ID:             msgID,
					IdempotencyKey: in.IdempotencyKey,
				}
			}

			// M8: si solo tenemos copia y la reserva venció, tomar propiedad y tratarlo como propio
			// (esperar hasta 5s y dar 202 solo cuando otro nodo vivo confirme la copia).
			if existing.msg.Owner != e.self && existing.msg.Status() == model.MessagePending {
				if e.isLeaseExpiredLocked(existing, e.state.Snapshot(), now) {
					prevCopy := existing.isCopyPending(e.self)
					existing.msg.Owner = e.self
					existing.msg.Turn++
					existing.copyPeers = make(map[string]bool)
					existing.nextCopyAt = time.Time{}
					existing.lastLeaseAt = now
					existing.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
					existing.failoverActive = false
					e.applyTakeoverNextAtLocked(existing, now)
					e.updateCountersDeltaLocked(existing, false, prevCopy)
					e.persistRecordLocked(existing)
					waitCh := make(chan NotifyResult, 1)
					existing.waiters = append(existing.waiters, waitCh)
					e.markDirtyLocked(existing)
					e.mu.Unlock()
					e.signalLoop()
					return e.waitForResult(ctx, waitCh, msgID, in.IdempotencyKey)
				}
				// M8: reserva del dueño sigue vigente -> 202 (este nodo y el dueño lo tienen).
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

			res, ready := e.buildResultLocked(existing, peers)
			if ready {
				e.mu.Unlock()
				return res
			}
			waitCh := make(chan NotifyResult, 1)
			existing.waiters = append(existing.waiters, waitCh)
			e.markDirtyLocked(existing)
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
		e.archiveAndReplaceLocked(oldRec, msg, "", now)
		e.msgs[msgID].waiters = append(e.msgs[msgID].waiters, waitCh)
	} else {
		rec := e.newRecord(msg, now)
		rec.waiters = append(rec.waiters, waitCh)
		e.addRecordLocked(rec, now)
		e.persistRecordLocked(rec)
	}
	e.mu.Unlock()

	e.signalLoop()
	return e.waitForResult(ctx, waitCh, msgID, in.IdempotencyKey)
}

func (e *Engine) waitForResult(ctx context.Context, waitCh chan NotifyResult, msgID, idemKey string) NotifyResult {
	timer := time.NewTimer(e.cfg.notifyWait)
	defer timer.Stop()

	select {
	case res := <-waitCh:
		return res
	case <-timer.C:
		return e.removeWaiterAndSnapshot(waitCh, msgID, idemKey)
	case <-ctx.Done():
		// M10: si el cliente corta la conexión, el envío continúa.
		return e.removeWaiterAndSnapshot(waitCh, msgID, idemKey)
	}
}

func (e *Engine) removeWaiterAndSnapshot(waitCh chan NotifyResult, msgID, idemKey string) NotifyResult {
	peers := e.enabledPeerIDs()
	e.mu.Lock()
	defer e.mu.Unlock()
	rec, ok := e.msgs[msgID]
	if !ok {
		return NotifyResult{
			HTTPStatus:     503,
			ID:             msgID,
			IdempotencyKey: idemKey,
			Status:         "pending",
		}
	}
	found := false
	for i, ch := range rec.waiters {
		if ch == waitCh {
			rec.waiters = slices.Delete(rec.waiters, i, i+1)
			found = true
			break
		}
	}
	if !found {
		// notifyWaitersLocked ya sacó waitCh y envió el resultado.
		select {
		case res := <-waitCh:
			return res
		default:
		}
	}
	res, _ := e.buildResultLocked(rec, peers)
	return res
}

// RetryMessage vuelve a poner en pendiente los destinos fallidos de un mensaje (L13, M14).
func (e *Engine) RetryMessage(id string) (model.Message, error) {
	e.mu.Lock()
	rec, ok := e.msgs[id]
	needLoad := !ok || rec.summary
	e.mu.Unlock()

	var loaded model.Message
	var loadedOK bool
	if needLoad && e.store != nil {
		m, found, err := e.store.GetMessage(id)
		if err != nil {
			return model.Message{}, err
		}
		if found {
			loaded = m
			loadedOK = true
		}
	}

	e.mu.Lock()
	rec, ok = e.msgs[id]
	if !ok {
		if !loadedOK {
			e.mu.Unlock()
			return model.Message{}, ErrNotFound
		}
		rec = e.newRecord(loaded, e.now().UTC())
		e.addRecordLocked(rec, e.now().UTC())
	} else if rec.summary {
		if !loadedOK {
			e.mu.Unlock()
			return model.Message{}, ErrNotFound
		}
		// Restaurar contenido desde SQLite antes de reintentar (M14).
		rec.msg.Title = loaded.Title
		rec.msg.Message = loaded.Message
		rec.msg.Category = loaded.Category
		rec.bytes = msgBytes(rec.msg)
		rec.summary = false
		rec.resumes = make(map[string]*channel.ResumeState)
		rec.consecTemp = make(map[string]int)
		rec.inFlight = make(map[string]bool)
		rec.executing = make(map[string]bool)
		rec.copyPeers = make(map[string]bool)
	}
	if rec.conflict {
		e.mu.Unlock()
		return model.Message{}, ErrNothingToRetry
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
	rec.copyPeers = make(map[string]bool)
	rec.nextCopyAt = time.Time{}
	rec.consecTemp = make(map[string]int)
	rec.handoffQueued = false
	rec.handoffActive = false
	rec.failoverActive = false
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
	e.persistRecordLocked(rec)
	e.markDirtyLocked(rec)
	out := rec.msg.Clone()
	e.mu.Unlock()

	e.signalLoop()
	return out, nil
}

// Shutdown realiza el apagado ordenado (L12):
// rechaza nuevos /notify y copias (503/disabled), no empieza envíos nuevos,
// espera hasta ShutdownWait los envíos que ya están ejecutándose, cede los
// pendientes en paralelo con presupuesto acotado (<=25s total), guarda el nuevo
// dueño y vacía SQLite.
func (e *Engine) Shutdown(ctx context.Context) error {
	start := e.now()
	e.mu.Lock()
	e.shuttingDown = true
	peers := e.enabledPeerIDs()
	// Despertar inmediatamente a quienes esperen en /notify.
	for _, rec := range e.active {
		if len(rec.waiters) > 0 {
			res, _ := e.buildResultLocked(rec, peers)
			waiters := rec.waiters
			rec.waiters = nil
			for _, ch := range waiters {
				ch <- res
				close(ch)
			}
		}
	}
	// Vaciar trabajos en cola que aún no comenzaron (no cuentan como en curso).
	for _, p := range e.pools {
		for _, job := range p.queue {
			if rec, ok := e.msgs[job.msgID]; ok {
				delete(rec.inFlight, job.destID)
			}
		}
		p.queue = nil
	}
	busy := e.executingCount > 0
	e.mu.Unlock()
	e.signalLoop()

	// Esperar hasta ShutdownWait solo a los envíos que ya estaban ejecutándose.
	if busy {
		waitDeadline := time.NewTimer(e.cfg.ShutdownWait)
		defer waitDeadline.Stop()
		for busy {
			select {
			case <-e.execDoneCh:
				e.mu.Lock()
				busy = e.executingCount > 0
				e.mu.Unlock()
			case <-waitDeadline.C:
				busy = false
			case <-ctx.Done():
				busy = false
			}
		}
	}

	// Ceder los mensajes propios pendientes al siguiente nodo que responda.
	if e.peers != nil {
		snap := e.state.Snapshot()
		orderedPeers := e.circularPeers(snap, e.peers.EnabledPeers(e.self))
		if len(orderedPeers) > 0 {
			e.mu.Lock()
			var toHandoff []model.Message
			for _, rec := range e.msgs {
				if rec.isOwnedPending(e.self) && !rec.summary {
					m := rec.msg.Clone()
					m.Turn++
					toHandoff = append(toHandoff, m)
				}
			}
			e.mu.Unlock()

			if len(toHandoff) > 0 {
				elapsed := e.now().Sub(start)
				handoffBudget := 20*time.Second - elapsed
				if handoffBudget > 10*time.Second {
					handoffBudget = 10 * time.Second
				}
				if handoffBudget < time.Second {
					handoffBudget = time.Second
				}
				hoCtx, hoCancel := context.WithTimeout(ctx, handoffBudget)
				e.shutdownHandoff(hoCtx, toHandoff, orderedPeers)
				hoCancel()
			}
		}
	}

	e.cancel()
	e.wg.Wait()

	if e.store != nil {
		flushBudget := 25*time.Second - e.now().Sub(start)
		if flushBudget < time.Second {
			flushBudget = time.Second
		}
		flushCtx, flushCancel := context.WithTimeout(ctx, flushBudget)
		_ = e.store.Flush(flushCtx)
		flushCancel()
	}
	return nil
}

func (e *Engine) shutdownHandoff(ctx context.Context, msgs []model.Message, peers []string) {
	var deadMu sync.Mutex
	dead := make(map[string]bool)

	workers := maxShutdownHandoffConc
	if workers > len(msgs) {
		workers = len(msgs)
	}
	jobsCh := make(chan model.Message, len(msgs))
	for _, m := range msgs {
		jobsCh <- m
	}
	close(jobsCh)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for m := range jobsCh {
				if ctx.Err() != nil {
					return
				}
				acceptedBy := ""
				// Intentar primero los nodos que no fallaron aún en el apagado.
				for _, peer := range peers {
					if ctx.Err() != nil {
						return
					}
					deadMu.Lock()
					isDead := dead[peer]
					deadMu.Unlock()
					if isDead {
						continue
					}
					candidate := m.Clone()
					candidate.Owner = peer
					reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
					resp, err := e.peers.SendMsgPut(reqCtx, peer, MsgPutRequest{Message: candidate})
					cancel()
					if err == nil && resp.Stored {
						acceptedBy = peer
						break
					}
					if !IsPeerError(err, PeerErrConflict) && !IsPeerError(err, PeerErrStale) {
						deadMu.Lock()
						dead[peer] = true
						deadMu.Unlock()
					}
				}
				if acceptedBy != "" {
					now := e.now().UTC()
					e.mu.Lock()
					if rec, ok := e.msgs[m.ID]; ok && incomingOwnershipWins(m.Turn, acceptedBy, rec.msg.Turn, rec.msg.Owner) {
						prevOwned := rec.isOwnedPending(e.self)
						prevCopy := rec.isCopyPending(e.self)
						rec.msg.Owner = acceptedBy
						rec.msg.Turn = m.Turn
						rec.lastLeaseAt = now
						e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
						e.persistRecordLocked(rec)
					}
					e.mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
}

func (e *Engine) isLeaseExpiredLocked(rec *msgRecord, snap *state.Snapshot, now time.Time) bool {
	if e.peers == nil {
		return false
	}
	order := snap.EnabledNodesCircular(rec.msg.Owner)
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
			// Si hay trabajo ya listo en dirtyIDs, procesar; si no, ceder un tick mínimo.
			e.mu.Lock()
			hasDirty := len(e.dirtyIDs) > 0
			e.mu.Unlock()
			if hasDirty {
				continue
			}
			wait = persistCheckInterval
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

func (e *Engine) step() time.Time {
	now := e.now().UTC()
	nowStr := model.FormatTime(now)
	snap := e.state.Snapshot()
	enabled := e.isEnabled()

	var peers []string
	if e.peers != nil {
		peers = e.peers.EnabledPeers(e.self)
	}
	circular := e.circularPeers(snap, peers)

	var jobs []sendJob
	var copyTargets []struct {
		msg   model.Message
		peers []string
	}
	var leaseItems []MsgLeaseItem
	var doneTargets []struct {
		req   MsgDoneRequest
		msg   model.Message
		peers []string
	}
	var failoverIDs []string
	var handoffMsgs []model.Message

	e.mu.Lock()
	shuttingDown := e.shuttingDown

	// Purgar resúmenes que ya cumplieron 24h desde su creación (M14).
	for len(e.purgeQ) > 0 && !now.Before(e.purgeQ[0].purgeAt) {
		it := heap.Pop(&e.purgeQ).(purgeItem)
		if rec, ok := e.msgs[it.id]; ok && rec.summary && e.isWindowExpired(rec.msg, now) {
			delete(e.msgs, it.id)
		}
	}

	// Si cambió el snapshot o la lista de peers, re-evaluar todos los activos una vez (E7, L2, L5).
	if snap != e.lastSnap || !slices.Equal(peers, e.lastPeers) {
		e.lastSnap = snap
		e.lastPeers = slices.Clone(peers)
		for _, rec := range e.active {
			if !rec.dirty {
				rec.dirty = true
				e.dirtyIDs[rec.msg.ID] = struct{}{}
			}
		}
	}

	// Recoger solo los mensajes marcados como dirty o cuyo nextWake ya venció.
	toProcess := make([]*msgRecord, 0, len(e.dirtyIDs))
	for id := range e.dirtyIDs {
		delete(e.dirtyIDs, id)
		if rec, ok := e.active[id]; ok {
			rec.dirty = false
			toProcess = append(toProcess, rec)
		}
	}
	for len(e.wakeQ) > 0 && !now.Before(e.wakeQ[0].nextWake) {
		rec := heap.Pop(&e.wakeQ).(*msgRecord)
		if rec.active && !rec.dirty {
			toProcess = append(toProcess, rec)
		}
	}

	for _, rec := range toProcess {
		var recWake time.Time
		updateRecWake := func(t time.Time) {
			if t.IsZero() {
				return
			}
			if recWake.IsZero() || t.Before(recWake) {
				recWake = t
			}
		}

		// L3: conflicto: solo notificar waiters y comprobar si se puede resumir/purgar.
		if rec.conflict {
			e.notifyWaitersLocked(rec)
			if len(rec.waiters) == 0 && !rec.hasAnyExecuting() && !rec.hasAnyInFlight() {
				if e.isPersisted(rec.msg.ID) {
					e.summarizeAndDeactivateLocked(rec, now)
					continue
				}
				updateRecWake(now.Add(persistCheckInterval))
			}
			e.setWakeLocked(rec, recWake)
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
				e.persistRecordLocked(rec)
				e.notifyWaitersLocked(rec)
				if len(peers) > 0 {
					e.markDonePendingLocked(rec, peers, now)
				}
			} else if exp, err := model.ParseTime(rec.msg.ExpiresAt); err == nil {
				updateRecWake(exp)
			}
		}

		// L9: reintentos de msg_done (o msg_put con estado final si el peer no tiene copia).
		if len(rec.donePending) > 0 && len(peers) > 0 {
			for p, dl := range rec.donePending {
				if !now.Before(dl) {
					delete(rec.donePending, p)
				}
			}
		}
		if rec.hasPendingDone(now) && len(peers) > 0 {
			var targetPeers []string
			hasInFlight := false
			for p, dl := range rec.donePending {
				if !now.Before(dl) {
					continue
				}
				if e.isPeerDoneInFlightLocked(p, rec.msg.ID) {
					hasInFlight = true
					continue
				}
				targetPeers = append(targetPeers, p)
			}
			if len(targetPeers) > 0 {
				if rec.nextDoneAt.IsZero() || !now.Before(rec.nextDoneAt) {
					dels := make([]model.Delivery, len(rec.msg.Deliveries))
					for i, d := range rec.msg.Deliveries {
						dels[i] = d.Clone()
					}
					doneTargets = append(doneTargets, struct {
						req   MsgDoneRequest
						msg   model.Message
						peers []string
					}{
						req:   MsgDoneRequest{ID: rec.msg.ID, Turn: rec.msg.Turn, Deliveries: dels},
						msg:   rec.msg.Clone(),
						peers: targetPeers,
					})
					rec.nextDoneAt = now.Add(e.cfg.DoneRetryInterval)
				}
				updateRecWake(rec.nextDoneAt)
			} else if hasInFlight {
				// No girar: se despertará cuando termine la petición en curso.
			}
		}

		// Terminado: notificar waiters, mantener reserva mientras falten msg_done (L9) y resumir (M14).
		if rec.msg.Status() != model.MessagePending {
			e.notifyWaitersLocked(rec)
			if rec.msg.Owner == e.self && len(peers) > 0 && rec.hasPendingDone(now) {
				if !now.Before(rec.nextLeaseAt) {
					leaseItems = append(leaseItems, MsgLeaseItem{ID: rec.msg.ID, Turn: rec.msg.Turn})
					rec.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
				}
				updateRecWake(rec.nextLeaseAt)
			}
			// M14: liberar contenido solo cuando no falten waiters, ejecuciones, msg_done ni disco.
			if len(rec.waiters) == 0 && !rec.hasAnyInFlight() && !rec.hasAnyExecuting() && !rec.hasPendingDone(now) {
				if e.isPersisted(rec.msg.ID) {
					e.summarizeAndDeactivateLocked(rec, now)
					continue
				}
				updateRecWake(now.Add(persistCheckInterval))
			}
			e.setWakeLocked(rec, recWake)
			continue
		}

		// L5: si es copia, comprobar si el dueño perdió la reserva.
		if rec.msg.Owner != e.self {
			e.notifyWaitersLocked(rec)
			if !shuttingDown && enabled && len(peers) > 0 && !rec.failoverActive {
				if e.isLeaseExpiredLocked(rec, snap, now) {
					rec.failoverActive = true
					failoverIDs = append(failoverIDs, rec.msg.ID)
				} else {
					order := snap.EnabledNodesCircular(rec.msg.Owner)
					for i, nv := range order {
						if nv.Record.ID == e.self {
							updateRecWake(rec.lastLeaseAt.Add(time.Duration(i+1) * e.cfg.FailoverStep))
							break
						}
					}
				}
			}
			e.setWakeLocked(rec, recWake)
			continue
		}

		// Dueño pendiente:
		// L2: enviar msg_put a TODOS los nodos habilitados que aún no confirmaron,
		// aunque otro nodo ya haya confirmado.
		if len(peers) > 0 && !shuttingDown {
			var missing []string
			hasCopyInFlight := false
			for _, p := range peers {
				if rec.copyPeers[p] {
					continue
				}
				if e.isPeerCopyInFlightLocked(p, rec.msg.ID) {
					hasCopyInFlight = true
					continue
				}
				missing = append(missing, p)
			}
			if len(missing) > 0 {
				if rec.nextCopyAt.IsZero() || !now.Before(rec.nextCopyAt) {
					copyTargets = append(copyTargets, struct {
						msg   model.Message
						peers []string
					}{msg: rec.msg.Clone(), peers: missing})
					rec.nextCopyAt = now.Add(e.cfg.CopyRetryInterval)
				}
				updateRecWake(rec.nextCopyAt)
			} else if hasCopyInFlight {
				// Esperar a que terminen las copias en curso sin girar.
			}
		}

		// L4: renovar reserva siempre mientras sea dueño pendiente (también durante cesión en curso, L6).
		if len(peers) > 0 {
			if !now.Before(rec.nextLeaseAt) {
				leaseItems = append(leaseItems, MsgLeaseItem{ID: rec.msg.ID, Turn: rec.msg.Turn})
				rec.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
			}
			updateRecWake(rec.nextLeaseAt)
		}

		// L6: cesión pendiente o en curso solo salta el despacho de envíos nuevos.
		if rec.handoffQueued && !rec.handoffActive && !shuttingDown {
			if !rec.hasAnyInFlight() {
				rec.handoffQueued = false
				rec.handoffActive = true
				m := rec.msg.Clone()
				m.Turn++
				handoffMsgs = append(handoffMsgs, m)
			}
			e.setWakeLocked(rec, recWake)
			continue
		}
		if rec.handoffActive {
			e.setWakeLocked(rec, recWake)
			continue
		}

		if shuttingDown {
			e.setWakeLocked(rec, recWake)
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
				updateRecWake(nextAt)
				continue
			}
			rec.inFlight[d.DestinationID] = true
			jobs = append(jobs, sendJob{
				msgID:  rec.msg.ID,
				destID: d.DestinationID,
				turn:   rec.msg.Turn,
			})
		}
		if changed {
			e.updateCountersDeltaLocked(rec, prevOwned, false)
			e.persistRecordLocked(rec)
			e.notifyWaitersLocked(rec)
			if len(peers) > 0 {
				e.markDonePendingLocked(rec, peers, now)
			}
			if rec.msg.Status() != model.MessagePending {
				if len(rec.waiters) == 0 && !rec.hasAnyInFlight() && !rec.hasAnyExecuting() && !rec.hasPendingDone(now) {
					if e.isPersisted(rec.msg.ID) {
						e.summarizeAndDeactivateLocked(rec, now)
						continue
					}
					updateRecWake(now.Add(persistCheckInterval))
				}
			}
		}
		e.setWakeLocked(rec, recWake)
	}

	var nextWake time.Time
	if len(e.wakeQ) > 0 {
		nextWake = e.wakeQ[0].nextWake
	}
	if len(e.purgeQ) > 0 {
		if nextWake.IsZero() || e.purgeQ[0].purgeAt.Before(nextWake) {
			nextWake = e.purgeQ[0].purgeAt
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
		e.launchDone(dt.req, dt.msg, dt.peers)
	}
	if len(failoverIDs) > 0 && len(peers) > 0 {
		e.launchFailoverBatch(failoverIDs, peers)
	}
	for _, m := range handoffMsgs {
		e.launchHandoff(m, circular)
	}

	return nextWake
}

// summarizeAndDeactivateLocked aplica M14: libera el contenido de un mensaje
// terminado ya persistido y sin confirmaciones pendientes, y programa su purga a las 24h.
func (e *Engine) summarizeAndDeactivateLocked(rec *msgRecord, now time.Time) {
	rec.msg.Title = ""
	rec.msg.Message = ""
	rec.msg.Category = ""
	rec.bytes = 0
	rec.summary = true
	rec.resumes = nil
	rec.consecTemp = nil
	rec.copyPeers = nil
	rec.inFlight = nil
	rec.executing = nil
	rec.donePending = nil
	e.removeFromActiveLocked(rec)
	e.schedulePurgeLocked(rec, now)
}

func (e *Engine) markDonePendingLocked(rec *msgRecord, peers []string, now time.Time) {
	if rec.conflict {
		return
	}
	if rec.donePending == nil {
		rec.donePending = make(map[string]time.Time, len(peers))
	}
	dl := now.Add(e.cfg.DoneRetryWindow)
	for _, p := range peers {
		rec.donePending[p] = dl
	}
	rec.nextDoneAt = time.Time{}
}

// dispatchJob encola el trabajo en el pool del destino SIN bloquear jamás el bucle (E1).
func (e *Engine) dispatchJob(job sendJob) {
	e.mu.Lock()
	if e.shuttingDown || e.ctx.Err() != nil {
		if rec, ok := e.msgs[job.msgID]; ok {
			delete(rec.inFlight, job.destID)
		}
		e.mu.Unlock()
		return
	}
	pool, ok := e.pools[job.destID]
	if !ok {
		pool = &destPool{
			destID:   job.destID,
			notifyCh: make(chan struct{}, 1),
		}
		e.pools[job.destID] = pool
		for i := 0; i < e.cfg.MaxConcurrentPerDest; i++ {
			e.wg.Add(1)
			go e.destWorker(pool)
		}
	}
	pool.queue = append(pool.queue, job)
	e.mu.Unlock()

	select {
	case pool.notifyCh <- struct{}{}:
	default:
	}
}

func (e *Engine) destWorker(pool *destPool) {
	defer e.wg.Done()
	for {
		e.mu.Lock()
		if e.shuttingDown || e.ctx.Err() != nil {
			e.mu.Unlock()
			return
		}
		if len(pool.queue) == 0 {
			e.mu.Unlock()
			select {
			case <-pool.notifyCh:
			case <-e.ctx.Done():
				return
			}
			continue
		}
		job := pool.queue[0]
		pool.queue[0] = sendJob{}
		pool.queue = pool.queue[1:]
		if len(pool.queue) > 0 {
			select {
			case pool.notifyCh <- struct{}{}:
			default:
			}
		}
		e.mu.Unlock()

		// Recomprobar TODAS las condiciones justo antes de empezar con los datos actuales.
		snap := e.state.Snapshot()
		enabled := e.isEnabled()
		now := e.now().UTC()
		nowStr := model.FormatTime(now)

		e.mu.Lock()
		rec, ok := e.msgs[job.msgID]
		if !ok {
			e.mu.Unlock()
			continue
		}
		cancelAndRelease := func() {
			delete(rec.inFlight, job.destID)
			e.markDirtyLocked(rec)
		}

		if e.shuttingDown || e.ctx.Err() != nil || !enabled || rec.conflict ||
			rec.msg.Owner != e.self || rec.msg.Turn != job.turn ||
			rec.handoffQueued || rec.handoffActive ||
			rec.msg.Status() != model.MessagePending {
			cancelAndRelease()
			e.mu.Unlock()
			e.signalLoop()
			continue
		}

		idx := -1
		for i := range rec.msg.Deliveries {
			if rec.msg.Deliveries[i].DestinationID == job.destID {
				idx = i
				break
			}
		}
		if idx == -1 || rec.msg.Deliveries[idx].Status != model.DeliveryPending {
			cancelAndRelease()
			e.mu.Unlock()
			e.signalLoop()
			continue
		}

		// E8: comprobar caducidad antes de enviar.
		if e.isMessageExpired(rec.msg, now) {
			cancelAndRelease()
			e.mu.Unlock()
			e.signalLoop()
			continue
		}

		// E3 / L7: respetar next_at actualizado mientras estaba en cola.
		if nextAt, err := model.ParseTime(rec.msg.Deliveries[idx].NextAt); err == nil && now.Before(nextAt) {
			cancelAndRelease()
			e.mu.Unlock()
			e.signalLoop()
			continue
		}

		// E7 / credenciales actuales: consultar siempre el snapshot más reciente.
		dv, destOK := snap.DestinationByID(job.destID)
		if !destOK || !dv.Data.Enabled {
			prevOwned := rec.isOwnedPending(e.self)
			reason := "destino eliminado o deshabilitado"
			rec.msg.Deliveries[idx].Status = model.DeliveryFailed
			rec.msg.Deliveries[idx].LastError = &reason
			rec.msg.Deliveries[idx].UpdatedAt = nowStr
			delete(rec.inFlight, job.destID)
			e.updateCountersDeltaLocked(rec, prevOwned, false)
			e.persistRecordLocked(rec)
			e.notifyWaitersLocked(rec)
			if peers := e.enabledPeerIDs(); len(peers) > 0 {
				e.markDonePendingLocked(rec, peers, now)
			}
			e.markDirtyLocked(rec)
			e.mu.Unlock()
			e.signalLoop()
			continue
		}

		clientName := ""
		if tv, ok := snap.TokenByID(rec.msg.TokenID); ok {
			if cv, ok := snap.ClientByID(tv.Data.ClientID); ok {
				clientName = cv.Data.Name
			}
		}
		if rec.resumes == nil {
			rec.resumes = make(map[string]*channel.ResumeState)
		}
		resume := rec.resumes[job.destID]
		if resume == nil {
			resume = &channel.ResumeState{}
			rec.resumes[job.destID] = resume
		}
		req := channel.Request{
			MessageID:   rec.msg.ID,
			Destination: dv.Data,
			ClientName:  clientName,
			Title:       rec.msg.Title,
			Message:     rec.msg.Message,
			Resume:      resume,
		}
		if rec.executing == nil {
			rec.executing = make(map[string]bool)
		}
		rec.executing[job.destID] = true
		e.executingCount++
		e.mu.Unlock()

		attemptCtx, cancel := context.WithTimeout(e.ctx, e.cfg.AttemptTimeout)
		err := e.sender.Send(attemptCtx, req)
		cancel()
		e.handleSendResult(job, req.Title, req.Message, err)
	}
}

func (e *Engine) handleSendResult(job sendJob, title, message string, err error) {
	now := e.now().UTC()
	nowStr := model.FormatTime(now)
	peers := e.enabledPeerIDs()

	e.mu.Lock()
	e.executingCount--
	if e.executingCount == 0 {
		select {
		case e.execDoneCh <- struct{}{}:
		default:
		}
	}
	rec, ok := e.msgs[job.msgID]
	if !ok {
		e.mu.Unlock()
		return
	}
	delete(rec.executing, job.destID)
	delete(rec.inFlight, job.destID)

	idx := -1
	for i := range rec.msg.Deliveries {
		if rec.msg.Deliveries[i].DestinationID == job.destID {
			idx = i
			break
		}
	}
	if idx == -1 || rec.msg.Deliveries[idx].Status != model.DeliveryPending {
		e.notifyWaitersLocked(rec)
		e.markDirtyLocked(rec)
		e.mu.Unlock()
		e.signalLoop()
		return
	}

	if err == nil {
		// Un éxito SIEMPRE se registra (L10: sent es final y gana siempre).
		prevOwned := rec.isOwnedPending(e.self)
		prevCopy := rec.isCopyPending(e.self)
		d := &rec.msg.Deliveries[idx]
		d.Attempts++
		d.UpdatedAt = nowStr
		if !slices.Contains(d.TriedBy, e.self) {
			d.TriedBy = append(d.TriedBy, e.self)
		}
		d.Status = model.DeliverySent
		d.LastError = nil
		if rec.msg.Turn == job.turn {
			delete(rec.consecTemp, job.destID)
			delete(rec.resumes, job.destID)
		}
		if len(peers) > 0 && !rec.conflict {
			e.markDonePendingLocked(rec, peers, now)
		}
		e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
		e.persistRecordLocked(rec)
		e.notifyWaitersLocked(rec)
		e.markDirtyLocked(rec)
		e.logger.Info("mensaje enviado", "message_id", rec.msg.ID, "destination_id", job.destID, "attempts", d.Attempts, "status", "sent")
		e.mu.Unlock()
		e.signalLoop()
		return
	}

	// Fallo en envío: si se canceló por apagado, no contar como intento fallido (L12).
	if e.shuttingDown && e.ctx.Err() != nil {
		e.markDirtyLocked(rec)
		e.mu.Unlock()
		return
	}

	// L3: si se detectó conflicto mientras estaba ejecutándose, dejarlo fallido sin reintento ni msg_done.
	if rec.conflict {
		reason := conflictErrorText
		d := &rec.msg.Deliveries[idx]
		d.Status = model.DeliveryFailed
		d.LastError = &reason
		d.UpdatedAt = nowStr
		e.persistRecordLocked(rec)
		e.notifyWaitersLocked(rec)
		e.markDirtyLocked(rec)
		e.mu.Unlock()
		e.signalLoop()
		return
	}

	// Si este nodo ya no es dueño o el turno cambió, un fallo NO debe tocar intentos, next_at ni estado.
	if rec.msg.Owner != e.self || rec.msg.Turn != job.turn {
		e.markDirtyLocked(rec)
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

	perm := false
	var retryAfter time.Duration
	errMsg := err.Error()
	var se *channel.SendError
	if errors.As(err, &se) {
		perm = se.IsPermanent()
		retryAfter = se.RetryAfter
		errMsg = se.Message
	} else {
		errMsg = channel.SanitizeError(errMsg, []string{title, message}, channel.MaxErrorRunes)
	}
	d.LastError = &errMsg

	if perm {
		d.Status = model.DeliveryFailed
		delete(rec.consecTemp, job.destID)
		delete(rec.resumes, job.destID)
		if len(peers) > 0 {
			e.markDonePendingLocked(rec, peers, now)
		}
		e.logger.Warn("envío fallido definitivo", "message_id", rec.msg.ID, "destination_id", job.destID, "attempts", d.Attempts, "status", "failed")
	} else {
		wait := BackoffForAttempt(d.Attempts, retryAfter)
		d.NextAt = model.FormatTime(now.Add(wait))
		if rec.consecTemp == nil {
			rec.consecTemp = make(map[string]int)
		}
		rec.consecTemp[job.destID]++
		// L6: tras 3 fallos temporales seguidos, ceder al siguiente nodo.
		if rec.consecTemp[job.destID] >= e.cfg.HandoffThreshold && len(peers) > 0 && rec.msg.Owner == e.self {
			rec.handoffQueued = true
			rec.consecTemp[job.destID] = 0
		}
		e.logger.Info("envío con fallo temporal", "message_id", rec.msg.ID, "destination_id", job.destID, "attempts", d.Attempts, "status", "pending")
	}

	e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
	e.persistRecordLocked(rec)
	e.notifyWaitersLocked(rec)
	e.markDirtyLocked(rec)
	e.mu.Unlock()
	e.signalLoop()
}

func (e *Engine) getOrCreatePeerPoolLocked(target string) *peerPool {
	p, ok := e.peerPools[target]
	if !ok {
		p = &peerPool{
			peerID:        target,
			notifyCh:      make(chan struct{}, 1),
			copyInFlight:  make(map[string]bool),
			doneInFlight:  make(map[string]bool),
			stateInFlight: make(map[string]bool),
		}
		e.peerPools[target] = p
		for i := 0; i < maxPeerConcurrency; i++ {
			e.wg.Add(1)
			go e.peerWorker(p)
		}
	}
	return p
}

func (e *Engine) isPeerCopyInFlightLocked(peer, msgID string) bool {
	p, ok := e.peerPools[peer]
	return ok && p.copyInFlight[msgID]
}

func (e *Engine) isPeerDoneInFlightLocked(peer, msgID string) bool {
	p, ok := e.peerPools[peer]
	return ok && p.doneInFlight[msgID]
}

func (e *Engine) enqueuePeerTask(target string, task peerTask) {
	e.mu.Lock()
	if e.ctx.Err() != nil {
		e.mu.Unlock()
		return
	}
	p := e.getOrCreatePeerPoolLocked(target)
	switch task.kind {
	case peerTaskCopy:
		if p.copyInFlight[task.msg.ID] {
			e.mu.Unlock()
			return
		}
		p.copyInFlight[task.msg.ID] = true
	case peerTaskDone, peerTaskPutFinal:
		if p.doneInFlight[task.doneReq.ID] {
			e.mu.Unlock()
			return
		}
		p.doneInFlight[task.doneReq.ID] = true
	case peerTaskState:
		if p.stateInFlight[task.stateID] {
			e.mu.Unlock()
			return
		}
		p.stateInFlight[task.stateID] = true
	}
	p.queue = append(p.queue, task)
	e.mu.Unlock()

	select {
	case p.notifyCh <- struct{}{}:
	default:
	}
}

func (e *Engine) peerWorker(p *peerPool) {
	defer e.wg.Done()
	for {
		e.mu.Lock()
		if e.ctx.Err() != nil {
			e.mu.Unlock()
			return
		}
		if len(p.queue) == 0 {
			e.mu.Unlock()
			select {
			case <-p.notifyCh:
			case <-e.ctx.Done():
				return
			}
			continue
		}
		task := p.queue[0]
		p.queue[0] = peerTask{}
		p.queue = p.queue[1:]
		if len(p.queue) > 0 {
			select {
			case p.notifyCh <- struct{}{}:
			default:
			}
		}
		e.mu.Unlock()

		switch task.kind {
		case peerTaskCopy:
			e.execCopy(p, task.msg)
		case peerTaskDone:
			e.execDone(p, task.doneReq)
		case peerTaskPutFinal:
			e.execPutFinal(p, task.doneReq.ID, task.msg)
		case peerTaskState:
			e.execSingleState(p, task.stateID)
		}
	}
}

func (e *Engine) launchCopy(msg model.Message, peers []string) {
	for _, peer := range peers {
		e.enqueuePeerTask(peer, peerTask{kind: peerTaskCopy, msg: msg})
	}
}

func (e *Engine) execCopy(p *peerPool, msg model.Message) {
	target := p.peerID
	defer func() {
		e.mu.Lock()
		delete(p.copyInFlight, msg.ID)
		if rec, ok := e.msgs[msg.ID]; ok {
			e.markDirtyLocked(rec)
		}
		e.mu.Unlock()
		e.signalLoop()
	}()

	ctx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
	resp, err := e.peers.SendMsgPut(ctx, target, MsgPutRequest{Message: msg})
	cancel()

	if err != nil {
		if IsPeerError(err, PeerErrConflict) {
			now := e.now().UTC()
			e.mu.Lock()
			if rec, ok := e.msgs[msg.ID]; ok {
				e.markConflictLocked(rec, now)
			}
			e.mu.Unlock()
			return
		}
		if IsPeerError(err, PeerErrStale) {
			// L2: quien recibió stale consulta msg_state a ese nodo antes de seguir.
			e.enqueuePeerTask(target, peerTask{kind: peerTaskState, stateID: msg.ID})
		}
		return
	}
	if !resp.Stored {
		return
	}
	e.mu.Lock()
	if rec, ok := e.msgs[msg.ID]; ok && !rec.conflict {
		if rec.copyPeers == nil {
			rec.copyPeers = make(map[string]bool)
		}
		rec.copyPeers[target] = true
		e.notifyWaitersLocked(rec)
	}
	e.mu.Unlock()
}

func (e *Engine) launchDone(req MsgDoneRequest, msg model.Message, peers []string) {
	for _, peer := range peers {
		e.mu.Lock()
		rec, ok := e.msgs[req.ID]
		hasCopy := ok && rec.copyPeers[peer]
		e.mu.Unlock()

		if hasCopy {
			e.enqueuePeerTask(peer, peerTask{kind: peerTaskDone, doneReq: req})
		} else {
			// L9: a un nodo sin copia confirmada se le envía msg_put con el estado final/actual.
			e.enqueuePeerTask(peer, peerTask{kind: peerTaskPutFinal, doneReq: req, msg: msg})
		}
	}
}

func (e *Engine) execDone(p *peerPool, req MsgDoneRequest) {
	target := p.peerID
	defer func() {
		e.mu.Lock()
		delete(p.doneInFlight, req.ID)
		if rec, ok := e.msgs[req.ID]; ok {
			e.markDirtyLocked(rec)
		}
		e.mu.Unlock()
		e.signalLoop()
	}()

	ctx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
	_, err := e.peers.SendMsgDone(ctx, target, req)
	cancel()
	if err != nil {
		return
	}
	e.mu.Lock()
	if rec, ok := e.msgs[req.ID]; ok {
		delete(rec.donePending, target)
	}
	e.mu.Unlock()
}

func (e *Engine) execPutFinal(p *peerPool, id string, msg model.Message) {
	target := p.peerID
	defer func() {
		e.mu.Lock()
		delete(p.doneInFlight, id)
		if rec, ok := e.msgs[id]; ok {
			e.markDirtyLocked(rec)
		}
		e.mu.Unlock()
		e.signalLoop()
	}()

	ctx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
	resp, err := e.peers.SendMsgPut(ctx, target, MsgPutRequest{Message: msg})
	cancel()
	if err != nil {
		if IsPeerError(err, PeerErrConflict) {
			now := e.now().UTC()
			e.mu.Lock()
			if rec, ok := e.msgs[id]; ok {
				e.markConflictLocked(rec, now)
			}
			e.mu.Unlock()
			return
		}
		if IsPeerError(err, PeerErrStale) {
			e.mu.Lock()
			if rec, ok := e.msgs[id]; ok {
				delete(rec.donePending, target)
			}
			e.mu.Unlock()
			e.enqueuePeerTask(target, peerTask{kind: peerTaskState, stateID: id})
		}
		return
	}
	if !resp.Stored {
		return
	}
	e.mu.Lock()
	if rec, ok := e.msgs[id]; ok {
		if rec.copyPeers == nil && !rec.summary {
			rec.copyPeers = make(map[string]bool)
		}
		if rec.copyPeers != nil {
			rec.copyPeers[target] = true
		}
		delete(rec.donePending, target)
	}
	e.mu.Unlock()
}

func (e *Engine) execSingleState(p *peerPool, id string) {
	target := p.peerID
	defer func() {
		e.mu.Lock()
		delete(p.stateInFlight, id)
		if rec, ok := e.msgs[id]; ok {
			e.markDirtyLocked(rec)
		}
		e.mu.Unlock()
		e.signalLoop()
	}()

	ctx, cancel := context.WithTimeout(e.ctx, e.cfg.FailoverStateTimeout)
	e.syncStatesFromPeers(ctx, []string{target}, []string{id})
	cancel()
}

func (e *Engine) launchLease(items []MsgLeaseItem, peers []string) {
	for _, peer := range peers {
		e.mu.Lock()
		p := e.getOrCreatePeerPoolLocked(peer)
		if p.leaseActive {
			e.mu.Unlock()
			continue
		}
		p.leaseActive = true
		e.mu.Unlock()

		e.wg.Add(1)
		go func(target string, pool *peerPool) {
			defer e.wg.Done()
			defer func() {
				e.mu.Lock()
				pool.leaseActive = false
				e.mu.Unlock()
			}()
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
					e.markDirtyLocked(rec)
				}
			}
			for _, st := range resp.Stale {
				if rec, ok := e.msgs[st.ID]; ok && !rec.conflict {
					if incomingOwnershipWins(st.Turn, st.Owner, rec.msg.Turn, rec.msg.Owner) {
						prevOwned := rec.isOwnedPending(e.self)
						prevCopy := rec.isCopyPending(e.self)
						rec.msg.Turn = st.Turn
						rec.msg.Owner = st.Owner
						rec.lastLeaseAt = now
						e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
						e.persistRecordLocked(rec)
						e.markDirtyLocked(rec)
					}
				}
			}
			e.mu.Unlock()
			e.signalLoop()
		}(peer, p)
	}
}

// launchFailoverBatch agrupa todos los IDs de copia vencidos en una sola consulta
// msg_state por par (L5).
func (e *Engine) launchFailoverBatch(ids []string, peers []string) {
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		if len(peers) > 0 {
			stateCtx, cancel := context.WithTimeout(e.ctx, e.cfg.FailoverStateTimeout)
			e.syncStatesFromPeers(stateCtx, peers, ids)
			cancel()
		}
		now := e.now().UTC()
		snap := e.state.Snapshot()
		enabled := e.isEnabled()

		e.mu.Lock()
		shuttingDown := e.shuttingDown
		for _, id := range ids {
			rec, ok := e.msgs[id]
			if !ok {
				continue
			}
			rec.failoverActive = false
			if shuttingDown || !enabled || rec.conflict || rec.msg.Status() != model.MessagePending ||
				rec.msg.Owner == e.self || !e.isLeaseExpiredLocked(rec, snap, now) {
				e.markDirtyLocked(rec)
				continue
			}
			prevCopy := rec.isCopyPending(e.self)
			rec.msg.Owner = e.self
			rec.msg.Turn++
			// M8 / L5: no dar copyConfirmed al relevar; se copiará a los vivos.
			rec.copyPeers = make(map[string]bool)
			rec.nextCopyAt = time.Time{}
			rec.lastLeaseAt = now
			rec.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
			e.applyTakeoverNextAtLocked(rec, now)
			e.updateCountersDeltaLocked(rec, false, prevCopy)
			e.persistRecordLocked(rec)
			e.markDirtyLocked(rec)
		}
		e.mu.Unlock()
		e.signalLoop()
	}()
}

func (e *Engine) launchHandoff(m model.Message, peers []string) {
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		acceptedBy := ""
		stalePeer := ""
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
			if IsPeerError(err, PeerErrStale) {
				stalePeer = peer
				break
			}
		}
		if stalePeer != "" {
			e.enqueuePeerTask(stalePeer, peerTask{kind: peerTaskState, stateID: m.ID})
		}
		now := e.now().UTC()
		e.mu.Lock()
		rec, ok := e.msgs[m.ID]
		if !ok {
			e.mu.Unlock()
			return
		}
		rec.handoffActive = false
		if acceptedBy != "" && incomingOwnershipWins(m.Turn, acceptedBy, rec.msg.Turn, rec.msg.Owner) {
			prevOwned := rec.isOwnedPending(e.self)
			prevCopy := rec.isCopyPending(e.self)
			rec.msg.Owner = acceptedBy
			rec.msg.Turn = m.Turn
			rec.lastLeaseAt = now
			e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
			e.persistRecordLocked(rec)
		}
		e.markDirtyLocked(rec)
		e.mu.Unlock()
		e.signalLoop()
	}()
}
