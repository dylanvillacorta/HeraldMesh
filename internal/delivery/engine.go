package delivery

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

const (
	maxPeerConcurrency    = 4
	maxHandoffConcurrency = 16
	maxStateBatchIDs      = 500
	peerRequestTimeout    = 5 * time.Second
	deadPeerMemory        = 5 * time.Second
	persistCheckInterval  = time.Second
	conflictErrorText     = "conflicto de clave de idempotencia"
	expiredErrorText      = "caducado"

	// supersededMargin cubre el desvío de reloj tolerado entre nodos (C9) al decidir
	// si otro nodo pudo reutilizar ya la clave de un mensaje (M5).
	supersededMargin = 2 * time.Minute

	// Reparto del apagado (L12). El total nunca pasa de shutdownTotal.
	shutdownTotal       = 25 * time.Second
	shutdownCancelGrace = time.Second
	shutdownHandoffEnd  = 19 * time.Second
	shutdownDrainGrace  = 2 * time.Second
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

const (
	bucketNone uint8 = iota
	bucketOwned
	bucketCopy
)

type msgRecord struct {
	msg              model.Message
	bytes            int
	summary          bool // M14: solo metadatos en memoria; contenido vive en SQLite
	conflict         bool
	archivedID       string          // M5: ID bajo el que quedó archivado si fue reemplazado
	copyPeers        map[string]bool // nodos que confirmaron tener la copia del turno actual
	nextCopyAt       time.Time
	lastLeaseAt      time.Time
	consecTemp       map[string]int // fallos temporales seguidos por destino (L6)
	resumes          map[string]*channel.ResumeState
	inFlight         map[string]bool // en cola o ejecutándose hacia un destino
	executing        map[string]bool // ejecutando e.sender.Send ahora mismo (L12)
	handoffQueued    bool
	handoffActive    bool                 // lo apaga solo la goroutine de la cesión
	disabledFallback bool                 // N16: ningún par aceptó (o nodo solo); lo termina él
	failoverActive   bool                 // lo apaga solo la goroutine del relevo
	donePending      map[string]time.Time // peer -> deadline hasta cuándo reintentar msg_done (L9)
	nextDoneAt       time.Time
	waiters          []chan NotifyResult

	// Contabilidad exacta de capacidad (M13).
	inMsgs              bool
	countedOwnedPending bool
	countedCopyPending  bool
	countedBucket       uint8
	countedBytes        int

	// Índices internos para planificación O(log N) sin recorrer e.msgs.
	active   bool
	dirty    bool
	nextWake time.Time
	heapIdx  int
	stepSeq  uint64 // última pasada del bucle que lo procesó
}

func (r *msgRecord) isOwnedPending(self string) bool {
	return !r.conflict && !r.summary && r.msg.Owner == self && r.msg.Status() == model.MessagePending
}

func (r *msgRecord) isCopyPending(self string) bool {
	return !r.conflict && !r.summary && r.msg.Owner != self && r.msg.Status() == model.MessagePending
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
	rec     *msgRecord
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
	rec    *msgRecord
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
)

// peerTask identifica un trabajo hacia otro nodo. Lo que se envía se toma del registro
// al ejecutarlo, no al encolarlo: la cola de un nodo lento puede tardar minutos.
type peerTask struct {
	kind peerTaskKind
	rec  *msgRecord
}

type peerPool struct {
	peerID      string
	queue       []peerTask
	notifyCh    chan struct{}
	busy        map[peerTask]bool // en cola o en curso
	leaseActive bool              // hay un msg_lease en curso
	leaseDue    bool              // toca enviar msg_lease en cuanto se pueda
	nextLeaseAt time.Time
}

type leaseTarget struct {
	rec  *msgRecord
	item MsgLeaseItem
}

type handoffTarget struct {
	rec         *msgRecord
	msg         model.Message
	forDisabled bool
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
	owned          map[*msgRecord]struct{} // propios con contenido: candidatos a reserva (L4)
	staleSummaries map[string]*msgRecord   // resúmenes con cambios que quizá no están aún en disco
	dirtyIDs       map[string]struct{}
	wakeQ          wakeHeap
	purgeQ         purgeHeap
	lastSnap       *state.Snapshot
	lastPeers      []string
	lastEnabled    bool
	hasLastEnabled bool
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
	steps          atomic.Int64
	stepSeq        uint64
	rankSnap       *state.Snapshot
	rankCache      map[string]int

	// Control de ciclo de vida para cierre limpio sin goroutines colgadas.
	ctx         context.Context
	cancel      context.CancelFunc
	sendCtx     context.Context // derivado de ctx; se cancela antes de ceder en el apagado
	sendCancel  context.CancelFunc
	unsubscribe func()
	signalCh    chan struct{}
	handoffSem  chan struct{}
	handoffDead deadPeers
	wg          sync.WaitGroup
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
	sendCtx, sendCancel := context.WithCancel(ctx)
	return &Engine{
		self:           opts.SelfNodeID,
		state:          opts.State,
		store:          opts.Store,
		persist:        pers,
		peers:          opts.Peers,
		sender:         opts.Sender,
		logger:         logger,
		now:            nowFn,
		operational:    opts.Operational,
		cfg:            cfg,
		msgs:           make(map[string]*msgRecord),
		active:         make(map[string]*msgRecord),
		owned:          make(map[*msgRecord]struct{}),
		staleSummaries: make(map[string]*msgRecord),
		dirtyIDs:       make(map[string]struct{}),
		pools:          make(map[string]*destPool),
		peerPools:      make(map[string]*peerPool),
		execDoneCh:     make(chan struct{}, 1),
		ctx:            ctx,
		cancel:         cancel,
		sendCtx:        sendCtx,
		sendCancel:     sendCancel,
		signalCh:       make(chan struct{}, 1),
		handoffSem:     make(chan struct{}, maxHandoffConcurrency),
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
		heapIdx:     -1,
	}
}

// stampDeliveryTurns anota que todos los estados pertenecen al turno del mensaje:
// quien crea, toma o recibe un turno fija con él los estados de los que parte.
func stampDeliveryTurns(m *model.Message) {
	for i := range m.Deliveries {
		m.Deliveries[i].Turn = m.Turn
	}
}

// statesCurrent informa si todos los estados no finales son del turno del mensaje.
// Es falso cuando una reserva anunció un turno nuevo y el msg_put aún no llegó (L4).
func statesCurrent(m *model.Message) bool {
	for i := range m.Deliveries {
		if d := &m.Deliveries[i]; d.Status != model.DeliverySent && d.Turn < m.Turn {
			return false
		}
	}
	return true
}

// currentDeliveries devuelve los estados que se pueden comunicar junto al turno del
// mensaje: los de un turno anterior se omiten, porque quien los recibiera los tomaría
// por resultados del turno nuevo (L4, L10).
func currentDeliveries(m *model.Message) []model.Delivery {
	out := make([]model.Delivery, 0, len(m.Deliveries))
	for i := range m.Deliveries {
		if d := &m.Deliveries[i]; d.Status == model.DeliverySent || d.Turn >= m.Turn {
			out = append(out, d.Clone())
		}
	}
	return out
}

func countTerminal(dels []model.Delivery) int {
	n := 0
	for i := range dels {
		if dels[i].Status != model.DeliveryPending {
			n++
		}
	}
	return n
}

func hasDeliveryIn(dels []model.Delivery, status model.DeliveryStatus) bool {
	return slices.ContainsFunc(dels, func(d model.Delivery) bool { return d.Status == status })
}

func (e *Engine) addRecordLocked(rec *msgRecord, now time.Time) {
	e.msgs[rec.msg.ID] = rec
	rec.inMsgs = true
	if rec.summary {
		e.schedulePurgeLocked(rec, now)
	} else {
		e.markDirtyLocked(rec)
	}
	e.syncCountersLocked(rec)
}

// setOwnerLocked aplica un cambio de dueño o de turno (L1). Lo confirmado para el
// turno anterior deja de valer (L9); si el dueño pasa a ser este nodo, sus estados
// son desde ahora los del turno nuevo.
func (e *Engine) setOwnerLocked(rec *msgRecord, owner string, turn int, now time.Time) {
	rec.msg.Owner = owner
	rec.msg.Turn = turn
	rec.lastLeaseAt = now
	rec.nextCopyAt = time.Time{}
	rec.handoffQueued = false
	rec.disabledFallback = false
	if !rec.summary {
		rec.copyPeers = make(map[string]bool)
		rec.consecTemp = make(map[string]int)
	}
	if owner == e.self {
		stampDeliveryTurns(&rec.msg)
	}
	e.syncCountersLocked(rec)
}

// confirmCopy anota que peer tiene la copia del turno actual (L2). Un resumen
// no lleva esa cuenta (M14).
func (rec *msgRecord) confirmCopy(peer string) {
	if peer == "" || rec.summary {
		return
	}
	if rec.copyPeers == nil {
		rec.copyPeers = make(map[string]bool)
	}
	rec.copyPeers[peer] = true
}

func (e *Engine) syncCountersLocked(rec *msgRecord) {
	if rec.countedOwnedPending {
		e.ownedPending--
		rec.countedOwnedPending = false
	}
	if rec.countedCopyPending {
		e.copyPending--
		rec.countedCopyPending = false
	}
	if rec.countedBucket == bucketOwned {
		e.ownedBytes -= rec.countedBytes
	} else if rec.countedBucket == bucketCopy {
		e.copyBytes -= rec.countedBytes
	}
	rec.countedBucket = bucketNone
	rec.countedBytes = 0

	if rec.inMsgs && !rec.summary && !rec.conflict && rec.msg.Owner == e.self {
		e.owned[rec] = struct{}{}
	} else {
		delete(e.owned, rec)
	}
	if !rec.inMsgs {
		return
	}
	if rec.isOwnedPending(e.self) {
		e.ownedPending++
		rec.countedOwnedPending = true
	} else if rec.isCopyPending(e.self) {
		e.copyPending++
		rec.countedCopyPending = true
	}
	// M13: contar también el contenido de los terminados que aún no se pueden liberar (M14).
	if !rec.summary && rec.bytes > 0 {
		if rec.msg.Owner == e.self {
			e.ownedBytes += rec.bytes
			rec.countedBucket = bucketOwned
		} else {
			e.copyBytes += rec.bytes
			rec.countedBucket = bucketCopy
		}
		rec.countedBytes = rec.bytes
	}
}

func (e *Engine) uncountRecordLocked(rec *msgRecord) {
	rec.inMsgs = false
	if e.staleSummaries[rec.msg.ID] == rec {
		delete(e.staleSummaries, rec.msg.ID)
	}
	e.syncCountersLocked(rec)
}

// markDirtyLocked pide al bucle que reevalúe el registro. Un resumen no tiene nada
// que planificar: ni se envía ni se releva (M14).
func (e *Engine) markDirtyLocked(rec *msgRecord) {
	if rec == nil || rec.summary || !rec.inMsgs {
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
		created = now
	}
	purgeAt := created.Add(e.cfg.MessageTTL)
	if !now.Before(purgeAt) {
		// Ya cumplió 24h desde su creación: liberar inmediatamente.
		if cur, ok := e.msgs[rec.msg.ID]; ok && cur == rec {
			e.uncountRecordLocked(rec)
			delete(e.msgs, rec.msg.ID)
		}
		return
	}
	heap.Push(&e.purgeQ, purgeItem{id: rec.msg.ID, rec: rec, purgeAt: purgeAt})
}

func (e *Engine) isEnabled() bool {
	if e.operational != nil && !e.operational() {
		return false
	}
	nv, ok := e.state.Snapshot().NodeByID(e.self)
	if !ok {
		return !e.isRetired()
	}
	return nv.Data.Enabled
}

// isRetired informa si el registro de este nodo está borrado (N15).
func (e *Engine) isRetired() bool {
	r, ok := e.state.Snapshot().Record(model.KindNode, e.self)
	return ok && r.Deleted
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
		if rec.inMsgs {
			e.staleSummaries[rec.msg.ID] = rec
		}
	}
}

func (e *Engine) isPersisted(id string) bool {
	if e.store == nil || e.persist == nil {
		return true
	}
	return e.persist.IsMessagePersisted(id)
}

// archiveAndReplaceLocked aplica M5: el mensaje anterior sale de memoria con otro ID,
// lo que tuviera pendiente queda caducado y su ID pasa al mensaje nuevo. Devuelve el
// registro nuevo.
func (e *Engine) archiveAndReplaceLocked(oldRec *msgRecord, newMsg model.Message, now time.Time) *msgRecord {
	oldID := oldRec.msg.ID
	oldCreated, err := model.ParseTime(oldRec.msg.CreatedAt)
	if err != nil {
		oldCreated = now
	}
	oldRec.archivedID = model.ArchivedMessageID(oldID, oldCreated)
	expirePending(&oldRec.msg, nil, now)
	clear(oldRec.donePending)
	oldRec.nextDoneAt = time.Time{}
	oldRec.handoffQueued = false
	e.releaseWaitersLocked(oldRec, e.enabledPeerIDs())
	e.uncountRecordLocked(oldRec)
	e.removeFromActiveLocked(oldRec)

	newRec := e.newRecord(newMsg, now)
	e.addRecordLocked(newRec, now)

	if e.store != nil {
		e.store.EnqueueArchiveAndReplace(oldID, oldRec.archivedID, newMsg)
		e.persistArchivedLocked(oldRec)
	}
	return newRec
}

// persistArchivedLocked guarda bajo su ID de archivo el estado final de un mensaje
// reemplazado, para que un reinicio no encuentre nada pendiente en él (M5).
func (e *Engine) persistArchivedLocked(rec *msgRecord) {
	if e.store == nil {
		return
	}
	final := rec.msg.Clone()
	final.ID = rec.archivedID
	if !rec.summary {
		e.store.EnqueueMessage(final)
	} else if e.persist != nil {
		e.persist.EnqueueMessageState(final)
	}
}

// expirePending deja fallido con motivo caducado lo que siga pendiente, salvo los
// destinos de skip, y devuelve si cambió algo (M5, E8).
func expirePending(m *model.Message, skip map[string]bool, now time.Time) bool {
	changed := false
	nowStr := model.FormatTime(now)
	for i := range m.Deliveries {
		d := &m.Deliveries[i]
		if d.Status != model.DeliveryPending || skip[d.DestinationID] {
			continue
		}
		reason := expiredErrorText
		d.Status = model.DeliveryFailed
		d.LastError = &reason
		d.UpdatedAt = nowStr
		changed = true
	}
	return changed
}

func deliveryEqual(a, b model.Delivery) bool {
	if a.DestinationID != b.DestinationID ||
		a.Status != b.Status ||
		a.Turn != b.Turn ||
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

// sameDeliveries compara dos listas de estados obtenidas del mismo registro, que
// conserva siempre el orden de sus destinos.
func sameDeliveries(a, b []model.Delivery) bool {
	return slices.EqualFunc(a, b, func(x, y model.Delivery) bool {
		return x.DestinationID == y.DestinationID && x.Status == y.Status && x.Turn == y.Turn
	})
}

// mergeDeliveries aplica L10 usando el turno propio de cada estado local. Solo con
// full (un msg_put cuyo turno no pierde, que trae el mensaje entero) puede volver a
// pendiente un destino terminado o aparecer un destino pendiente nuevo (L13, M14).
func mergeDeliveries(local, incoming []model.Delivery, inTurn int, full bool) ([]model.Delivery, bool) {
	out := make([]model.Delivery, len(local), len(local)+len(incoming))
	byDest := make(map[string]int, len(local))
	for i := range local {
		out[i] = local[i].Clone()
		byDest[local[i].DestinationID] = i
	}
	changed := false
	for i := range incoming {
		in := incoming[i].Clone()
		in.Turn = inTurn
		idx, ok := byDest[in.DestinationID]
		if !ok {
			if in.Status == model.DeliveryPending && !full {
				continue
			}
			byDest[in.DestinationID] = len(out)
			out = append(out, in)
			changed = true
			continue
		}
		cur := out[idx]
		if in.Status == model.DeliveryPending && cur.Status != model.DeliveryPending && !full {
			continue
		}
		merged := model.MergeDelivery(cur, cur.Turn, in, inTurn)
		switch {
		case merged.Status == model.DeliverySent:
			merged.Turn = max(cur.Turn, inTurn)
		case merged.Status == model.DeliveryPending && !full:
			// Sin el mensaje entero no se conoce su nuevo vencimiento (L13): el estado
			// sigue siendo del turno anterior hasta que llegue el msg_put.
			merged.Turn = cur.Turn
		}
		if cur.Status == model.DeliverySent {
			merged.Turn = cur.Turn
		}
		if !deliveryEqual(merged, cur) {
			out[idx] = merged
			changed = true
		}
	}
	if !changed {
		return local, false
	}
	return out, true
}

// mergeDeliveriesLocked fusiona estados sueltos (msg_done, msg_state, msg_put que
// pierde): nunca devuelve a pendiente nada terminado.
func (e *Engine) mergeDeliveriesLocked(rec *msgRecord, incoming []model.Delivery, inTurn int) bool {
	merged, changed := mergeDeliveries(rec.msg.Deliveries, incoming, inTurn, false)
	if changed {
		rec.msg.Deliveries = merged
	}
	return changed
}

// afterRemoteStatesLocked guarda, comunica y replanifica un registro cuyos estados o
// dueño cambiaron por información de otro nodo.
func (e *Engine) afterRemoteStatesLocked(rec *msgRecord, prevTerminal int, fromPeer string, peers []string, now time.Time) {
	e.syncCountersLocked(rec)
	e.persistRecordLocked(rec)
	if rec.msg.Owner == e.self && countTerminal(rec.msg.Deliveries) > prevTerminal {
		// L9: el dueño también informa de lo que supo por otro nodo.
		others := make([]string, 0, len(peers))
		for _, p := range peers {
			if p != fromPeer {
				others = append(others, p)
			}
		}
		e.markDonePendingLocked(rec, others, now)
	}
	e.notifyWaitersLocked(rec)
	e.markDirtyLocked(rec)
}

// restoreContentLocked devuelve su contenido a un resumen que va a quedar pendiente.
func (e *Engine) restoreContentLocked(rec *msgRecord, from model.Message) {
	rec.msg.Title = from.Title
	rec.msg.Message = from.Message
	rec.msg.Category = from.Category
	rec.bytes = msgBytes(rec.msg)
	rec.summary = false
	rec.resumes = make(map[string]*channel.ResumeState)
	rec.consecTemp = make(map[string]int)
	rec.inFlight = make(map[string]bool)
	rec.executing = make(map[string]bool)
	rec.copyPeers = make(map[string]bool)
	rec.donePending = make(map[string]time.Time)
	if e.staleSummaries[rec.msg.ID] == rec {
		delete(e.staleSummaries, rec.msg.ID)
	}
	e.syncCountersLocked(rec)
}

// fitsLocked aplica M13 a un mensaje que va a ocupar memoria: propios y copias se
// cuentan aparte, y el contenido ocupa sitio esté pendiente o terminado.
func (e *Engine) fitsLocked(owner string, pending bool, size int) bool {
	count, maxCount, used, maxUsed := e.ownedPending, e.cfg.MaxOwned, e.ownedBytes, e.cfg.MaxOwnedBytes
	if owner != e.self {
		count, maxCount, used, maxUsed = e.copyPending, e.cfg.MaxCopies, e.copyBytes, e.cfg.MaxCopiesBytes
	}
	if pending && count >= maxCount {
		return false
	}
	return used+size <= maxUsed
}

// takeOwnershipLocked hace dueño a este nodo con un turno más (M8, L5).
func (e *Engine) takeOwnershipLocked(rec *msgRecord, now time.Time) {
	e.setOwnerLocked(rec, e.self, rec.msg.Turn+1, now)
	e.applyTakeoverNextAtLocked(rec, now)
	e.persistRecordLocked(rec)
	e.markDirtyLocked(rec)
}

// markConflictLocked aplica L3: marca como fallidas las entregas que no empezaron,
// saca el mensaje de la capacidad pendiente, persiste, limpia donePending y
// notifica 409 a quienes esperen.
func (e *Engine) markConflictLocked(rec *msgRecord, now time.Time) {
	if rec.conflict {
		e.notifyWaitersLocked(rec)
		return
	}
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
	e.syncCountersLocked(rec)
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

// mayBeSuperseded informa si otro nodo pudo haber reutilizado ya la clave de m para un
// mensaje nuevo con el mismo ID. Las operaciones que solo llevan el ID no distinguen
// uno de otro: con estos mensajes únicamente vale un msg_put, que trae la fecha (M5).
func (e *Engine) mayBeSuperseded(m *model.Message, now time.Time) bool {
	created, err := model.ParseTime(m.CreatedAt)
	if err != nil {
		return false
	}
	margin := min(supersededMargin, e.cfg.MessageTTL/10)
	if now.Before(created.Add(e.cfg.MessageTTL - margin)) {
		return false
	}
	return m.ID == model.MessageID(m.TokenID, m.IdempotencyKey)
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
	peers := e.enabledPeerIDs()
	if _, ready := e.buildResultLocked(rec, peers); ready {
		e.releaseWaitersLocked(rec, peers)
	}
}

// releaseWaitersLocked responde a quienes esperan en /notify con el estado actual.
func (e *Engine) releaseWaitersLocked(rec *msgRecord, peers []string) {
	if len(rec.waiters) == 0 {
		return
	}
	res, _ := e.buildResultLocked(rec, peers)
	waiters := rec.waiters
	rec.waiters = nil
	for _, ch := range waiters {
		ch <- res
		close(ch)
	}
}

// Start carga pendientes y claves recientes desde SQLite, consulta msg_state a
// los pares (L11) y arranca el bucle de planificación. Si no puede cargarlos devuelve el
// error: sin ellos, el nodo dejaría mensajes sin enviar y repetiría los ya enviados.
func (e *Engine) Start(ctx context.Context) error {
	e.mu.Lock()
	if e.started {
		e.mu.Unlock()
		return nil
	}
	e.started = true
	e.mu.Unlock()

	if e.store != nil {
		now := e.now().UTC()
		pending, err := e.store.LoadPendingMessages()
		if err != nil {
			return e.startFailed("cargar mensajes pendientes", err)
		}
		keys, err := e.store.LoadRecentMessageKeys(now.Add(-e.cfg.MessageTTL))
		if err != nil {
			return e.startFailed("cargar claves recientes", err)
		}
		// L11: consultar msg_state a los demás con plazo de 3s antes de reenviar.
		if ids := e.loadStored(pending, keys, now); len(ids) > 0 {
			if peers := e.enabledPeerIDs(); len(peers) > 0 {
				stateCtx, cancel := context.WithTimeout(ctx, e.cfg.StartupStateTimeout)
				e.syncStatesFromPeers(stateCtx, peers, ids)
				cancel()
			}
		}
	}

	unsubscribe := e.state.Subscribe(func([]model.Record) { e.signalLoop() })
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.shuttingDown {
		// Shutdown llegó durante la carga: no queda nadie que cancele después.
		defer unsubscribe()
		return nil
	}
	e.unsubscribe = unsubscribe
	e.wg.Add(1)
	go e.loop()
	return nil
}

// startFailed deja que se pueda volver a intentar el arranque.
func (e *Engine) startFailed(what string, err error) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.started = false
	return fmt.Errorf("%s: %w", what, err)
}

// loadStored pone en memoria lo leído de SQLite y devuelve los ID pendientes.
func (e *Engine) loadStored(pending []model.Message, keys []store.MessageKeySummary, now time.Time) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var ids []string
	for _, m := range pending {
		if cur, exists := e.msgs[m.ID]; exists {
			// Llegó por msg_put antes de terminar la carga: es más nuevo, pero lo que
			// este nodo ya envió no se repite.
			if cur.msg.CreatedAt == m.CreatedAt && cur.msg.BodyHash == m.BodyHash {
				before := countTerminal(cur.msg.Deliveries)
				for i := range m.Deliveries {
					e.mergeDeliveriesLocked(cur, m.Deliveries[i:i+1], m.Deliveries[i].Turn)
				}
				e.afterRemoteStatesLocked(cur, before, "", e.enabledPeerIDs(), now)
			}
			continue
		}
		e.addRecordLocked(e.newRecord(m, now), now)
		ids = append(ids, m.ID)
	}
	for _, k := range keys {
		if _, exists := e.msgs[k.ID]; exists {
			continue
		}
		rec := e.newRecord(model.Message{
			ID:             k.ID,
			TokenID:        k.TokenID,
			IdempotencyKey: k.IdempotencyKey,
			BodyHash:       k.BodyHash,
			CreatedAt:      k.CreatedAt,
			ExpiresAt:      k.ExpiresAt,
			Owner:          k.Owner,
			Turn:           k.Turn,
			Deliveries:     k.Deliveries,
		}, now)
		rec.summary = true // M14: solo metadatos; el contenido permanece en SQLite.
		rec.bytes = 0
		e.addRecordLocked(rec, now)
	}
	return ids
}

// syncStatesFromPeers consulta msg_state a la vez a varios pares y fusiona lo que
// contesten antes de vencer ctx (L2, L5, L11). Devuelve los ID que cambiaron.
func (e *Engine) syncStatesFromPeers(ctx context.Context, peers []string, ids []string) map[string]bool {
	changed := make(map[string]bool)
	if len(peers) == 0 || len(ids) == 0 {
		return changed
	}
	results := make([][]MsgStateItem, len(peers))
	var wg sync.WaitGroup
	for i, p := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for chunk := range slices.Chunk(ids, maxStateBatchIDs) {
				resp, err := e.peers.SendMsgState(ctx, p, MsgStateRequest{IDs: chunk})
				if err != nil {
					return
				}
				results[i] = append(results[i], resp.Messages...)
			}
		}()
	}
	wg.Wait()

	now := e.now().UTC()
	enabled := e.enabledPeerIDs()
	e.mu.Lock()
	defer e.mu.Unlock()
	for i, msgs := range results {
		for _, it := range msgs {
			if e.mergeStateItemLocked(peers[i], it, enabled, now) {
				changed[it.ID] = true
			}
		}
	}
	return changed
}

// mergeStateItemLocked fusiona la respuesta de peer sobre un mensaje (L5, L10, L11).
func (e *Engine) mergeStateItemLocked(peer string, it MsgStateItem, enabled []string, now time.Time) bool {
	rec, ok := e.msgs[it.ID]
	if !ok || rec.conflict || e.mayBeSuperseded(&rec.msg, now) {
		return false
	}
	before := countTerminal(rec.msg.Deliveries)
	adopt := incomingOwnershipWins(it.Turn, it.Owner, rec.msg.Turn, rec.msg.Owner)
	if adopt && it.Owner == e.self && reopensFailed(rec.msg.Deliveries, it.Deliveries) {
		// Este nodo perdió el rastro de un reintento manual suyo (L13). Sin el msg_put no
		// puede retomarlo: al no renovar ese turno, lo releva quien sí tiene la copia.
		adopt = false
	}
	changed := e.mergeDeliveriesLocked(rec, it.Deliveries, it.Turn)
	switch {
	case adopt:
		e.setOwnerLocked(rec, it.Owner, it.Turn, now)
		if it.Owner == peer {
			rec.confirmCopy(peer)
		}
		if it.Owner == e.self {
			e.applyTakeoverNextAtLocked(rec, now)
		}
		changed = true
	case it.Owner == peer && rec.msg.Owner == peer && it.Turn == rec.msg.Turn:
		// L5: si contesta el propio dueño y lo sigue teniendo, cuenta como renovación.
		rec.lastLeaseAt = now
	}
	if changed {
		e.afterRemoteStatesLocked(rec, before, peer, enabled, now)
	} else {
		e.markDirtyLocked(rec)
	}
	return changed
}

// reopensFailed informa si remote tiene pendiente algo que local da por fallido.
func reopensFailed(local, remote []model.Delivery) bool {
	for i := range remote {
		if remote[i].Status != model.DeliveryPending {
			continue
		}
		for j := range local {
			if local[j].DestinationID == remote[i].DestinationID && local[j].Status == model.DeliveryFailed {
				return true
			}
		}
	}
	return false
}

// AcceptAndWait acepta un mensaje (M4–M10, M13) y devuelve el resultado cuando
// se cumple la primera condición (200, 202, 409 o 422) o pasan 5 segundos (503).
// Si ctx se cancela, el envío continúa en segundo plano (M10).
func (e *Engine) AcceptAndWait(ctx context.Context, in AcceptInput) NotifyResult {
	res, rec, waitCh := e.accept(in)
	if waitCh == nil {
		return res
	}
	e.signalLoop()
	return e.waitForResult(ctx, rec, waitCh)
}

// accept registra el mensaje o localiza el existente. Si waitCh no es nil, el
// resultado definitivo llegará por él.
func (e *Engine) accept(in AcceptInput) (NotifyResult, *msgRecord, chan NotifyResult) {
	now := e.now().UTC()
	nowStr := model.FormatTime(now)
	msgID := model.MessageID(in.TokenID, in.IdempotencyKey)
	bodyHash := model.BodyHash(in.Title, in.Message, in.Category)
	peers := e.enabledPeerIDs()
	reject := func(status int, code, text string) (NotifyResult, *msgRecord, chan NotifyResult) {
		return NotifyResult{
			HTTPStatus:     status,
			ErrorCode:      code,
			ErrorMessage:   text,
			ID:             msgID,
			IdempotencyKey: in.IdempotencyKey,
		}, nil, nil
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.shuttingDown {
		return reject(503, "unavailable", "el nodo se está apagando")
	}

	existing, exists := e.msgs[msgID]
	if exists && !e.isWindowExpired(existing.msg, now) {
		// L3 / M7: misma clave dentro de la ventana de 24h.
		if existing.msg.BodyHash != bodyHash || existing.conflict {
			return reject(409, "idempotency_conflict", "la misma clave de idempotencia se usó con otro contenido")
		}
		if existing.msg.Status() == model.MessagePending {
			switch {
			case existing.summary:
				// Un resumen pendiente (el contenido guardado no se pudo leer) no se puede
				// enviar: la repetición trae el mismo contenido y permite retomarlo (M14).
				size := msgBytes(model.Message{Title: in.Title, Message: in.Message, Category: in.Category, IdempotencyKey: in.IdempotencyKey})
				if !e.fitsLocked(e.self, true, size) {
					return reject(503, "queue_full", "la cola de mensajes está llena")
				}
				e.restoreContentLocked(existing, model.Message{Title: in.Title, Message: in.Message, Category: in.Category})
				e.takeOwnershipLocked(existing, now)
			case existing.msg.Owner != e.self && e.isLeaseExpiredLocked(existing, e.state.Snapshot(), now):
				// M8: la reserva venció: tomar propiedad y tratarlo como propio.
				e.takeOwnershipLocked(existing, now)
			case existing.msg.Owner != e.self:
				// M8: reserva del dueño vigente -> 202 (este nodo y el dueño lo tienen).
				sent, failed, pending := existing.msg.Counts()
				return NotifyResult{
					HTTPStatus:     202,
					ID:             msgID,
					IdempotencyKey: in.IdempotencyKey,
					Status:         "accepted",
					Sent:           sent,
					Failed:         failed,
					Pending:        pending,
				}, nil, nil
			}
		}
		if res, ready := e.buildResultLocked(existing, peers); ready {
			return res, nil, nil
		}
		waitCh := make(chan NotifyResult, 1)
		existing.waiters = append(existing.waiters, waitCh)
		e.markDirtyLocked(existing)
		return NotifyResult{}, existing, waitCh
	}

	// M6: resolver destinos habilitados de la ruta (token, categoría).
	dests := e.state.Snapshot().DestinationsFor(in.TokenID, in.Category)
	if len(dests) == 0 {
		return reject(422, "no_destinations", "no hay destinos habilitados para este token y categoría")
	}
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
	// M13: comprobar capacidad de mensajes propios.
	if !e.fitsLocked(e.self, true, msgBytes(msg)) {
		return reject(503, "queue_full", "la cola de mensajes está llena")
	}

	var rec *msgRecord
	if exists {
		// M5: archivar el anterior de hace más de 24h y crear el nuevo.
		rec = e.archiveAndReplaceLocked(existing, msg, now)
	} else {
		rec = e.newRecord(msg, now)
		e.addRecordLocked(rec, now)
		e.persistRecordLocked(rec)
	}
	waitCh := make(chan NotifyResult, 1)
	rec.waiters = append(rec.waiters, waitCh)
	return NotifyResult{}, rec, waitCh
}

func (e *Engine) waitForResult(ctx context.Context, rec *msgRecord, waitCh chan NotifyResult) NotifyResult {
	timer := time.NewTimer(e.cfg.notifyWait)
	defer timer.Stop()

	select {
	case res := <-waitCh:
		return res
	case <-timer.C:
	case <-ctx.Done():
		// M10: si el cliente corta la conexión, el envío continúa.
	}

	peers := e.enabledPeerIDs()
	e.mu.Lock()
	defer e.mu.Unlock()
	if i := slices.Index(rec.waiters, waitCh); i >= 0 {
		rec.waiters = slices.Delete(rec.waiters, i, i+1)
		res, _ := e.buildResultLocked(rec, peers)
		e.markDirtyLocked(rec)
		return res
	}
	// Quien sacó waitCh de la lista ya dejó el resultado en él.
	return <-waitCh
}

// RetryMessage vuelve a poner en pendiente los destinos fallidos de un mensaje (L13, M14).
func (e *Engine) RetryMessage(id string) (model.Message, error) {
	var loaded *model.Message
	for {
		out, needContent, err := e.retry(id, loaded)
		if err != nil {
			return model.Message{}, err
		}
		if !needContent {
			e.signalLoop()
			return out, nil
		}
		if loaded != nil || e.store == nil {
			return model.Message{}, ErrNotFound
		}
		// El contenido se lee fuera del candado: SQLite nunca bloquea el motor (S1).
		m, found, err := e.store.GetMessage(id)
		if err != nil {
			return model.Message{}, fmt.Errorf("leer el mensaje a reintentar: %w", err)
		}
		if !found {
			return model.Message{}, ErrNotFound
		}
		loaded = &m
	}
}

// retry aplica L13. Devuelve needContent si el mensaje no está en memoria con su
// contenido y loaded no sirve para completarlo.
func (e *Engine) retry(id string, loaded *model.Message) (out model.Message, needContent bool, err error) {
	now := e.now().UTC()
	nowStr := model.FormatTime(now)

	e.mu.Lock()
	defer e.mu.Unlock()
	rec, ok := e.msgs[id]
	switch {
	case !ok && loaded == nil:
		return model.Message{}, true, nil
	case !ok:
		if !hasDeliveryIn(loaded.Deliveries, model.DeliveryFailed) {
			return model.Message{}, false, ErrNothingToRetry
		}
		rec = e.newRecord(*loaded, now)
		e.addRecordLocked(rec, now)
	case rec.conflict || !hasDeliveryIn(rec.msg.Deliveries, model.DeliveryFailed):
		return model.Message{}, false, ErrNothingToRetry
	case rec.summary:
		if loaded == nil || loaded.BodyHash != rec.msg.BodyHash || loaded.CreatedAt != rec.msg.CreatedAt {
			return model.Message{}, true, nil
		}
		e.restoreContentLocked(rec, *loaded)
	}

	wasOwner := rec.msg.Owner == e.self
	rec.msg.ExpiresAt = model.FormatTime(now.Add(e.cfg.MessageTTL))
	clear(rec.donePending)
	rec.nextDoneAt = time.Time{}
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
	e.setOwnerLocked(rec, e.self, rec.msg.Turn+1, now)
	if !wasOwner {
		e.applyTakeoverNextAtLocked(rec, now)
	}
	e.persistRecordLocked(rec)
	e.markDirtyLocked(rec)
	return rec.msg.Clone(), false, nil
}

// Shutdown realiza el apagado ordenado (L12): rechaza /notify y copias, no empieza
// envíos, espera los que ya están en curso, cede los pendientes y vacía SQLite. Cada
// fase tiene su parte de los 25 segundos, para que un canal o un nodo que no contesta
// no deje sin tiempo a la escritura en disco.
func (e *Engine) Shutdown(ctx context.Context) error {
	start := time.Now()
	left := func(until time.Duration) time.Duration { return until - time.Since(start) }
	ctx, cancelTotal := context.WithTimeout(ctx, shutdownTotal)
	defer cancelTotal()

	unsubscribe := e.beginShutdown()
	if unsubscribe != nil {
		unsubscribe()
	}
	e.signalLoop()

	if !e.waitSends(ctx, e.cfg.ShutdownWait) {
		// El canal no terminó a tiempo: se corta la conexión y el mensaje se cede.
		e.sendCancel()
		e.waitSends(ctx, shutdownCancelGrace)
	}

	// Ceder los mensajes propios pendientes al siguiente nodo que responda.
	if peers := e.circularPeers(e.state.Snapshot(), e.enabledPeerIDs()); len(peers) > 0 {
		if budget := left(shutdownHandoffEnd); budget > 0 {
			hoCtx, hoCancel := context.WithTimeout(ctx, budget)
			e.shutdownHandoff(hoCtx, peers)
			hoCancel()
		}
	}

	e.cancel()
	wgDone := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(wgDone)
	}()
	drain := time.NewTimer(shutdownDrainGrace)
	defer drain.Stop()
	select {
	case <-wgDone:
	case <-drain.C:
		e.logger.Warn("el cierre continúa sin esperar a tareas en segundo plano que no terminan")
	case <-ctx.Done():
	}

	if e.store != nil {
		if err := e.store.Flush(ctx); err != nil {
			return fmt.Errorf("vaciar la escritura al apagar: %w", err)
		}
	}
	return nil
}

// beginShutdown cierra la entrada, responde a quienes esperan y descarta los trabajos
// que no habían empezado.
func (e *Engine) beginShutdown() (unsubscribe func()) {
	peers := e.enabledPeerIDs()
	e.mu.Lock()
	defer e.mu.Unlock()
	e.shuttingDown = true
	unsubscribe, e.unsubscribe = e.unsubscribe, nil
	for _, rec := range e.active {
		e.releaseWaitersLocked(rec, peers)
	}
	for _, p := range e.pools {
		for _, job := range p.queue {
			delete(job.rec.inFlight, job.destID)
		}
		p.queue = nil
	}
	return unsubscribe
}

// waitSends espera a que no quede ningún envío ejecutándose y devuelve si lo logró.
func (e *Engine) waitSends(ctx context.Context, limit time.Duration) bool {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	for {
		e.mu.Lock()
		busy := e.executingCount > 0
		e.mu.Unlock()
		if !busy {
			return true
		}
		select {
		case <-e.execDoneCh:
		case <-timer.C:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

// shutdownHandoff cede en paralelo todos los mensajes propios pendientes.
func (e *Engine) shutdownHandoff(ctx context.Context, peers []string) {
	e.mu.Lock()
	targets := make([]handoffTarget, 0, e.ownedPending)
	for rec := range e.owned {
		if rec.isOwnedPending(e.self) {
			targets = append(targets, handoffTarget{rec: rec, msg: handoffMessage(rec)})
		}
	}
	e.mu.Unlock()
	if len(targets) == 0 {
		return
	}
	dead := &deadPeers{}
	jobs := make(chan handoffTarget, len(targets))
	for _, t := range targets {
		jobs <- t
	}
	close(jobs)
	var wg sync.WaitGroup
	for range min(maxHandoffConcurrency, len(targets)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range jobs {
				if ctx.Err() != nil {
					return
				}
				e.runHandoff(ctx, t, peers, dead, 2*time.Second)
			}
		}()
	}
	wg.Wait()
}

// failoverRankLocked devuelve la posición de este nodo en el orden circular desde el
// dueño (L5), o 0 si no está habilitado para relevarlo.
func (e *Engine) failoverRankLocked(snap *state.Snapshot, owner string) int {
	if e.rankSnap != snap || e.rankCache == nil {
		e.rankSnap = snap
		e.rankCache = make(map[string]int)
	}
	if rank, ok := e.rankCache[owner]; ok {
		return rank
	}
	rank := 0
	for i, nv := range snap.EnabledNodesCircular(owner) {
		if nv.Record.ID == e.self {
			rank = i + 1
			break
		}
	}
	e.rankCache[owner] = rank
	return rank
}

// failoverAtLocked devuelve cuándo le toca a este nodo relevar al dueño (L5).
func (e *Engine) failoverAtLocked(rec *msgRecord, snap *state.Snapshot) (time.Time, bool) {
	rank := e.failoverRankLocked(snap, rec.msg.Owner)
	if rank == 0 {
		return time.Time{}, false
	}
	return rec.lastLeaseAt.Add(time.Duration(rank) * e.cfg.FailoverStep), true
}

func (e *Engine) isLeaseExpiredLocked(rec *msgRecord, snap *state.Snapshot, now time.Time) bool {
	at, ok := e.failoverAtLocked(rec, snap)
	return ok && !now.Before(at)
}

func (e *Engine) loop() {
	defer e.wg.Done()

	immediate := 0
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
		if wait > 0 {
			immediate = 0
		} else if immediate++; immediate <= 3 {
			continue
		} else {
			// Un plazo que sigue vencido tras varias pasadas no debe ocupar el procesador.
			wait = 50 * time.Millisecond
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

func (e *Engine) hasLeaseableLocked(enabled bool, now time.Time) bool {
	for rec := range e.owned {
		if e.isLeaseableLocked(rec, enabled, now) {
			return true
		}
	}
	return false
}

func (e *Engine) isLeaseableLocked(rec *msgRecord, enabled bool, now time.Time) bool {
	if rec.conflict || rec.summary || rec.msg.Owner != e.self {
		return false
	}
	if rec.msg.Status() == model.MessagePending {
		// N16: mientras intenta ceder por estar deshabilitado, no renueva la reserva.
		return enabled || rec.disabledFallback
	}
	return rec.hasPendingDone(now)
}

func (e *Engine) collectLeaseTargetsLocked(enabled bool, now time.Time) []leaseTarget {
	out := make([]leaseTarget, 0, len(e.owned))
	for rec := range e.owned {
		if e.isLeaseableLocked(rec, enabled, now) {
			out = append(out, leaseTarget{
				rec:  rec,
				item: MsgLeaseItem{ID: rec.msg.ID, Turn: rec.msg.Turn},
			})
		}
	}
	return out
}

// stepView es lo que una pasada del bucle ve de la configuración.
type stepView struct {
	now     time.Time
	snap    *state.Snapshot
	enabled bool
	retired bool
	peers   []string // habilitados, sin orden de relevo
}

// step hace una pasada: replanifica los mensajes que cambiaron o cuyo plazo venció y
// devuelve cuándo hace falta la siguiente. No espera a la red ni al disco.
func (e *Engine) step() time.Time {
	e.steps.Add(1)
	v := stepView{
		now:     e.now().UTC(),
		snap:    e.state.Snapshot(),
		enabled: e.isEnabled(),
		retired: e.isRetired(),
		peers:   e.enabledPeerIDs(),
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	// Purgar resúmenes que ya cumplieron 24h desde su creación (M14).
	for len(e.purgeQ) > 0 && !v.now.Before(e.purgeQ[0].purgeAt) {
		it := heap.Pop(&e.purgeQ).(purgeItem)
		if rec, ok := e.msgs[it.id]; ok && rec == it.rec && rec.summary {
			e.uncountRecordLocked(rec)
			delete(e.msgs, it.id)
		}
	}

	e.noticeConfigChangeLocked(v)

	var failovers []*msgRecord
	e.stepSeq++
	for _, rec := range e.takeDueLocked(v.now) {
		if rec.stepSeq == e.stepSeq || !rec.active {
			continue
		}
		rec.stepSeq = e.stepSeq
		wake, failover := e.planRecordLocked(rec, v)
		if failover {
			failovers = append(failovers, rec)
		}
		if rec.active {
			e.setWakeLocked(rec, wake)
		}
	}
	if len(failovers) > 0 {
		e.launchFailoverBatch(failovers, v.peers)
	}

	next := e.planLeasesLocked(v)
	if len(e.wakeQ) > 0 {
		next = earliest(next, e.wakeQ[0].nextWake)
	}
	if len(e.purgeQ) > 0 {
		next = earliest(next, e.purgeQ[0].purgeAt)
	}
	if len(e.active) > 0 {
		// Un cambio de nodos habilitados que no pase por la configuración se nota aquí.
		next = earliest(next, v.now.Add(e.cfg.LeaseInterval))
	}
	return next
}

// earliest devuelve el menor de dos instantes sin contar los que están vacíos.
func earliest(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

// noticeConfigChangeLocked replanifica todo lo activo cuando cambian la configuración
// o los nodos habilitados (E7, L2, L5, N16).
func (e *Engine) noticeConfigChangeLocked(v stepView) {
	peersChanged := !slices.Equal(v.peers, e.lastPeers)
	enabledChanged := !e.hasLastEnabled || e.lastEnabled != v.enabled
	if v.snap == e.lastSnap && !peersChanged && !enabledChanged {
		return
	}
	newPeer := slices.ContainsFunc(v.peers, func(p string) bool { return !slices.Contains(e.lastPeers, p) })
	e.lastSnap = v.snap
	e.lastPeers = slices.Clone(v.peers)
	e.lastEnabled = v.enabled
	e.hasLastEnabled = true
	for _, rec := range e.active {
		if v.enabled || newPeer {
			// N16: hay a quién volver a ofrecérselo, o ya no hace falta cederlo.
			rec.disabledFallback = false
		}
		e.markDirtyLocked(rec)
	}
}

// takeDueLocked saca los registros marcados y los que cumplieron su plazo.
func (e *Engine) takeDueLocked(now time.Time) []*msgRecord {
	due := make([]*msgRecord, 0, len(e.dirtyIDs))
	for id := range e.dirtyIDs {
		delete(e.dirtyIDs, id)
		if rec, ok := e.active[id]; ok {
			rec.dirty = false
			due = append(due, rec)
		}
	}
	for len(e.wakeQ) > 0 && !now.Before(e.wakeQ[0].nextWake) {
		rec := heap.Pop(&e.wakeQ).(*msgRecord)
		rec.nextWake = time.Time{}
		due = append(due, rec)
	}
	return due
}

// planRecordLocked decide qué necesita ahora un mensaje, lo pone en marcha y devuelve
// cuándo hay que volver a mirarlo. Todo lo que quede esperando a una petición o a un
// envío en curso se replanifica cuando ese trabajo termina.
func (e *Engine) planRecordLocked(rec *msgRecord, v stepView) (wake time.Time, failover bool) {
	now := v.now
	e.notifyWaitersLocked(rec)

	// L3: un mensaje en conflicto no se envía, no se reserva y no se releva.
	if rec.conflict {
		return e.tryReleaseLocked(rec, now), false
	}

	// E8: caducidad a las 24h (o desde el último reintento manual). Lo que se está
	// enviando ahora mismo espera a su resultado (L10).
	if rec.msg.Status() == model.MessagePending {
		if e.isMessageExpired(rec.msg, now) {
			if expirePending(&rec.msg, rec.executing, now) {
				e.localStatesChangedLocked(rec, v.peers, now)
			}
		} else if exp, err := model.ParseTime(rec.msg.ExpiresAt); err == nil {
			wake = earliest(wake, exp)
		}
	}

	wake = earliest(wake, e.planDoneLocked(rec, v))

	if rec.msg.Status() != model.MessagePending {
		return earliest(wake, e.tryReleaseLocked(rec, now)), false
	}

	// L5: si es copia, vigilar la reserva del dueño aunque no quede ningún otro nodo.
	if rec.msg.Owner != e.self {
		if e.shuttingDown || !v.enabled || rec.failoverActive {
			return wake, false
		}
		at, ok := e.failoverAtLocked(rec, v.snap)
		if !ok {
			return wake, false
		}
		if now.Before(at) {
			return earliest(wake, at), false
		}
		rec.failoverActive = true
		return wake, true
	}

	if e.shuttingDown {
		return wake, false
	}
	if rec.handoffActive {
		return wake, false
	}

	// N16: un nodo deshabilitado cede sus pendientes; si no hay a quién o ninguno
	// acepta, los termina él. N15: el retirado los termina él directamente.
	if !v.enabled && !rec.disabledFallback {
		if len(v.peers) == 0 || v.retired {
			rec.disabledFallback = true
		} else {
			if !rec.hasAnyInFlight() {
				e.launchHandoffLocked(rec, v, true)
			}
			return wake, false
		}
	}

	wake = earliest(wake, e.planCopiesLocked(rec, v))

	// L6: la cesión espera a que no haya envíos en curso y frena los nuevos.
	if rec.handoffQueued {
		if !rec.hasAnyInFlight() {
			rec.handoffQueued = false
			e.launchHandoffLocked(rec, v, false)
		}
		return wake, false
	}

	return earliest(wake, e.planSendsLocked(rec, v)), false
}

// tryReleaseLocked libera el contenido de un mensaje terminado cuando ya no falta
// nada por hacer con él (M14). Devuelve cuándo volver a comprobar el disco.
func (e *Engine) tryReleaseLocked(rec *msgRecord, now time.Time) time.Time {
	if len(rec.waiters) > 0 || rec.hasAnyInFlight() || rec.hasAnyExecuting() || rec.hasPendingDone(now) {
		return time.Time{}
	}
	if !e.isPersisted(rec.msg.ID) {
		return now.Add(persistCheckInterval)
	}
	e.summarizeAndDeactivateLocked(rec, now)
	return time.Time{}
}

// planDoneLocked reintenta los avisos de resultado que faltan por confirmar (L9).
func (e *Engine) planDoneLocked(rec *msgRecord, v stepView) (wake time.Time) {
	for p, deadline := range rec.donePending {
		// Un nodo retirado o deshabilitado no va a confirmar: no puede retener el
		// contenido en memoria (M14).
		if !v.now.Before(deadline) || !slices.Contains(v.peers, p) {
			delete(rec.donePending, p)
		}
	}
	if len(rec.donePending) == 0 {
		rec.nextDoneAt = time.Time{}
		return time.Time{}
	}
	if !rec.nextDoneAt.IsZero() && v.now.Before(rec.nextDoneAt) {
		return rec.nextDoneAt
	}
	for p := range rec.donePending {
		e.enqueuePeerTaskLocked(p, peerTask{kind: peerTaskDone, rec: rec})
	}
	rec.nextDoneAt = v.now.Add(e.cfg.DoneRetryInterval)
	return rec.nextDoneAt
}

// planCopiesLocked manda la copia a los nodos habilitados que no la confirmaron (L2).
func (e *Engine) planCopiesLocked(rec *msgRecord, v stepView) (wake time.Time) {
	missing := false
	due := rec.nextCopyAt.IsZero() || !v.now.Before(rec.nextCopyAt)
	for _, p := range v.peers {
		if rec.copyPeers[p] {
			continue
		}
		missing = true
		if due {
			e.enqueuePeerTaskLocked(p, peerTask{kind: peerTaskCopy, rec: rec})
		}
	}
	if !missing {
		return time.Time{}
	}
	if due {
		rec.nextCopyAt = v.now.Add(e.cfg.CopyRetryInterval)
	}
	return rec.nextCopyAt
}

// planSendsLocked despacha las entregas a las que les toca (E1, E3, E7).
func (e *Engine) planSendsLocked(rec *msgRecord, v stepView) (wake time.Time) {
	changed := false
	for i := range rec.msg.Deliveries {
		d := &rec.msg.Deliveries[i]
		if d.Status != model.DeliveryPending || rec.inFlight[d.DestinationID] {
			continue
		}
		if dv, ok := v.snap.DestinationByID(d.DestinationID); !ok || !dv.Data.Enabled {
			failMissingDestination(d, v.now)
			changed = true
			continue
		}
		if nextAt, err := model.ParseTime(d.NextAt); err == nil && v.now.Before(nextAt) {
			wake = earliest(wake, nextAt)
			continue
		}
		e.dispatchJobLocked(sendJob{rec: rec, msgID: rec.msg.ID, destID: d.DestinationID, turn: rec.msg.Turn})
	}
	if changed {
		e.localStatesChangedLocked(rec, v.peers, v.now)
	}
	return wake
}

// failMissingDestination aplica E7.
func failMissingDestination(d *model.Delivery, now time.Time) {
	reason := "destino eliminado o deshabilitado"
	d.Status = model.DeliveryFailed
	d.LastError = &reason
	d.UpdatedAt = model.FormatTime(now)
}

// localStatesChangedLocked guarda y comunica un cambio de estados decidido por este
// nodo. Solo el dueño informa a los demás (L9).
func (e *Engine) localStatesChangedLocked(rec *msgRecord, peers []string, now time.Time) {
	e.syncCountersLocked(rec)
	e.persistRecordLocked(rec)
	if rec.msg.Owner == e.self {
		e.markDonePendingLocked(rec, peers, now)
	}
	e.notifyWaitersLocked(rec)
	e.markDirtyLocked(rec)
	e.signalLoop()
}

// planLeasesLocked aplica L4: un solo reloj por nodo de destino y siempre la lista
// completa. Si vence con una petición en curso, la siguiente sale al terminar esta.
func (e *Engine) planLeasesLocked(v stepView) (wake time.Time) {
	if len(v.peers) == 0 || !e.hasLeaseableLocked(v.enabled, v.now) {
		for _, p := range e.peerPools {
			p.nextLeaseAt = time.Time{}
			p.leaseDue = false
		}
		return time.Time{}
	}
	var targets []leaseTarget
	for _, peer := range v.peers {
		p := e.getOrCreatePeerPoolLocked(peer)
		if p.nextLeaseAt.IsZero() {
			p.nextLeaseAt = v.now.Add(e.cfg.LeaseInterval)
		}
		if !v.now.Before(p.nextLeaseAt) {
			p.leaseDue = true
			p.nextLeaseAt = v.now.Add(e.cfg.LeaseInterval)
		}
		if p.leaseDue && !p.leaseActive {
			if targets == nil {
				targets = e.collectLeaseTargetsLocked(v.enabled, v.now)
			}
			p.leaseDue = false
			p.leaseActive = true
			e.launchLease(p, targets)
		}
		wake = earliest(wake, p.nextLeaseAt)
	}
	return wake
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
	rec.disabledFallback = false
	rec.handoffQueued = false
	e.syncCountersLocked(rec)
	e.removeFromActiveLocked(rec)
	e.schedulePurgeLocked(rec, now)
}

func (e *Engine) markDonePendingLocked(rec *msgRecord, peers []string, now time.Time) {
	if rec.conflict || rec.summary || len(peers) == 0 {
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

// dispatchJobLocked encola el trabajo en el pool del destino SIN bloquear jamás el bucle (E1).
func (e *Engine) dispatchJobLocked(job sendJob) {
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
	job.rec.inFlight[job.destID] = true
	pool.queue = append(pool.queue, job)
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

		e.mu.Lock()
		rec := job.rec
		// M5: ignorar trabajos pertenecientes a un mensaje ya archivado/reemplazado.
		if e.msgs[job.msgID] != rec {
			delete(rec.inFlight, job.destID)
			e.mu.Unlock()
			continue
		}
		cancelAndRelease := func() {
			delete(rec.inFlight, job.destID)
			e.markDirtyLocked(rec)
		}

		// N16: si el nodo está deshabilitado pero no hubo par que aceptara (disabledFallback), sí lo envía.
		allowSend := enabled || rec.disabledFallback
		if e.shuttingDown || e.ctx.Err() != nil || !allowSend || rec.conflict || rec.summary ||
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
			failMissingDestination(&rec.msg.Deliveries[idx], now)
			delete(rec.inFlight, job.destID)
			e.localStatesChangedLocked(rec, e.enabledPeerIDs(), now)
			e.mu.Unlock()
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

		attemptCtx, cancel := context.WithTimeout(e.sendCtx, e.cfg.AttemptTimeout)
		err := e.sender.Send(attemptCtx, req)
		cancel()
		e.handleSendResult(job, req.Title, req.Message, err)
	}
}

// handleSendResult anota el resultado de un intento y despierta al bucle.
func (e *Engine) handleSendResult(job sendJob, title, message string, err error) {
	now := e.now().UTC()
	peers := e.enabledPeerIDs()
	outcome, attempts := e.applySendResult(job, title, message, err, peers, now)
	e.signalLoop()
	attrs := []any{"message_id", job.msgID, "destination_id", job.destID, "attempts", attempts}
	switch outcome {
	case sendOK:
		e.logger.Info("mensaje enviado", append(attrs, "status", "sent")...)
	case sendPermanent:
		e.logger.Warn("envío fallido definitivo", append(attrs, "status", "failed")...)
	case sendTemporary:
		e.logger.Info("envío con fallo temporal", append(attrs, "status", "pending")...)
	}
}

type sendOutcome uint8

const (
	sendIgnored sendOutcome = iota
	sendOK
	sendPermanent
	sendTemporary
)

func (e *Engine) applySendResult(job sendJob, title, message string, err error, peers []string, now time.Time) (sendOutcome, int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.executingCount--
	if e.executingCount == 0 {
		select {
		case e.execDoneCh <- struct{}{}:
		default:
		}
	}
	rec := job.rec
	delete(rec.executing, job.destID)
	delete(rec.inFlight, job.destID)

	// M5: el resultado pertenece al registro que se envió, aunque su ID sea ya de otro
	// mensaje. Un éxito tardío se anota en el archivado.
	if rec.archivedID != "" {
		if err != nil || !e.markSentLocked(rec, job, now) {
			return sendIgnored, 0
		}
		if again, ok := e.msgs[rec.archivedID]; ok {
			if e.markSentLocked(again, job, now) {
				e.syncCountersLocked(again)
				e.persistRecordLocked(again)
				e.markDonePendingLocked(again, peers, now)
				e.notifyWaitersLocked(again)
				e.markDirtyLocked(again)
			}
		} else {
			e.persistArchivedLocked(rec)
		}
		return sendIgnored, 0
	}
	if e.msgs[job.msgID] != rec {
		return sendIgnored, 0
	}
	e.markDirtyLocked(rec)
	idx := slices.IndexFunc(rec.msg.Deliveries, func(d model.Delivery) bool { return d.DestinationID == job.destID })
	if idx == -1 {
		return sendIgnored, 0
	}

	if err == nil {
		// L10: un éxito se anota siempre, aunque mientras tanto caducara, se borrara el
		// destino, cambiara el dueño o llegara un fallo.
		if !e.markSentLocked(rec, job, now) {
			return sendIgnored, 0
		}
		delete(rec.consecTemp, job.destID)
		delete(rec.resumes, job.destID)
		e.syncCountersLocked(rec)
		e.persistRecordLocked(rec)
		e.markDonePendingLocked(rec, peers, now)
		e.notifyWaitersLocked(rec)
		return sendOK, rec.msg.Deliveries[idx].Attempts
	}

	d := &rec.msg.Deliveries[idx]
	if d.Status != model.DeliveryPending {
		return sendIgnored, 0
	}
	// L3: con conflicto detectado durante el envío, queda fallido sin reintento.
	if rec.conflict {
		reason := conflictErrorText
		d.Status = model.DeliveryFailed
		d.LastError = &reason
		d.UpdatedAt = model.FormatTime(now)
		e.syncCountersLocked(rec)
		e.persistRecordLocked(rec)
		e.notifyWaitersLocked(rec)
		return sendIgnored, 0
	}
	// L12: un envío cortado por el apagado no cuenta como intento. Tampoco un fallo de
	// un turno que ya no es el de este nodo.
	if e.sendCtx.Err() != nil || rec.msg.Owner != e.self || rec.msg.Turn != job.turn {
		return sendIgnored, 0
	}

	d.Attempts++
	d.UpdatedAt = model.FormatTime(now)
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

	outcome := sendTemporary
	if perm {
		outcome = sendPermanent
		d.Status = model.DeliveryFailed
		delete(rec.consecTemp, job.destID)
		delete(rec.resumes, job.destID)
		e.markDonePendingLocked(rec, peers, now)
	} else {
		d.NextAt = model.FormatTime(now.Add(BackoffForAttempt(d.Attempts, retryAfter)))
		if rec.consecTemp == nil {
			rec.consecTemp = make(map[string]int)
		}
		rec.consecTemp[job.destID]++
		// L6: tras 3 fallos temporales seguidos, ceder al siguiente nodo.
		if rec.consecTemp[job.destID] >= e.cfg.HandoffThreshold && len(peers) > 0 {
			rec.handoffQueued = true
			rec.consecTemp[job.destID] = 0
		}
	}
	e.syncCountersLocked(rec)
	e.persistRecordLocked(rec)
	e.notifyWaitersLocked(rec)
	return outcome, d.Attempts
}

// markSentLocked anota un envío logrado (L10) y devuelve si cambió algo.
func (e *Engine) markSentLocked(rec *msgRecord, job sendJob, now time.Time) bool {
	for i := range rec.msg.Deliveries {
		d := &rec.msg.Deliveries[i]
		if d.DestinationID != job.destID || d.Status == model.DeliverySent {
			continue
		}
		d.Status = model.DeliverySent
		d.Attempts++
		d.LastError = nil
		d.UpdatedAt = model.FormatTime(now)
		d.Turn = max(d.Turn, job.turn)
		if !slices.Contains(d.TriedBy, e.self) {
			d.TriedBy = append(d.TriedBy, e.self)
		}
		return true
	}
	return false
}

func (e *Engine) getOrCreatePeerPoolLocked(target string) *peerPool {
	p, ok := e.peerPools[target]
	if !ok {
		p = &peerPool{
			peerID:   target,
			notifyCh: make(chan struct{}, 1),
			busy:     make(map[peerTask]bool),
		}
		e.peerPools[target] = p
		for i := 0; i < maxPeerConcurrency; i++ {
			e.wg.Add(1)
			go e.peerWorker(p)
		}
	}
	return p
}

// enqueuePeerTaskLocked encola el trabajo salvo que ya haya uno igual en cola o en
// curso para ese registro; al terminar, el registro se replanifica.
func (e *Engine) enqueuePeerTaskLocked(target string, task peerTask) {
	p := e.getOrCreatePeerPoolLocked(target)
	if p.busy[task] {
		return
	}
	p.busy[task] = true
	p.queue = append(p.queue, task)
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
			e.execCopy(p.peerID, task.rec)
		case peerTaskDone:
			e.execDone(p.peerID, task.rec)
		}

		e.mu.Lock()
		delete(p.busy, task)
		e.markDirtyLocked(task.rec)
		e.mu.Unlock()
		e.signalLoop()
	}
}

// execCopy envía msg_put con el mensaje tal como está ahora (L2).
func (e *Engine) execCopy(target string, rec *msgRecord) {
	e.mu.Lock()
	if !rec.inMsgs || !rec.isOwnedPending(e.self) || rec.copyPeers[target] {
		e.mu.Unlock()
		return
	}
	msg := rec.msg.Clone()
	e.mu.Unlock()

	ctx, cancel := context.WithTimeout(e.ctx, peerRequestTimeout)
	resp, err := e.peers.SendMsgPut(ctx, target, MsgPutRequest{Message: msg})
	cancel()

	switch {
	case IsPeerError(err, PeerErrConflict):
		e.conflictFrom(rec)
	case IsPeerError(err, PeerErrStale):
		// L2: quien recibió stale consulta msg_state a ese nodo antes de seguir.
		if e.consultState(target, []string{msg.ID}) {
			e.mu.Lock()
			rec.nextCopyAt = time.Time{}
			e.mu.Unlock()
		}
	case err == nil && resp.Stored:
		e.mu.Lock()
		// L9 / M5: la confirmación solo vale para el registro exacto y el turno que se envió.
		if rec.inMsgs && !rec.conflict && rec.msg.Owner == e.self && rec.msg.Turn == msg.Turn {
			rec.confirmCopy(target)
			e.notifyWaitersLocked(rec)
		}
		e.mu.Unlock()
	}
}

// execDone informa a target de los resultados actuales: con msg_done si tiene la
// copia y con msg_put si no la tiene o si el ID solo no basta para reconocerlo (L9, M5).
func (e *Engine) execDone(target string, rec *msgRecord) {
	now := e.now().UTC()
	e.mu.Lock()
	if _, wanted := rec.donePending[target]; !wanted || !rec.inMsgs || rec.summary || rec.conflict {
		e.mu.Unlock()
		return
	}
	sent := currentDeliveries(&rec.msg)
	superseded := e.mayBeSuperseded(&rec.msg, now)
	// Un msg_put presenta todos sus estados como del turno actual: solo vale si lo son.
	whole := statesCurrent(&rec.msg)
	asPut := whole && (superseded || !rec.copyPeers[target])
	if countTerminal(sent) == 0 || (superseded && !whole) {
		delete(rec.donePending, target)
		e.mu.Unlock()
		return
	}
	msg := rec.msg.Clone()
	e.mu.Unlock()

	ctx, cancel := context.WithTimeout(e.ctx, peerRequestTimeout)
	defer cancel()
	stored := false
	if asPut {
		resp, err := e.peers.SendMsgPut(ctx, target, MsgPutRequest{Message: msg})
		switch {
		case IsPeerError(err, PeerErrConflict):
			e.conflictFrom(rec)
			return
		case IsPeerError(err, PeerErrStale):
			// El receptor anotó los estados finales aunque su turno gane (L10); falta
			// saber los suyos.
			e.consultState(target, []string{msg.ID})
		case err != nil || !resp.Stored:
			return
		default:
			stored = true
		}
	} else if _, err := e.peers.SendMsgDone(ctx, target, MsgDoneRequest{ID: msg.ID, Turn: msg.Turn, Deliveries: sent}); err != nil {
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if !rec.inMsgs || rec.summary || rec.msg.Turn != msg.Turn {
		return
	}
	if stored && rec.msg.Owner == e.self {
		rec.confirmCopy(target)
	}
	// L9: una confirmación solo vale para el turno y los estados que se enviaron.
	if sameDeliveries(currentDeliveries(&rec.msg), sent) {
		delete(rec.donePending, target)
	} else {
		rec.nextDoneAt = time.Time{}
	}
}

// conflictFrom aplica L3 en quien recibe conflict.
func (e *Engine) conflictFrom(rec *msgRecord) {
	now := e.now().UTC()
	e.mu.Lock()
	defer e.mu.Unlock()
	if rec.inMsgs {
		e.markConflictLocked(rec, now)
	}
}

// consultState pregunta msg_state a un nodo y devuelve si aportó algo nuevo.
func (e *Engine) consultState(target string, ids []string) bool {
	ctx, cancel := context.WithTimeout(e.ctx, e.cfg.FailoverStateTimeout)
	defer cancel()
	return len(e.syncStatesFromPeers(ctx, []string{target}, ids)) > 0
}

// launchLease envía a un nodo la lista completa de mensajes que este sigue enviando (L4).
func (e *Engine) launchLease(p *peerPool, targets []leaseTarget) {
	items := make([]MsgLeaseItem, len(targets))
	for i, t := range targets {
		items[i] = t.item
	}
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ctx, cancel := context.WithTimeout(e.ctx, peerRequestTimeout)
		resp, err := e.peers.SendMsgLease(ctx, p.peerID, MsgLeaseRequest{Items: items})
		cancel()

		e.mu.Lock()
		p.leaseActive = false
		var ask []string
		if err == nil {
			ask = e.applyLeaseResponseLocked(p.peerID, targets, resp)
		}
		e.mu.Unlock()
		e.signalLoop()
		if len(ask) > 0 {
			// L4: lo cedido puede haber terminado ya en el otro nodo.
			e.consultState(p.peerID, ask)
			e.signalLoop()
		}
	}()
}

// applyLeaseResponseLocked vuelve a copiar lo que el nodo no conoce y cede lo que tiene
// con un turno mayor. Devuelve los ID cuyo estado hay que consultar.
func (e *Engine) applyLeaseResponseLocked(peer string, targets []leaseTarget, resp MsgLeaseResponse) (ask []string) {
	now := e.now().UTC()
	byID := make(map[string]leaseTarget, len(targets))
	for _, t := range targets {
		byID[t.item.ID] = t
	}
	recopy := func(rec *msgRecord) {
		delete(rec.copyPeers, peer)
		rec.nextCopyAt = time.Time{}
		e.markDirtyLocked(rec)
	}
	for _, id := range resp.Unknown {
		t, ok := byID[id]
		if ok && e.msgs[id] == t.rec && !t.rec.summary && t.rec.msg.Owner == e.self && t.rec.msg.Turn == t.item.Turn {
			recopy(t.rec)
		}
	}
	for _, st := range resp.Stale {
		t, ok := byID[st.ID]
		if !ok || e.msgs[st.ID] != t.rec || t.rec.conflict {
			continue
		}
		rec := t.rec
		if e.mayBeSuperseded(&rec.msg, now) {
			// M5: puede hablar de otro mensaje con el mismo ID; el msg_put lo aclara.
			recopy(rec)
			continue
		}
		ask = append(ask, st.ID)
		// Un turno mayor propio que este nodo no recuerda se resuelve al leer el estado.
		if st.Owner != e.self && incomingOwnershipWins(st.Turn, st.Owner, rec.msg.Turn, rec.msg.Owner) {
			e.setOwnerLocked(rec, st.Owner, st.Turn, now)
			if st.Owner == peer {
				rec.confirmCopy(peer)
			}
			e.persistRecordLocked(rec)
			e.markDirtyLocked(rec)
		}
	}
	return ask
}

// launchFailoverBatch consulta de una vez msg_state por todas las copias cuya reserva
// venció y releva las que siguen sin dueño vivo (L5). Si no queda ningún otro nodo
// habilitado al que preguntar, releva igual.
func (e *Engine) launchFailoverBatch(recs []*msgRecord, peers []string) {
	ids := make([]string, len(recs))
	for i, rec := range recs {
		ids[i] = rec.msg.ID
	}
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		if len(peers) > 0 {
			ctx, cancel := context.WithTimeout(e.ctx, e.cfg.FailoverStateTimeout)
			e.syncStatesFromPeers(ctx, peers, ids)
			cancel()
		}
		now := e.now().UTC()
		snap := e.state.Snapshot()
		enabled := e.isEnabled()

		e.mu.Lock()
		for _, rec := range recs {
			rec.failoverActive = false
			if rec.inMsgs && !e.shuttingDown && enabled && rec.isCopyPending(e.self) && e.isLeaseExpiredLocked(rec, snap, now) {
				e.takeOwnershipLocked(rec, now)
			}
			e.markDirtyLocked(rec)
		}
		e.mu.Unlock()
		e.signalLoop()
	}()
}

// handoffMessage prepara el mensaje que se ofrece en una cesión (L6): turno + 1 y el
// estado de cada destino.
func handoffMessage(rec *msgRecord) model.Message {
	m := rec.msg.Clone()
	m.Turn++
	stampDeliveryTurns(&m)
	return m
}

// deadPeers recuerda durante unos segundos qué nodos no contestaron, para que ceder
// miles de mensajes no espere miles de veces al mismo nodo caído.
type deadPeers struct {
	mu    sync.Mutex
	until map[string]time.Time
}

func (d *deadPeers) isDead(peer string, now time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return now.Before(d.until[peer])
}

func (d *deadPeers) mark(peer string, now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.until == nil {
		d.until = make(map[string]time.Time)
	}
	d.until[peer] = now.Add(deadPeerMemory)
}

func (e *Engine) launchHandoffLocked(rec *msgRecord, v stepView, forDisabled bool) {
	rec.handoffActive = true
	t := handoffTarget{rec: rec, msg: handoffMessage(rec), forDisabled: forDisabled}
	peers := e.circularPeers(v.snap, v.peers)
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		select {
		case e.handoffSem <- struct{}{}:
			e.runHandoff(e.ctx, t, peers, &e.handoffDead, peerRequestTimeout)
			<-e.handoffSem
		case <-e.ctx.Done():
		}
		e.mu.Lock()
		rec.handoffActive = false
		e.markDirtyLocked(rec)
		e.mu.Unlock()
		e.signalLoop()
	}()
}

// runHandoff ofrece el mensaje a los nodos en orden hasta que uno lo acepte (L6, L12,
// N16). Si ninguno lo acepta, este nodo sigue siendo el dueño.
func (e *Engine) runHandoff(ctx context.Context, t handoffTarget, peers []string, dead *deadPeers, timeout time.Duration) {
	acceptedBy := ""
	for _, peer := range peers {
		if ctx.Err() != nil {
			break
		}
		if dead.isDead(peer, e.now()) {
			continue
		}
		candidate := t.msg.Clone()
		candidate.Owner = peer
		reqCtx, cancel := context.WithTimeout(ctx, timeout)
		resp, err := e.peers.SendMsgPut(reqCtx, peer, MsgPutRequest{Message: candidate})
		cancel()
		if err == nil && resp.Stored {
			acceptedBy = peer
			break
		}
		if IsPeerError(err, PeerErrStale) {
			// L2: otro nodo sabe más; si resulta que ya es de otro, no hay nada que ceder.
			stateCtx, cancelState := context.WithTimeout(ctx, e.cfg.FailoverStateTimeout)
			e.syncStatesFromPeers(stateCtx, []string{peer}, []string{candidate.ID})
			cancelState()
			if !e.stillOffered(t) {
				break
			}
			continue
		}
		var pe *PeerError
		if err != nil && !errors.As(err, &pe) {
			dead.mark(peer, e.now())
		}
	}
	e.finishHandoff(t, acceptedBy)
}

// stillOffered informa si el mensaje sigue siendo de este nodo y con el mismo turno.
func (e *Engine) stillOffered(t handoffTarget) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return t.rec.inMsgs && t.rec.isOwnedPending(e.self) && t.rec.msg.Turn == t.msg.Turn-1
}

func (e *Engine) finishHandoff(t handoffTarget, acceptedBy string) {
	now := e.now().UTC()
	e.mu.Lock()
	defer e.mu.Unlock()
	rec := t.rec
	if !rec.inMsgs || rec.conflict {
		return
	}
	if rec.msg.Owner == e.self && rec.msg.Turn >= t.msg.Turn {
		if rec.msg.Turn == t.msg.Turn {
			// L13: hubo un reintento manual durante la cesión. Quien la recibió pudo quedarse
			// con este mismo turno y los estados viejos: el reintento necesita uno mayor.
			e.setOwnerLocked(rec, e.self, t.msg.Turn+1, now)
			e.persistRecordLocked(rec)
		}
		return
	}
	switch {
	case acceptedBy != "" && incomingOwnershipWins(t.msg.Turn, acceptedBy, rec.msg.Turn, rec.msg.Owner):
		// Lo que terminó mientras se cedía no iba en el mensaje entregado: sigue apuntado
		// en donePending (L9).
		e.setOwnerLocked(rec, acceptedBy, t.msg.Turn, now)
		stampDeliveryTurns(&rec.msg)
		rec.confirmCopy(acceptedBy)
		e.persistRecordLocked(rec)
	case t.forDisabled && acceptedBy == "" && rec.msg.Owner == e.self:
		rec.disabledFallback = true
	}
}
