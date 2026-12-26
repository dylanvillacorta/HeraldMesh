package cluster

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// Options configura la creación de una instancia de Cluster.
type Options struct {
	NodeID              string
	Keyring             *keyring.Keyring
	KeyPath             string
	PrivateKey          []byte
	State               *state.State
	Store               *store.Store
	HTTPClient          *http.Client
	Logger              *slog.Logger
	Now                 func() time.Time
	StartedAt           time.Time
	MsgHandler          MessageHandler
	DigestInterval      time.Duration
	RotateRetryInterval time.Duration
	RotateMaxDuration   time.Duration
	PreviousKeyTTL      time.Duration
	RequestTimeout      time.Duration
	NotifyTimeout       time.Duration
	QueueStatusFn       func() QueueStatus
	DisableAutoPush     bool
}

type peerState struct {
	status         string
	lastOKAt       time.Time
	hasLastOK      bool
	lastError      string
	clockSkewMs    int64
	configInSync   bool
	rejoinRequired bool
}

type inviteSecretEntry struct {
	nodeID     string
	secretHash string
	secret     []byte
	expiresAt  time.Time
}

type peerKeyInfo struct {
	keyID string
	key   []byte
}

type activeRotation struct {
	epoch       uint64
	rotatedBy   string
	newKey      []byte
	removedNode string
	pending     map[string]bool
	failed      map[string]bool
	peerKeys    map[string]peerKeyInfo
	rerotating  bool
	cancel      context.CancelFunc
}

// NewHTTPClient construye un cliente HTTP para /sync que no sigue redirecciones
// y mantiene conexiones reutilizables suficientes por nodo (C10).
func NewHTTPClient() *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 100
	tr.MaxIdleConnsPerHost = 16
	return &http.Client{
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func withNoRedirects(client *http.Client) *http.Client {
	if client == nil {
		return NewHTTPClient()
	}
	if client.CheckRedirect != nil {
		return client
	}
	cp := *client
	cp.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &cp
}

// Cluster implementa el protocolo /sync, la sincronización de configuración,
// invitaciones, unión, readmisión, retiro y rotación de clave (C4-C10, N1-N17).
type Cluster struct {
	nodeID              string
	kr                  *keyring.Keyring
	keyPath             string
	state               *state.State
	store               *store.Store
	httpClient          *http.Client
	logger              *slog.Logger
	now                 func() time.Time
	startedAt           time.Time
	digestInterval      time.Duration
	rotateRetryInterval time.Duration
	rotateMaxDuration   time.Duration
	previousKeyTTL      time.Duration
	requestTimeout      time.Duration
	notifyTimeout       time.Duration
	queueStatusFn       func() QueueStatus
	disableAutoPush     bool

	replay       *replayCache
	largeBodySem chan struct{}

	msgHandler atomic.Pointer[MessageHandler]

	// rotMu serializa operaciones de rotación, retiro, adopción y readmisión (N12).
	rotMu sync.Mutex

	mu               sync.RWMutex
	privKey          []byte
	peers            map[string]*peerState
	inviteSecrets    map[string]inviteSecretEntry // joinKeyID -> secreto en memoria (N3, N4)
	rotation         *activeRotation
	removed          bool
	historyDays      int
	lastPersistErr   string
	pendingKeySave   bool
	keyPersistErr    string
	pendingReencrypt bool
	reencryptErr     string
	lastKeyErrLogAt  time.Time

	lifecycleMu sync.Mutex
	ctx         context.Context
	cancel      context.CancelFunc
	unsubState  func()
	wg          sync.WaitGroup
	started     bool
}

// New crea un Cluster listo para atender /sync y sincronizar con los pares.
func New(opts Options) (*Cluster, error) {
	if opts.NodeID == "" {
		return nil, fmt.Errorf("falta NodeID para el clúster")
	}
	if opts.Keyring == nil {
		return nil, fmt.Errorf("falta Keyring para el clúster")
	}
	if opts.State == nil {
		return nil, fmt.Errorf("falta State para el clúster")
	}
	if len(opts.PrivateKey) != 32 {
		return nil, fmt.Errorf("clave privada X25519 inválida: se esperaban 32 bytes")
	}

	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	startedAt := opts.StartedAt
	if startedAt.IsZero() {
		startedAt = nowFn().UTC()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	httpClient := withNoRedirects(opts.HTTPClient)
	digestInterval := opts.DigestInterval
	if digestInterval <= 0 {
		digestInterval = DefaultDigestInterval
	}
	rotateRetry := opts.RotateRetryInterval
	if rotateRetry <= 0 {
		rotateRetry = DefaultRotateRetryInterval
	}
	rotateMax := opts.RotateMaxDuration
	if rotateMax <= 0 {
		rotateMax = DefaultRotateMaxDuration
	}
	previousKeyTTL := opts.PreviousKeyTTL
	if previousKeyTTL <= 0 {
		previousKeyTTL = DefaultPreviousKeyTTL
	}
	reqTimeout := opts.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = DefaultTimeout
	}
	notifyTimeout := opts.NotifyTimeout
	if notifyTimeout <= 0 {
		notifyTimeout = DefaultNotifyTimeout
	}

	historyDays := model.DefaultHistoryDays
	if opts.Store != nil {
		if ls, ok, err := opts.Store.LoadLocal(); err == nil && ok && ls.HistoryDays > 0 {
			historyDays = ls.HistoryDays
		}
		// N3: el secreto de las invitaciones vive solo en memoria; al reiniciar se borran las sin usar.
		if !opts.Store.IsReadOnly() {
			if err := opts.Store.DeleteUnusedInvites(); err != nil {
				logger.Warn("no se pudieron limpiar las invitaciones sin usar al arrancar", "error", err.Error())
			}
		}
	}

	// N15: detectar al arrancar si el nodo propio figura como borrado.
	removed := false
	if rec, ok := opts.State.Snapshot().Record(model.KindNode, opts.NodeID); ok && rec.Deleted {
		removed = true
	}

	c := &Cluster{
		nodeID:              opts.NodeID,
		kr:                  opts.Keyring,
		keyPath:             opts.KeyPath,
		state:               opts.State,
		store:               opts.Store,
		httpClient:          httpClient,
		logger:              logger,
		now:                 nowFn,
		startedAt:           startedAt.UTC(),
		digestInterval:      digestInterval,
		rotateRetryInterval: rotateRetry,
		rotateMaxDuration:   rotateMax,
		previousKeyTTL:      previousKeyTTL,
		requestTimeout:      reqTimeout,
		notifyTimeout:       notifyTimeout,
		queueStatusFn:       opts.QueueStatusFn,
		disableAutoPush:     opts.DisableAutoPush,
		replay:              newReplayCache(ReplayTTL),
		largeBodySem:        make(chan struct{}, MaxConcurrentLargeBodies),
		privKey:             append([]byte(nil), opts.PrivateKey...),
		peers:               make(map[string]*peerState),
		inviteSecrets:       make(map[string]inviteSecretEntry),
		removed:             removed,
		historyDays:         historyDays,
	}
	if opts.MsgHandler != nil {
		h := opts.MsgHandler
		c.msgHandler.Store(&h)
	}
	return c, nil
}

// NodeID devuelve el ID del nodo local.
func (c *Cluster) NodeID() string {
	return c.nodeID
}

// SetMessageHandler instala o reemplaza el manejador de operaciones msg_*.
func (c *Cluster) SetMessageHandler(h MessageHandler) {
	if h == nil {
		c.msgHandler.Store(nil)
		return
	}
	c.msgHandler.Store(&h)
}

func (c *Cluster) getMessageHandler() MessageHandler {
	p := c.msgHandler.Load()
	if p == nil {
		return nil
	}
	return *p
}

// RecoverIfNeeded completa un recifrado pendiente tras un corte durante key_rotate (N14).
// La clave anterior se conserva durante previousKeyTTL (3 min) desde su adopción y solo
// se borra si ya no queda nada cifrado con ella.
func (c *Cluster) RecoverIfNeeded() error {
	c.rotMu.Lock()
	defer c.rotMu.Unlock()

	if c.store != nil && !c.store.IsReadOnly() {
		needs, err := c.store.NeedsReencrypt()
		if err != nil {
			c.mu.Lock()
			c.pendingReencrypt = true
			c.reencryptErr = err.Error()
			c.mu.Unlock()
			return fmt.Errorf("comprobar recifrado pendiente: %w", err)
		}
		if needs {
			if _, err := c.store.ReencryptAll(); err != nil {
				c.mu.Lock()
				c.pendingReencrypt = true
				c.reencryptErr = err.Error()
				c.mu.Unlock()
				return fmt.Errorf("completar recifrado pendiente: %w", err)
			}
		}
		c.mu.Lock()
		c.pendingReencrypt = false
		c.reencryptErr = ""
		c.mu.Unlock()
	}

	if c.kr.HasPrevious() {
		if c.kr.PreviousAdoptedAt().IsZero() {
			c.kr.SetPreviousAdoptedAt(c.now().UTC())
			if c.keyPath != "" {
				if err := c.kr.SaveFile(c.keyPath); err != nil {
					c.mu.Lock()
					c.pendingKeySave = true
					c.keyPersistErr = err.Error()
					c.mu.Unlock()
					return fmt.Errorf("guardar fecha de clave anterior: %w", err)
				}
			}
		}
		c.maybeClearPreviousKeyLocked()
	}
	return nil
}

// Start arranca la sincronización periódica de config_digest y el envío de config_push al editar.
func (c *Cluster) Start(parentCtx context.Context) {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.started {
		return
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	c.ctx, c.cancel = context.WithCancel(parentCtx)
	c.started = true

	if !c.disableAutoPush {
		c.unsubState = c.state.Subscribe(func(changed []model.Record) {
			local := make([]model.Record, 0, len(changed))
			for _, r := range changed {
				if r.NodeID == c.nodeID {
					local = append(local, r)
				}
			}
			if len(local) == 0 {
				return
			}
			// Si hay un borrado del nodo propio detectado, reflejar N15.
			for _, r := range local {
				if r.Kind == model.KindNode && r.ID == c.nodeID && r.Deleted {
					c.mu.Lock()
					c.removed = true
					c.mu.Unlock()
				}
			}
			c.wg.Add(1)
			go func() {
				defer c.wg.Done()
				c.PushRecords(c.ctx, local)
			}()
		})
	}

	c.wg.Add(2)
	go func() {
		defer c.wg.Done()
		c.digestLoop()
	}()
	go func() {
		defer c.wg.Done()
		c.maintenanceLoop()
	}()
}

// Stop detiene las tareas en segundo plano del clúster.
func (c *Cluster) Stop() {
	c.lifecycleMu.Lock()
	if !c.started {
		c.lifecycleMu.Unlock()
		return
	}
	c.started = false
	cancel := c.cancel
	unsub := c.unsubState
	c.unsubState = nil
	c.mu.Lock()
	if c.rotation != nil && c.rotation.cancel != nil {
		c.rotation.cancel()
	}
	c.mu.Unlock()
	c.lifecycleMu.Unlock()

	if unsub != nil {
		unsub()
	}
	if cancel != nil {
		cancel()
	}
	c.wg.Wait()
}

func (c *Cluster) digestLoop() {
	// Al arrancar se envía config_digest de inmediato (especificacion.md 5, N6).
	c.SyncDigestAll(c.ctx)

	ticker := time.NewTicker(c.digestInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			c.SyncDigestAll(c.ctx)
		}
	}
}

func (c *Cluster) maintenanceLoop() {
	ticker := time.NewTicker(c.rotateRetryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			c.runMaintenanceTick()
		}
	}
}

func (c *Cluster) runMaintenanceTick() {
	c.rotMu.Lock()
	defer c.rotMu.Unlock()

	c.mu.RLock()
	needKeySave := c.pendingKeySave
	needReenc := c.pendingReencrypt
	c.mu.RUnlock()

	if needKeySave && c.keyPath != "" {
		if err := c.kr.SaveFile(c.keyPath); err != nil {
			c.recordKeyPersistErr(err)
		} else {
			c.mu.Lock()
			c.pendingKeySave = false
			c.keyPersistErr = ""
			c.mu.Unlock()
		}
	}

	if needReenc {
		c.tryReencrypt()
	}

	c.maybeClearPreviousKeyLocked()
}

func (c *Cluster) recordKeyPersistErr(err error) {
	now := c.now().UTC()
	shouldLog := false
	c.mu.Lock()
	c.pendingKeySave = true
	c.keyPersistErr = err.Error()
	if c.lastKeyErrLogAt.IsZero() || now.Sub(c.lastKeyErrLogAt) >= time.Minute {
		c.lastKeyErrLogAt = now
		shouldLog = true
	}
	c.mu.Unlock()
	if shouldLog {
		c.logger.Error("no se pudo persistir cluster.key; se reintentará", "error", err.Error())
	}
}

func (c *Cluster) applyRemoteRecords(records []model.Record) (accepted []model.Record, localWinners []model.Record, persistErr error) {
	if len(records) == 0 {
		return nil, nil, nil
	}
	accepted, localWinners, _, persistErr = c.state.ApplyRemote(records)

	for _, r := range accepted {
		if r.Kind == model.KindNode && r.ID == c.nodeID {
			c.mu.Lock()
			c.removed = r.Deleted
			c.mu.Unlock()
		}
	}
	if persistErr != nil {
		c.mu.Lock()
		c.lastPersistErr = persistErr.Error()
		c.mu.Unlock()
	}
	return accepted, localWinners, persistErr
}

func (c *Cluster) isPeerRotationPending(nodeID string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.rotation != nil && c.rotation.pending[nodeID]
}

func (c *Cluster) clearPeerRejoinIfConfirmed(nodeID string) {
	c.mu.Lock()
	ps := c.peerLocked(nodeID)
	ps.rejoinRequired = false
	if c.rotation != nil {
		delete(c.rotation.failed, nodeID)
		delete(c.rotation.pending, nodeID)
		if !c.rotation.rerotating && len(c.rotation.pending) == 0 && len(c.rotation.failed) == 0 {
			c.rotation = nil
		}
	}
	c.mu.Unlock()
}

func (c *Cluster) isStarted() bool {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	return c.started
}

func (c *Cluster) peerLocked(nodeID string) *peerState {
	ps, ok := c.peers[nodeID]
	if !ok {
		ps = &peerState{status: "unknown"}
		c.peers[nodeID] = ps
	}
	return ps
}

func (c *Cluster) activePeers() []state.NodeView {
	nodes := c.state.Snapshot().Nodes()
	out := make([]state.NodeView, 0, len(nodes))
	for _, nv := range nodes {
		if nv.Record.ID == c.nodeID {
			continue
		}
		if nv.Data.URL == nil || *nv.Data.URL == "" {
			continue
		}
		out = append(out, nv)
	}
	return out
}

func (c *Cluster) recordClockSkew(nodeID, dateHeader string, now time.Time) {
	if dateHeader == "" {
		return
	}
	remoteTime, err := http.ParseTime(dateHeader)
	if err != nil {
		return
	}
	c.recordClockSkewTime(nodeID, remoteTime, now)
}

func (c *Cluster) recordClockSkewTime(nodeID string, remoteTime, now time.Time) {
	skew := remoteTime.Sub(now).Milliseconds()
	c.mu.Lock()
	c.peerLocked(nodeID).clockSkewMs = skew
	c.mu.Unlock()
}

func (c *Cluster) baseCtx() context.Context {
	c.lifecycleMu.Lock()
	ctx := c.ctx
	c.lifecycleMu.Unlock()
	if ctx != nil {
		return ctx
	}
	return context.Background()
}
