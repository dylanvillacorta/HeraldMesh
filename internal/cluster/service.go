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
	nodeID    string
	secret    []byte
	expiresAt time.Time
}

type activeRotation struct {
	epoch       uint64
	rotatedBy   string
	newKey      []byte
	removedNode string
	pending     map[string]bool
	failed      map[string]bool
	cancel      context.CancelFunc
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
	requestTimeout      time.Duration
	notifyTimeout       time.Duration
	queueStatusFn       func() QueueStatus
	disableAutoPush     bool

	replay *replayCache

	msgHandler atomic.Pointer[MessageHandler]
	applying   atomic.Int32

	mu             sync.RWMutex
	privKey        []byte
	peers          map[string]*peerState
	inviteSecrets  map[string]inviteSecretEntry // joinKeyID -> secreto en memoria (N3, N4)
	rotation       *activeRotation
	removed        bool
	historyDays    int
	lastPersistErr string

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
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{}
	}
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
		requestTimeout:      reqTimeout,
		notifyTimeout:       notifyTimeout,
		queueStatusFn:       opts.QueueStatusFn,
		disableAutoPush:     opts.DisableAutoPush,
		replay:              newReplayCache(ReplayTTL),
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
func (c *Cluster) RecoverIfNeeded() error {
	if c.store == nil || c.store.IsReadOnly() {
		return nil
	}
	needs, err := c.store.NeedsReencrypt()
	if err != nil {
		return fmt.Errorf("comprobar recifrado pendiente: %w", err)
	}
	if needs {
		if _, err := c.store.ReencryptAll(); err != nil {
			return fmt.Errorf("completar recifrado pendiente: %w", err)
		}
	}
	if c.kr.HasPrevious() {
		c.kr.ClearPrevious()
		if c.keyPath != "" {
			if err := c.kr.SaveFile(c.keyPath); err != nil {
				return fmt.Errorf("guardar cluster.key sin clave anterior: %w", err)
			}
		}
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
			// Evitar reenviar cambios aplicados por ApplyRemote.
			if c.applying.Load() > 0 {
				return
			}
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

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.digestLoop()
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

func (c *Cluster) applyRemoteRecords(records []model.Record) (accepted []model.Record, localWinners []model.Record, persistErr error) {
	if len(records) == 0 {
		return nil, nil, nil
	}
	c.applying.Add(1)
	accepted, localWinners, _, persistErr = c.state.ApplyRemote(records)
	c.applying.Add(-1)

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
