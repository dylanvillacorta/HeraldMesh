package app

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/adminapi"
	"github.com/dylanvillacorta/heraldmesh/internal/cluster"
	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/publicapi"
	"github.com/dylanvillacorta/heraldmesh/internal/setup"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// stopBudgets reparte el tiempo del apagado entre sus partes.
type stopBudgets struct{ engine, cluster, store, servers time.Duration }

// defaultStopBudgets suma los 25 segundos de L12. El motor usa hasta 10 s para los envíos en curso y
// otros 10 s para ceder los pendientes.
var defaultStopBudgets = stopBudgets{
	engine: 21 * time.Second, cluster: time.Second, store: 2 * time.Second, servers: time.Second,
}

// node es un nodo configurado y en marcha.
type node struct {
	logger  *slog.Logger
	engine  *delivery.Engine
	cluster *cluster.Cluster
	store   *store.Store
	purge   *purger

	admin  *adminapi.Runtime
	public *publicapi.Runtime

	// syncClosed corta /sync cuando ya no hay clúster ni almacenamiento que lo atiendan.
	syncClosed atomic.Bool
}

// loadConfigured abre los datos de un nodo ya configurado y deja su clúster en marcha. Los errores
// explican al operador qué hacer (S4, S7).
func (a *App) loadConfigured() (setup.ConfiguredNode, error) {
	var none setup.ConfiguredNode

	keyPath := filepath.Join(a.opts.DataDir, keyring.FileName)
	kr, err := keyring.LoadFile(keyPath)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return none, fmt.Errorf("falta %s y este nodo ya está configurado. %s", keyPath, restoreKeyHelp)
	case errors.Is(err, keyring.ErrInvalidKeyFile):
		return none, fmt.Errorf("%s está dañado (%w). %s", keyPath, err, restoreKeyHelp)
	case err != nil:
		return none, fmt.Errorf("leer %s: %w", keyPath, err)
	}

	st, err := store.Open(store.Options{
		Path:     filepath.Join(a.opts.DataDir, store.DBFileName),
		Keyring:  kr,
		Logger:   a.logger,
		Now:      a.now,
		ReadOnly: a.mustOpenReadOnly(),
	})
	if errors.Is(err, store.ErrFutureSchema) {
		return none, fmt.Errorf("%w. Arranque esta carpeta de datos con la versión de HeraldMesh que la creó o con una posterior", err)
	}
	if err != nil {
		return none, fmt.Errorf("abrir la base de datos: %w", err)
	}
	opened := false
	defer func() {
		if !opened {
			_ = st.Close()
		}
	}()

	local, found, err := st.LoadLocal()
	if err != nil {
		return none, err
	}
	if !found {
		return none, fmt.Errorf("la base de datos de %s no contiene la identidad del nodo. Restaure una copia completa de la carpeta de datos, o aparte esa base para configurar el nodo desde cero", a.opts.DataDir)
	}
	privateKey, err := kr.Decrypt("local", local.PrivateKeyEnc)
	if err != nil {
		return none, fmt.Errorf("%s no abre los datos del nodo %s. %s", keyPath, local.NodeID, restoreKeyHelp)
	}
	records, err := st.LoadRecords()
	if errors.Is(err, store.ErrInconsistentData) {
		return none, fmt.Errorf("%w. %s", err, restoreKeyHelp)
	}
	if err != nil {
		return none, fmt.Errorf("cargar la configuración: %w", err)
	}
	if st.IsReadOnly() {
		a.logger.Warn("no se puede escribir en la carpeta de datos: el nodo arranca en modo degradado y no admite cambios de configuración", "node_id", local.NodeID)
	}

	cfg := state.New(local.NodeID, st, records, a.now)
	cl, err := cluster.New(cluster.Options{
		NodeID:     local.NodeID,
		Keyring:    kr,
		KeyPath:    keyPath,
		PrivateKey: privateKey,
		State:      cfg,
		Store:      st,
		HTTPClient: a.httpClient,
		Logger:     a.logger,
		Now:        a.now,
	})
	if err != nil {
		return none, fmt.Errorf("preparar el clúster: %w", err)
	}
	// N14: un corte durante el recifrado se completa antes de leer los mensajes pendientes. Si el disco
	// falla ahora, el clúster lo reintenta y conserva la clave anterior, así que no impide arrancar.
	if err := cl.RecoverIfNeeded(); err != nil {
		a.logger.Warn("no se pudo completar el recifrado pendiente; se reintentará", "error", err.Error())
	}

	opened = true
	return setup.ConfiguredNode{
		NodeID: local.NodeID, Keyring: kr, Store: st, State: cfg, Cluster: cl, PrivateKey: privateKey,
	}, nil
}

const restoreKeyHelp = "Detenga el nodo, copie en esa ruta el cluster.key vigente de otro nodo del clúster, o la copia descargada al crearlo (heraldmesh-<nodo>-cluster.key) si la clave no ha cambiado desde entonces, y vuelva a arrancar"

// mount completa un nodo cuya configuración ya está cargada. Vuelve cuando el motor tiene en memoria
// los pendientes y las claves de las últimas 24 horas (L11): antes no se puede atender /notify ni
// /sync, porque se aceptaría como nuevo un mensaje repetido.
func (a *App) mount(cn setup.ConfiguredNode) (*node, error) {
	operational := func() bool { return !a.closing.Load() && cn.Cluster.IsOperational() }

	opts := a.opts.Delivery
	opts.SelfNodeID = cn.NodeID
	opts.State = cn.State
	opts.Store = cn.Store
	opts.Peers = &peers{self: cn.NodeID, state: cn.State, cluster: cn.Cluster}
	opts.Sender = a.sender
	opts.Logger = a.logger
	opts.Now = a.now
	engine := delivery.New(opts)
	cn.Cluster.SetMessageHandler(&inbox{engine: engine, operational: operational})

	// El clúster va antes que el motor: si quedó una rotación a medias, la retoma antes de que se
	// envíe nada con la clave que se está sustituyendo. No espera a la red. Tras el asistente ya está
	// en marcha y esta llamada no hace nada.
	cn.Cluster.Start(a.lifeCtx)
	if err := engine.Start(a.lifeCtx); err != nil {
		cn.Cluster.Stop()
		return nil, fmt.Errorf("arrancar el motor de entrega: %w", err)
	}

	n := &node{logger: a.logger, engine: engine, cluster: cn.Cluster, store: cn.Store}
	n.admin = &adminapi.Runtime{
		NodeID: cn.NodeID, State: cn.State, Store: cn.Store, Engine: engine, Cluster: cn.Cluster,
	}
	n.public = &publicapi.Runtime{
		State: cn.State, Engine: engine, Sync: http.HandlerFunc(n.serveSync), Operational: operational,
	}
	n.purge = startPurger(cn.Store, a.logger, a.now, a.opts.PurgeInterval)
	return n, nil
}

func (n *node) serveSync(w http.ResponseWriter, r *http.Request) {
	if n.syncClosed.Load() {
		// Un 404 haría creer al otro nodo que no comparte la clave (N17); un corte, que está apagado.
		panic(http.ErrAbortHandler)
	}
	n.cluster.ServeHTTP(w, r)
}

// stop apaga el nodo en el orden de L12. Mientras el motor cede sus pendientes, el clúster sigue
// atendiendo /sync. Cada paso tiene su tope: uno colgado no impide los siguientes.
func (n *node) stop(budgets stopBudgets) {
	ctx, cancel := context.WithTimeout(context.Background(), budgets.engine)
	defer cancel()
	n.step("motor de entrega", budgets.engine, func() error { return n.engine.Shutdown(ctx) })
	n.step("clúster", budgets.cluster, func() error {
		n.syncClosed.Store(true)
		n.cluster.Stop()
		return nil
	})
	n.step("almacenamiento", budgets.store, func() error {
		n.purge.stop()
		return n.store.Close()
	})
}

func (n *node) step(name string, budget time.Duration, fn func() error) {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	timer := time.NewTimer(budget)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			n.logger.Warn("una parte del nodo se apagó con errores", "part", name, "error", err.Error())
		}
	case <-timer.C:
		n.logger.Warn("una parte del nodo no se apagó a tiempo", "part", name, "budget_ms", budget.Milliseconds())
	}
}

// purger borra el historial vencido y las sesiones caducadas al arrancar y cada hora (S5).
type purger struct {
	store  *store.Store
	logger *slog.Logger
	now    func() time.Time
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

const defaultPurgeInterval = time.Hour

func startPurger(st *store.Store, logger *slog.Logger, now func() time.Time, interval time.Duration) *purger {
	if interval <= 0 {
		interval = defaultPurgeInterval
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &purger{store: st, logger: logger, now: now, cancel: cancel}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			p.run()
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return p
}

func (p *purger) run() {
	if p.store.IsReadOnly() {
		return
	}
	now := p.now().UTC()
	if err := p.store.PurgeExpiredSessions(now); err != nil {
		p.logger.Warn("no se pudieron borrar las sesiones caducadas", "error", err.Error())
	}
	// Los días se leen en cada pasada: el cambio desde el panel vale sin reiniciar.
	local, found, err := p.store.LoadLocal()
	if err != nil || !found {
		p.logger.Warn("no se pudo leer la duración del historial; no se borra nada", "error", fmt.Sprint(err))
		return
	}
	deleted, err := p.store.PurgeMessages(now.AddDate(0, 0, -local.HistoryDays))
	if err != nil {
		p.logger.Warn("no se pudo borrar el historial vencido", "error", err.Error())
		return
	}
	if deleted > 0 {
		p.logger.Info("historial vencido borrado", "messages", deleted, "history_days", local.HistoryDays)
	}
}

func (p *purger) stop() {
	p.cancel()
	p.wg.Wait()
}
