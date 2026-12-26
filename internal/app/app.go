package app

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/adminapi"
	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/cluster"
	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/publicapi"
	"github.com/dylanvillacorta/heraldmesh/internal/setup"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// Options configura un nodo. DataDir, PublicAddr y AdminAddr son obligatorios.
type Options struct {
	DataDir    string
	PublicAddr string
	AdminAddr  string
	Panel      fs.FS
	Logger     *slog.Logger
	Now        func() time.Time

	// Sender envía a los canales. Por defecto, Shoutrrr.
	Sender channel.Sender
	// HTTPClient llama a los demás nodos. Por defecto, uno propio.
	HTTPClient *http.Client
	// Delivery ajusta los tiempos y topes del motor; las piezas y la identidad las pone App.
	Delivery delivery.Options
	// PublicLimits y AdminLimits ajustan los servidores; con valor cero usan los de por defecto.
	PublicLimits Limits
	AdminLimits  Limits
	// PurgeInterval es la frecuencia de la purga (S5). Por defecto, una hora.
	PurgeInterval time.Duration
}

// App es un proceso de HeraldMesh: los dos servidores y, si está configurado, el nodo.
type App struct {
	opts       Options
	logger     *slog.Logger
	now        func() time.Time
	sender     channel.Sender
	httpClient *http.Client

	// lifeCtx vive lo que el proceso. Clúster y motor dependen de él y nunca de una petición.
	lifeCtx context.Context
	endLife context.CancelFunc

	setup  *setup.Service
	public *httpServer
	admin  *httpServer
	errs   chan error

	budgets stopBudgets
	closing atomic.Bool
	node    atomic.Pointer[node]
	// mu ordena la llegada de un nodo desde el asistente con el apagado.
	mu          sync.Mutex
	nodeStopped bool
	stopOnce    sync.Once
}

// New prepara un nodo sin abrir puertos ni archivos.
func New(opts Options) (*App, error) {
	if opts.DataDir == "" || opts.PublicAddr == "" || opts.AdminAddr == "" {
		return nil, errors.New("faltan la carpeta de datos o las direcciones de escucha")
	}
	a := &App{
		opts:       opts,
		logger:     opts.Logger,
		now:        opts.Now,
		sender:     opts.Sender,
		httpClient: opts.HTTPClient,
		errs:       make(chan error, 1),
		budgets:    defaultStopBudgets,
	}
	if a.logger == nil {
		a.logger = slog.New(slog.DiscardHandler)
	}
	if a.now == nil {
		a.now = time.Now
	}
	if a.sender == nil {
		a.sender = channel.NewShoutrrrSender(channel.Options{Now: a.now})
	}
	if a.httpClient == nil {
		a.httpClient = newPeerClient()
	}
	if a.opts.PublicLimits == (Limits{}) {
		a.opts.PublicLimits = PublicLimits()
	}
	if a.opts.AdminLimits == (Limits{}) {
		a.opts.AdminLimits = AdminLimits()
	}
	a.lifeCtx, a.endLife = context.WithCancel(context.Background())
	return a, nil
}

// newPeerClient crea el único cliente HTTP con el que este proceso llama a otros nodos. Cada operación
// pone su plazo; el del cliente es una red de seguridad por si alguna no lo hiciera.
func newPeerClient() *http.Client {
	client := cluster.NewHTTPClient()
	client.Timeout = 20 * time.Second
	if tr, ok := client.Transport.(*http.Transport); ok {
		// Con muchos mensajes por segundo se copia en paralelo al mismo nodo: si se conservaran menos
		// conexiones que envíos simultáneos, cada copia abriría una nueva.
		tr.MaxIdleConns = 256
		tr.MaxIdleConnsPerHost = 64
	}
	return client
}

// Start deja el proceso atendiendo. Vuelve con los puertos abiertos, o con un error y nada en marcha.
func (a *App) Start() error {
	if err := checkPorts(map[string]string{"público": a.opts.PublicAddr, "privado": a.opts.AdminAddr}); err != nil {
		return err
	}
	unconfigured, err := store.DetectUnconfigured(a.opts.DataDir)
	if err != nil {
		return err
	}

	if !unconfigured {
		cn, err := a.loadConfigured()
		if err != nil {
			return err
		}
		n, err := a.mount(cn)
		if err != nil {
			_ = cn.Store.Close()
			return err
		}
		a.node.Store(n)
		a.logger.Info("nodo en marcha", "node_id", cn.NodeID, "read_only", cn.Store.IsReadOnly())
	}

	if err := a.openPorts(!unconfigured); err != nil {
		a.Shutdown()
		return err
	}
	return nil
}

func (a *App) openPorts(configured bool) error {
	svc, err := setup.New(setup.Options{
		DataDir:          a.opts.DataDir,
		Logger:           a.logger,
		Now:              a.now,
		HTTPClient:       a.httpClient,
		LifecycleContext: a.lifeCtx,
		Configured:       configured,
		OnConfigured:     a.onConfigured,
	})
	if err != nil {
		return fmt.Errorf("preparar el asistente: %w", err)
	}
	a.setup = svc

	a.admin, err = listen("privado", a.opts.AdminAddr, adminapi.New(adminapi.Options{
		Setup:   svc,
		Runtime: a.Runtime,
		Panel:   a.opts.Panel,
		Logger:  a.logger,
		Now:     a.now,
	}), a.opts.AdminLimits, a.logger)
	if err != nil {
		return err
	}
	a.public, err = listen("público", a.opts.PublicAddr, publicapi.New(publicapi.Options{
		Runtime:        a.publicRuntime,
		Logger:         a.logger,
		Now:            a.now,
		LargeBodyGrace: a.opts.PublicLimits.LargeBodyGrace,
	}), a.opts.PublicLimits, a.logger)
	if err != nil {
		return err
	}
	for _, s := range []*httpServer{a.public, a.admin} {
		go s.serve(a.fail)
		a.logger.Info("servidor iniciado", "server", s.name, "addr", s.ln.Addr().String())
	}
	return nil
}

// onConfigured recibe el nodo que acaba de crear el asistente y lo pone en marcha sin reiniciar (S6).
// El asistente espera a que vuelva, así que al responder a la petición el nodo ya funciona.
func (a *App) onConfigured(cn setup.ConfiguredNode) {
	n, err := a.mount(cn)
	if err != nil {
		// Los datos están guardados: un arranque limpio los carga, así que se termina el proceso.
		a.fail(fmt.Errorf("el nodo quedó configurado, pero no se pudo poner en marcha: %w", err))
		return
	}
	a.mu.Lock()
	late := a.nodeStopped
	a.node.Store(n)
	a.mu.Unlock()
	if late {
		n.stop(a.budgets)
		return
	}
	a.logger.Info("nodo configurado y en marcha", "node_id", cn.NodeID)
}

// Runtime devuelve las piezas del nodo, o nil si todavía no está configurado.
func (a *App) Runtime() *adminapi.Runtime {
	if n := a.node.Load(); n != nil {
		return n.admin
	}
	return nil
}

func (a *App) publicRuntime() *publicapi.Runtime {
	if n := a.node.Load(); n != nil {
		return n.public
	}
	return nil
}

// Setup devuelve el asistente inicial.
func (a *App) Setup() *setup.Service { return a.setup }

// PublicAddr y AdminAddr devuelven las direcciones en las que escucha, con el puerto real.
func (a *App) PublicAddr() string { return a.public.ln.Addr().String() }
func (a *App) AdminAddr() string  { return a.admin.ln.Addr().String() }

// fail guarda el primer error que obliga a terminar el proceso.
func (a *App) fail(err error) {
	select {
	case a.errs <- err:
	default:
	}
}

// Run arranca el nodo y espera a que termine ctx o falle algo. Después lo apaga.
func (a *App) Run(ctx context.Context) error {
	if err := a.Start(); err != nil {
		return err
	}
	keeperCtx, stopKeeper := context.WithCancel(ctx)
	defer stopKeeper()
	go returnIdleMemory(keeperCtx)
	var failure error
	select {
	case <-ctx.Done():
	case failure = <-a.errs:
	}
	stopKeeper()
	started := time.Now()
	a.logger.Info("apagado ordenado iniciado")
	a.Shutdown()
	a.logger.Info("apagado completado", "duration_ms", time.Since(started).Milliseconds())
	return failure
}

// Shutdown apaga el nodo en el orden de L12: /notify responde 503 desde el primer momento, y los
// servidores se cierran al final para que los demás nodos puedan confirmar lo que se les cede.
func (a *App) Shutdown() {
	a.stopOnce.Do(func() {
		a.closing.Store(true)

		a.mu.Lock()
		a.nodeStopped = true
		n := a.node.Load()
		a.mu.Unlock()
		if n != nil {
			n.stop(a.budgets)
		}
		a.endLife()

		ctx, cancel := context.WithTimeout(context.Background(), a.budgets.servers)
		defer cancel()
		var wg sync.WaitGroup
		for _, s := range []*httpServer{a.public, a.admin} {
			if s != nil {
				wg.Go(func() { s.close(ctx) })
			}
		}
		wg.Wait()
		a.httpClient.CloseIdleConnections()
	})
}
