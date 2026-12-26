package publicapi

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
)

const (
	// MaxNotifyBodyBytes es el tamaño máximo del cuerpo de /notify (M2).
	MaxNotifyBodyBytes = 65_536

	// DefaultBodyTimeout es el plazo para recibir entero el cuerpo de una petición. Coincide con el
	// que se da a sí mismo un nodo cuando llama a otro (C10).
	DefaultBodyTimeout = 10 * time.Second
	// DefaultLargeBodyGrace y DefaultLargeBodyRate fijan el ritmo mínimo de un cuerpo de /sync que
	// ocupa uno de los cuatro turnos de C10. El ritmo es el que haría falta para enviar 1 MB, el
	// menor de los que piden turno, justo dentro del plazo.
	DefaultLargeBodyGrace = 2 * time.Second
	DefaultLargeBodyRate  = 100 << 10

	// maxSmallSyncBody es el tamaño declarado hasta el que /sync no pide turno (C10).
	maxSmallSyncBody = 1 << 20
)

// Notifier acepta un mensaje ya validado y espera su resultado. Lo cumple *delivery.Engine.
type Notifier interface {
	AcceptAndWait(ctx context.Context, in delivery.AcceptInput) delivery.NotifyResult
}

// Runtime son las piezas de un nodo configurado que usa el puerto público.
type Runtime struct {
	State  *state.State
	Engine Notifier
	Sync   http.Handler
	// Operational indica si el nodo acepta mensajes: habilitado, no retirado y no apagándose (M1).
	Operational func() bool
}

// Options configura el puerto público.
type Options struct {
	// Runtime devuelve nil mientras el nodo no esté configurado (S6). Se consulta en cada petición.
	Runtime func() *Runtime
	Logger  *slog.Logger
	Now     func() time.Time

	// Plazos de recepción del cuerpo (0 usa los valores por defecto).
	BodyTimeout    time.Duration
	LargeBodyGrace time.Duration
	LargeBodyRate  int64
}

type handler struct {
	runtime func() *Runtime
	logger  *slog.Logger
	now     func() time.Time

	bodyTimeout    time.Duration
	largeBodyGrace time.Duration
	largeBodyRate  int64

	tokens  *rateLimiter // M11
	invalid *rateLimiter // M12
}

// New devuelve el manejador del puerto público: /notify, /sync y /health.
func New(opts Options) http.Handler {
	h := &handler{
		runtime:        opts.Runtime,
		logger:         opts.Logger,
		now:            opts.Now,
		bodyTimeout:    opts.BodyTimeout,
		largeBodyGrace: opts.LargeBodyGrace,
		largeBodyRate:  opts.LargeBodyRate,
		tokens:         newRateLimiter(),
		invalid:        newRateLimiter(),
	}
	if h.runtime == nil {
		h.runtime = func() *Runtime { return nil }
	}
	if h.logger == nil {
		h.logger = slog.New(slog.DiscardHandler)
	}
	if h.now == nil {
		h.now = time.Now
	}
	if h.bodyTimeout <= 0 {
		h.bodyTimeout = DefaultBodyTimeout
	}
	if h.largeBodyGrace <= 0 {
		h.largeBodyGrace = DefaultLargeBodyGrace
	}
	if h.largeBodyRate <= 0 {
		h.largeBodyRate = DefaultLargeBodyRate
	}
	return h
}

// ServeHTTP compara la ruta tal como llegó, sin http.ServeMux: este redirige las rutas con doble
// barra o con puntos, y el contrato pide 404 sin cuerpo para todo lo que no sea exactamente una de
// las tres rutas.
func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.EscapedPath() {
	case "/notify":
		h.serveNotify(w, r)
	case "/sync":
		h.serveSync(w, r)
	case "/health":
		serveHealth(w, r)
	default:
		notFound(w)
	}
}

func serveHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		notFound(w)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// notFound responde igual que un rechazo de /sync, para que una ruta inexistente y una petición sin
// la clave del clúster no se distingan desde fuera.
func notFound(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusNotFound)
}

func (h *handler) serveSync(w http.ResponseWriter, r *http.Request) {
	rt := h.runtime()
	if r.Method != http.MethodPost || rt == nil || rt.Sync == nil {
		notFound(w)
		return
	}
	defer func() {
		if v := recover(); v != nil {
			if v == http.ErrAbortHandler {
				panic(v)
			}
			h.logPanic("/sync", v)
			// Un 404 diría al otro nodo que no comparte la clave; cortar la conexión, que hubo un fallo.
			panic(http.ErrAbortHandler)
		}
	}()

	body := &timedBody{
		rc:   r.Body,
		ctl:  http.NewResponseController(w),
		hard: time.Now().Add(h.bodyTimeout),
	}
	if r.ContentLength < 0 || r.ContentLength > maxSmallSyncBody {
		// C10: este cuerpo ocupa un turno; se le exige avanzar para no retenerlo gota a gota.
		body.grace, body.rate = h.largeBodyGrace, h.largeBodyRate
	}
	r.Body = body
	rt.Sync.ServeHTTP(w, r)
}

// logPanic registra un fallo inesperado sin su valor, que podría contener datos de la petición (G2).
func (h *handler) logPanic(route string, v any) {
	attrs := []any{"route", route, "type", fmt.Sprintf("%T", v), "stack", string(debug.Stack())}
	if re, ok := v.(runtime.Error); ok {
		attrs = append(attrs, "error", re.Error())
	}
	h.logger.Error("fallo inesperado al atender una petición", attrs...)
}
