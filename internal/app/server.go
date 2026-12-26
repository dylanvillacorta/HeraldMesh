package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"
)

// Limits son los plazos y topes de un servidor HTTP.
type Limits struct {
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	MaxHeaderBytes    int
	MaxConns          int
	// LargeBodyGrace es el margen inicial de un cuerpo grande de /sync (C10). Solo en el puerto
	// público; 0 usa el de publicapi.
	LargeBodyGrace time.Duration
}

// PublicLimits devuelve los límites del puerto abierto a internet. El cuerpo tiene 10 s para llegar
// (C10) y /notify espera hasta 5 s (M7), así que 30 s de principio a fin no cortan nada legítimo.
func PublicLimits() Limits {
	return Limits{
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    32 << 10,
		MaxConns:          4096,
	}
}

// AdminLimits devuelve los límites del puerto privado. Unirse a un clúster y probar un destino
// llaman a otros servicios con plazos de hasta 15 s.
func AdminLimits() Limits {
	return Limits{
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      time.Minute,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    64 << 10,
		MaxConns:          512,
	}
}

type httpServer struct {
	name string
	ln   net.Listener
	srv  *http.Server
}

func listen(name, addr string, handler http.Handler, limits Limits, logger *slog.Logger) (*httpServer, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("abrir el puerto %s %s: %w", name, addr, err)
	}
	gate := newConnGate(ln, limits.MaxConns)
	return &httpServer{
		name: name,
		ln:   gate,
		srv: &http.Server{
			Handler:           gate.wrap(handler),
			ReadHeaderTimeout: limits.ReadHeaderTimeout,
			ReadTimeout:       limits.ReadTimeout,
			WriteTimeout:      limits.WriteTimeout,
			IdleTimeout:       limits.IdleTimeout,
			MaxHeaderBytes:    limits.MaxHeaderBytes,
			ConnContext:       withConn,
			ErrorLog:          slog.NewLogLogger(logger.With("server", name).Handler(), slog.LevelWarn),
			// Sin esto, net/http contesta por su cuenta a OPTIONS *.
			DisableGeneralOptionsHandler: true,
		},
	}, nil
}

func (s *httpServer) serve(onError func(error)) {
	if err := s.srv.Serve(s.ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		onError(fmt.Errorf("servidor %s: %w", s.name, err))
	}
}

// close espera a las peticiones en curso mientras dure ctx y después corta las que queden.
func (s *httpServer) close(ctx context.Context) {
	if err := s.srv.Shutdown(ctx); err != nil {
		_ = s.srv.Close()
	}
	// Si el arranque falló antes de serve, http.Server no conoce el puerto y no lo cierra.
	_ = s.ln.Close()
}

// checkPorts falla si no se puede escuchar en alguna dirección. Se comprueba antes de abrir la base,
// para que un puerto ocupado, o un segundo proceso con la misma carpeta, no llegue a tocar los datos.
func checkPorts(addrs map[string]string) error {
	var open []net.Listener
	defer func() {
		for _, ln := range open {
			_ = ln.Close()
		}
	}()
	for name, addr := range addrs {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			return fmt.Errorf("no se puede usar la dirección %s del servidor %s: %w", addr, name, err)
		}
		open = append(open, ln)
	}
	return nil
}

// connGate limita las conexiones abiertas. Al llegar al tope cierra la más antigua que no esté
// atendiendo una petición: esperar a que se cierren solas dejaría que unas pocas miles de conexiones
// ociosas bloquearan el puerto. Las que están atendiendo una petición nunca se cortan.
type connGate struct {
	net.Listener
	max int

	mu     sync.Mutex
	freed  *sync.Cond
	conns  map[*gatedConn]connInfo
	closed bool
}

type connInfo struct {
	busy  bool
	since time.Time
}

type gatedConn struct {
	net.Conn
	gate *connGate
}

func newConnGate(ln net.Listener, maxConns int) *connGate {
	g := &connGate{Listener: ln, max: maxConns, conns: make(map[*gatedConn]connInfo)}
	g.freed = sync.NewCond(&g.mu)
	return g
}

func (g *connGate) Accept() (net.Conn, error) {
	if err := g.waitForRoom(); err != nil {
		return nil, err
	}
	conn, err := g.Listener.Accept()
	if err != nil {
		return nil, err
	}
	gc := &gatedConn{Conn: conn, gate: g}
	g.mu.Lock()
	g.conns[gc] = connInfo{since: time.Now()}
	g.mu.Unlock()
	return gc, nil
}

func (g *connGate) waitForRoom() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	for !g.closed && g.max > 0 && len(g.conns) >= g.max {
		if victim := g.oldestIdleLocked(); victim != nil {
			delete(g.conns, victim)
			_ = victim.Conn.Close()
			continue
		}
		g.freed.Wait()
	}
	if g.closed {
		return net.ErrClosed
	}
	return nil
}

func (g *connGate) oldestIdleLocked() *gatedConn {
	var victim *gatedConn
	var since time.Time
	for c, info := range g.conns {
		if !info.busy && (victim == nil || info.since.Before(since)) {
			victim, since = c, info.since
		}
	}
	return victim
}

type connKey struct{}

func withConn(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, connKey{}, c)
}

// wrap marca la conexión como ocupada mientras se atiende su petición. No sirve el aviso ConnState de
// http.Server: da por activa una conexión en cuanto envía un byte, aunque nunca termine la cabecera.
func (g *connGate) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c, ok := r.Context().Value(connKey{}).(*gatedConn); ok {
			g.setBusy(c, true)
			defer g.setBusy(c, false)
		}
		next.ServeHTTP(w, r)
	})
}

func (g *connGate) setBusy(c *gatedConn, busy bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, open := g.conns[c]; !open {
		return
	}
	g.conns[c] = connInfo{busy: busy, since: time.Now()}
	if !busy {
		g.freed.Signal()
	}
}

func (g *connGate) Close() error {
	g.mu.Lock()
	g.closed = true
	g.freed.Broadcast()
	g.mu.Unlock()
	return g.Listener.Close()
}

func (c *gatedConn) Close() error {
	c.gate.mu.Lock()
	delete(c.gate.conns, c)
	c.gate.freed.Signal()
	c.gate.mu.Unlock()
	return c.Conn.Close()
}

// CloseWrite deja que net/http cierre primero la escritura al rechazar una petición con el cuerpo a
// medias; sin ello, el cliente puede perder la respuesta por el corte de la conexión.
func (c *gatedConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}
