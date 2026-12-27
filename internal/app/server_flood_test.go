package app

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// flood abre conexiones a la vez, envía por cada una lo mismo y las deja abiertas sin leer nada.
func (n *testNode) flood(conns int, payload ...[]byte) {
	n.t.Helper()
	var wg sync.WaitGroup
	var mu sync.Mutex
	var open []net.Conn
	n.t.Cleanup(func() {
		for _, c := range open {
			c.Close()
		}
	})
	slots := make(chan struct{}, 64)
	for range conns {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			conn, err := net.DialTimeout("tcp", n.opts.PublicAddr, 5*time.Second)
			if err != nil {
				return // el nodo puede cerrar conexiones del ataque
			}
			mu.Lock()
			open = append(open, conn)
			mu.Unlock()
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			for _, p := range payload {
				if _, err := conn.Write(p); err != nil {
					return
				}
			}
		})
	}
	wg.Wait()
}

// wantHealthy comprueba que /health y un /sync auténtico (casi 16 MB sin -race, unos 2 MB con -race) siguen atendiéndose.
func wantHealthy(t *testing.T, from, to *testNode) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for range 3 {
		resp, err := client.Get(to.url() + "/health")
		// Windows rechaza conexiones, en vez de encolarlas, si llegan muchas a la vez.
		for deadline := time.Now().Add(2 * time.Second); isDialError(err) && time.Now().Before(deadline); {
			time.Sleep(10 * time.Millisecond)
			resp, err = client.Get(to.url() + "/health")
		}
		if err != nil {
			t.Fatalf("/health: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Errorf("/health = %d", resp.StatusCode)
		}
	}
	started := time.Now()
	// Un ID de 11,5 MB cifrado y en base64 ocupa unos 15,4 MB: la petición más grande que admite C10.
	// Con -race se baja a 1,5 MB (unos 2 MB cifrado) para no agotar los 10 s de C10 con carga.
	idLen, sizeLabel := 23<<19, "casi 16 MB"
	if raceEnabled {
		idLen, sizeLabel = 3<<19, "unos 2 MB"
	}
	id := strings.Repeat("a", idLen)
	err := from.app.Runtime().Cluster.SendMsgDone(t.Context(), "beta", id, 1, []model.Delivery{})
	// Mientras los cuerpos del ataque siguen drenándose del búfer de loopback, el presupuesto de 32 MB
	// puede cortar un cuerpo a medias (budget.go) y el nodo repite el envío; el límite total sigue en 5 s.
	deadline := started.Add(5 * time.Second)
	for attempt := 1; isConnReset(err) && time.Now().Before(deadline); attempt++ {
		t.Logf("/sync auténtico de %s cortado en intento %d (%v); reintentando", sizeLabel, attempt, err)
		time.Sleep(10 * time.Millisecond)
		err = from.app.Runtime().Cluster.SendMsgDone(t.Context(), "beta", id, 1, []model.Delivery{})
	}
	if err != nil {
		t.Errorf("/sync auténtico de %s: %v (en %v)", sizeLabel, err, time.Since(started))
	}
	if took := time.Since(started); took > 5*time.Second {
		t.Errorf("/sync auténtico tardó %v", took)
	}
}

func isConnReset(err error) bool {
	return errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)
}

func isDialError(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

// C10: cuerpos de casi 1 MB a los que les falta el último byte no pueden ocupar más que el máximo común.
func TestFloodAlmostCompleteBodies(t *testing.T) {
	nodes := newCluster(t, 2)
	defer debug.SetGCPercent(debug.SetGCPercent(10)) // que el montón se parezca a la memoria en uso
	stop, sampled := make(chan struct{}), make(chan uint64)
	go func() {
		var peak uint64
		for {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			peak = max(peak, m.HeapAlloc)
			select {
			case <-stop:
				sampled <- peak
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	const size = 1<<20 - 1
	head := fmt.Appendf(nil, "POST /sync HTTP/1.1\r\nHost: n\r\nContent-Length: %d\r\n\r\n", size)
	nodes[1].flood(600, head, make([]byte, size-1))
	wantHealthy(t, nodes[0], nodes[1])
	close(stop)
	peak := <-sampled
	t.Logf("pico del montón: %d MB", peak>>20)
	if peak > 256<<20 {
		t.Errorf("pico del montón = %d MB", peak>>20)
	}
}

// C10: las conexiones que aún esperan su cuerpo dejan sitio a otras; un /notify en curso no se corta.
func TestFloodConnectionsWithoutBody(t *testing.T) {
	nodes := newCluster(t, 2, func(o *Options) {
		o.PublicLimits = PublicLimits()
		o.PublicLimits.MaxConns = 32
	})
	b := nodes[1]
	c := b.configure()
	b.sender.setRespond(hang)
	nodes[0].net.down.Store(true) // sin copia en el otro nodo, /notify agota su espera
	slow := make(chan reply, 1)
	go func() { slow <- b.notify(c.secret, unique("k"), "lento") }()
	eventually(t, "el mensaje está en curso", func() bool { return b.app.Runtime().Engine.QueueStats().Owned == 1 })
	nodes[0].net.down.Store(false)

	b.flood(200, []byte("POST /sync HTTP/1.1\r\nHost: n\r\nContent-Length: 1000\r\n\r\n"))
	wantHealthy(t, nodes[0], b)
	if r := <-slow; r.status != 503 && r.status != 202 {
		t.Errorf("/notify en curso = %d %s", r.status, r.body)
	}
}

// C10: quien no ha enviado nada de su cuerpo no hace esperar a nadie.
func TestFloodEmptyChunkedBodies(t *testing.T) {
	nodes := newCluster(t, 2)
	nodes[1].flood(40, []byte("POST /sync HTTP/1.1\r\nHost: n\r\nTransfer-Encoding: chunked\r\n\r\n"))
	wantHealthy(t, nodes[0], nodes[1])
}

// C10: se cierra primero la conexión que lleva más tiempo sin avanzar; un cuerpo completo, nunca, y si
// ya se había cerrado, la petición no llega a atenderse.
func TestConnGateEvictionOrder(t *testing.T) {
	t.Parallel()
	g := newConnGate(nil, 3)
	open := func(declared int, sent string) (*gatedConn, *gatedBody) {
		server, client := net.Pipe()
		t.Cleanup(func() { client.Close() })
		c := &gatedConn{Conn: server, gate: g}
		g.conns[c] = connInfo{since: time.Now()}
		return c, &gatedBody{ReadCloser: io.NopCloser(strings.NewReader(sent)), conn: c, declared: int64(declared)}
	}
	complete, body := open(10, strings.Repeat("a", 10))
	if _, err := body.Read(make([]byte, 10)); err != nil {
		t.Fatal(err)
	}
	moving, body := open(1<<20, strings.Repeat("a", bodyProgress))
	if _, err := io.ReadFull(body, make([]byte, bodyProgress)); err != nil {
		t.Fatal(err)
	}
	waiting, late := open(10, strings.Repeat("a", 10))
	for i, want := range []*gatedConn{waiting, moving, nil} {
		got := g.oldestIdleLocked()
		if got != want {
			t.Fatalf("desalojo %d: no es la conexión esperada", i)
		}
		delete(g.conns, got)
	}
	if _, ok := g.conns[complete]; !ok {
		t.Error("se cerró la petición completa")
	}
	if _, err := late.Read(make([]byte, 10)); !errors.Is(err, net.ErrClosed) {
		t.Errorf("err = %v: el cuerpo terminó en una conexión ya cerrada", err)
	}
}
