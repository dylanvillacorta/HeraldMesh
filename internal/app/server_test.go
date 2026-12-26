package app

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/cluster"
)

// strictLimits acorta los plazos públicos para probarlos sin esperar.
func strictLimits(tweak func(*Limits)) func(*Options) {
	return func(o *Options) {
		l := PublicLimits()
		l.ReadHeaderTimeout = 150 * time.Millisecond
		if tweak != nil {
			tweak(&l)
		}
		o.PublicLimits = l
	}
}

func (n *testNode) dial() net.Conn {
	n.t.Helper()
	conn, err := net.DialTimeout("tcp", n.opts.PublicAddr, time.Second)
	if err != nil {
		n.t.Fatal(err)
	}
	n.t.Cleanup(func() { conn.Close() })
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	return conn
}

// Una cabecera a medias se corta por plazo y una enorme se rechaza sin leerla entera.
func TestPublicPortHeaders(t *testing.T) {
	t.Parallel()
	n := newTestNode(t, strictLimits(nil)).start()

	slow := n.dial()
	fmt.Fprint(slow, "GET /health HTTP/1.1\r\nHost: n\r\nX-A: ")
	started := time.Now()
	if raw, err := io.ReadAll(slow); err != nil {
		t.Errorf("cabecera a medias: %q, %v", raw, err)
	}
	if took := time.Since(started); took > 2*time.Second {
		t.Errorf("tardó %v en cortar", took)
	}

	big := n.dial()
	go func() {
		fmt.Fprint(big, "GET /health HTTP/1.1\r\nHost: n\r\nX-A: ")
		_, _ = big.Write(bytes.Repeat([]byte("a"), 200<<10))
	}()
	resp, err := http.ReadResponse(bufio.NewReader(big), nil)
	if err != nil {
		t.Fatalf("cabecera enorme: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Errorf("cabecera enorme: %d", resp.StatusCode)
	}

	star := n.dial()
	fmt.Fprint(star, "OPTIONS * HTTP/1.1\r\nHost: n\r\nConnection: close\r\n\r\n")
	resp, err = http.ReadResponse(bufio.NewReader(star), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Errorf("OPTIONS *: %d", resp.StatusCode)
	}
}

// Con el puerto lleno de conexiones ociosas o a medias, una petición nueva entra, y la que ya se está
// atendiendo no se corta.
func TestPublicPortManyConnections(t *testing.T) {
	t.Parallel()
	const maxConns = 8
	n := newTestNode(t, strictLimits(func(l *Limits) {
		l.MaxConns = maxConns
		l.ReadHeaderTimeout = 10 * time.Second // que no sea el plazo quien libere sitio
	})).start()
	n.create("alfa")
	c := n.configure()

	// Un /notify legítimo que tarda todo su plazo (M7).
	n.sender.setRespond(hang)
	slow := make(chan reply, 1)
	go func() { slow <- n.notify(c.secret, unique("k"), "lento") }()
	eventually(t, "el mensaje está en curso", func() bool { return n.app.Runtime().Engine.QueueStats().Owned == 1 })

	for i := range 5 * maxConns {
		conn := n.dial()
		if i%2 == 0 {
			fmt.Fprint(conn, "GET /health HTTP/1.1\r\nHost: n\r\nX-A: ")
		} else {
			fmt.Fprint(conn, "GET /health HTTP/1.1\r\nHost: n\r\n\r\n")
		}
	}
	for range 3 {
		if r := n.get("/health"); r.status != 200 {
			t.Errorf("/health = %d", r.status)
		}
	}
	wantStatus(t, <-slow, 503, "pending")
}

// C10: cuatro cuerpos grandes gota a gota no impiden que entre un /sync grande y legítimo, y uno de
// casi 16 MB llega entero.
func TestSyncLargeBodiesUnderDrip(t *testing.T) {
	t.Parallel()
	nodes := newCluster(t, 2, strictLimits(func(l *Limits) { l.LargeBodyGrace = 300 * time.Millisecond }))
	a, b := nodes[0], nodes[1]

	stop := make(chan struct{})
	var wg sync.WaitGroup
	defer wg.Wait()
	defer close(stop)
	for range cluster.MaxConcurrentLargeBodies {
		conn := b.dial()
		fmt.Fprintf(conn, "POST /sync HTTP/1.1\r\nHost: n\r\nContent-Length: %d\r\n\r\n", 15<<20)
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(5 * time.Millisecond):
					if _, err := conn.Write([]byte("a")); err != nil {
						return
					}
				}
			}
		})
	}
	time.Sleep(50 * time.Millisecond) // los cuatro turnos están cogidos

	// Un sobre de 15 MB inválido: 404 significa que se leyó entero y se examinó.
	started := time.Now()
	body := `{"key_id":"x","data":"` + strings.Repeat("a", 15<<20) + `"}`
	if r := b.postSync(body); r.status != 404 || r.body != "" {
		t.Errorf("/sync grande: %d %q", r.status, r.body)
	}
	if took := time.Since(started); took > 3*time.Second {
		t.Errorf("tardó %v", took)
	}
	// Los nodos siguen hablándose con normalidad.
	if err := a.app.Runtime().Cluster.SyncDigestPeer(t.Context(), "beta"); err != nil {
		t.Errorf("digest: %v", err)
	}
}

func TestConnGateRemembersNothing(t *testing.T) {
	t.Parallel()
	n := newTestNode(t).start()
	for range 20 {
		conn := n.dial()
		fmt.Fprint(conn, "GET /health HTTP/1.1\r\nHost: n\r\nConnection: close\r\n\r\n")
		_, _ = io.ReadAll(conn)
	}
	gate := n.app.public.ln.(*connGate)
	eventually(t, "no quedan conexiones anotadas", func() bool {
		gate.mu.Lock()
		defer gate.mu.Unlock()
		return len(gate.conns) == 0
	})
}

// El cliente entre nodos es uno solo, tiene plazo, reutiliza conexiones y no sigue redirecciones.
func TestPeerClient(t *testing.T) {
	t.Parallel()
	client := newPeerClient()
	if client.Timeout <= cluster.DefaultTimeout {
		t.Errorf("plazo = %v: debe superar el de cada operación", client.Timeout)
	}
	if tr := client.Transport.(*http.Transport); tr.MaxIdleConnsPerHost < 16 {
		t.Errorf("conexiones reutilizables por nodo = %d", tr.MaxIdleConnsPerHost)
	}
	if err := client.CheckRedirect(nil, nil); err != http.ErrUseLastResponse {
		t.Errorf("CheckRedirect = %v", err)
	}
}

// Encender y apagar nodos no deja goroutines vivas.
func TestShutdownLeavesNoGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()
	for range 3 {
		n := newTestNode(t).start()
		n.create("alfa")
		n.stop()
	}
	http.DefaultClient.CloseIdleConnections()
	eventually(t, "terminan las goroutines", func() bool { return runtime.NumGoroutine() <= before+2 })
}

// L12, N17: cuando el clúster ya se cerró, /sync corta la conexión en vez de responder el 404 que el
// otro nodo interpretaría como una clave distinta. /health sigue respondiendo.
func TestSyncAfterClusterStops(t *testing.T) {
	t.Parallel()
	n := newTestNode(t).start()
	n.create("alfa")
	n.app.node.Load().syncClosed.Store(true)
	resp, err := http.Post(n.url()+"/sync", "application/json", strings.NewReader("{}"))
	if err == nil {
		resp.Body.Close()
		t.Errorf("/sync respondió %d", resp.StatusCode)
	}
	if r := n.get("/health"); r.status != 200 {
		t.Errorf("/health = %d", r.status)
	}
}
