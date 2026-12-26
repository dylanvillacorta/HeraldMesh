package publicapi

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func (f *fixture) budget() *bodyBudget { return f.handler.(*handler).sync.budget }

func (b *bodyBudget) inUse() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no ocurrió a tiempo: %s", what)
		}
	}
}

// startSync abre un POST /sync de size bytes y envía los sent primeros.
func startSync(t *testing.T, srv *httptest.Server, size, sent int) net.Conn {
	t.Helper()
	conn := dial(t, srv)
	_ = conn.SetDeadline(time.Now().Add(8 * time.Second))
	fmt.Fprintf(conn, "POST /sync HTTP/1.1\r\nHost: n\r\nContent-Length: %d\r\n\r\n", size)
	if _, err := conn.Write(make([]byte, sent)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func status(conn net.Conn) (int, error) {
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}

func syncFixture(t *testing.T, memory int64) (*fixture, *httptest.Server) {
	f := newFixture(t, func(o *Options) { o.SyncMemory = memory })
	f.sync = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		if n != r.ContentLength {
			t.Errorf("llegaron %d bytes de %d", n, r.ContentLength)
		}
		w.WriteHeader(http.StatusOK)
	})
	srv := httptest.NewServer(f.handler)
	t.Cleanup(srv.Close)
	return f, srv
}

// C10: solo cuenta lo recibido: ni lo declarado ni una conexión que no ha enviado nada.
func TestSyncMemoryCountsReceivedBytes(t *testing.T) {
	f, srv := syncFixture(t, 0)
	for range 10 {
		startSync(t, srv, 16<<20, 0)
	}
	startSync(t, srv, 16<<20, 1)
	waitFor(t, "se reserva el primer trozo", func() bool { return f.budget().inUse() == minBodyChunk })
	startSync(t, srv, 16<<20, 1<<20)
	waitFor(t, "se cuenta 1 MB", func() bool { return f.budget().inUse() >= 1<<20 })
	if used := f.budget().inUse(); used > 1<<20+2*maxBodyChunk {
		t.Errorf("en uso = %d", used)
	}
}

// C10: con la memoria llena de cuerpos parados, uno que avanza entra enseguida, y al final no queda
// nada reservado.
func TestStalledBodiesYieldMemory(t *testing.T) {
	const memory = 2 << 20
	f, srv := syncFixture(t, memory)
	for range 20 {
		startSync(t, srv, 256<<10, 256<<10-1)
	}
	waitFor(t, "la memoria está casi llena", func() bool { return f.budget().inUse() > memory*3/4 })
	started := time.Now()
	if code, err := status(startSync(t, srv, memory-minBodyChunk, memory-minBodyChunk)); code != 200 {
		t.Errorf("estado = %d, %v", code, err)
	}
	if took := time.Since(started); took > time.Second {
		t.Errorf("tardó %v", took)
	}
	waitFor(t, "se devuelve todo", func() bool { return f.budget().inUse() == 0 })
}

// C10: varios cuerpos grandes a medias que no caben juntos no se bloquean entre sí: se corta alguno y
// los demás terminan.
func TestLargeBodiesDoNotDeadlock(t *testing.T) {
	const memory, size, total = 4 << 20, 1 << 20, 6
	f, srv := syncFixture(t, memory)
	conns := make([]net.Conn, total)
	for i := range conns {
		conns[i] = startSync(t, srv, size, size*6/10)
	}
	waitFor(t, "todos a medias", func() bool { return f.budget().inUse() >= total*size*6/10 })
	started := time.Now()
	var done atomic.Int32
	var wg sync.WaitGroup
	for _, c := range conns {
		wg.Go(func() {
			if _, err := c.Write(make([]byte, size-size*6/10)); err != nil {
				return
			}
			if code, _ := status(c); code == 200 {
				done.Add(1)
			}
		})
	}
	wg.Wait()
	if took := time.Since(started); took > time.Second {
		t.Errorf("tardaron %v", took)
	}
	if done.Load() < 3 {
		t.Errorf("terminaron %d de %d", done.Load(), total)
	}
	waitFor(t, "se devuelve todo", func() bool { return f.budget().inUse() == 0 })
}

// C10: una petición con el cuerpo completo no se corta aunque falte memoria; la nueva espera.
func TestCompleteBodyIsNeverCut(t *testing.T) {
	const size = 1 << 20
	f, srv := syncFixture(t, size)
	entered, release := make(chan struct{}, 2), make(chan struct{})
	f.sync = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-release
		w.WriteHeader(http.StatusOK)
	})
	first := startSync(t, srv, size, size)
	<-entered
	second := startSync(t, srv, 1000, 1000)
	select {
	case <-entered:
		t.Fatal("se superó el máximo de memoria")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	for _, c := range []net.Conn{first, second} {
		if code, err := status(c); code != 200 {
			t.Errorf("estado = %d, %v", code, err)
		}
	}
}

// C10: 16 MB justos se aceptan; un byte más, con longitud declarada o sin ella, recibe un 404.
func TestSyncBodySizeLimit(t *testing.T) {
	f := newFixture(t)
	f.sync = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := r.Body.(interface{ Bytes() []byte }).Bytes()
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, len(raw), bytes.Count(raw, []byte("a")))
	})
	srv := httptest.NewServer(f.handler)
	defer srv.Close()
	for _, declared := range []bool{true, false} {
		for size, want := range map[int]int{0: 200, 1: 200, minBodyChunk: 200, 100_000: 200, 16 << 20: 200, 16<<20 + 1: 404} {
			req, _ := http.NewRequest("POST", srv.URL+"/sync", bytes.NewReader(bytes.Repeat([]byte("a"), size)))
			if !declared {
				req.ContentLength = -1
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("%d bytes: %v", size, err)
				continue
			}
			got, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != want || (want == 200 && string(got) != fmt.Sprint(size, size)) {
				t.Errorf("%d bytes (declarados: %v): %d %q", size, declared, resp.StatusCode, got)
			}
		}
	}
	waitFor(t, "se devuelve todo", func() bool { return f.budget().inUse() == 0 })
}

// Se corta quien lleva más tiempo sin avanzar de verdad: unos bytes sueltos no cuentan.
func TestBudgetCutsLeastRecentProgress(t *testing.T) {
	b := newBodyBudget(3 * maxBodyChunk)
	cut := map[string]bool{}
	open := func(name string) *lease {
		l := &lease{budget: b, interrupt: func() { cut[name] = true }}
		if err := l.grow(maxBodyChunk, time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		return l
	}
	drip, steady, last := open("gota"), open("constante"), open("último")
	steady.received(progressStep)
	drip.received(10)
	next := &lease{budget: b, interrupt: func() {}}
	if err := next.grow(maxBodyChunk, time.Now().Add(10*time.Millisecond)); !errors.Is(err, errNoBodyMemory) {
		t.Errorf("err = %v: la memoria del cortado aún no se ha devuelto", err)
	}
	if !cut["gota"] || len(cut) != 1 {
		t.Errorf("cortados = %v", cut)
	}
	if err := drip.complete(); !errors.Is(err, errEvicted) {
		t.Errorf("un cuerpo cortado se dio por completo: %v", err)
	}
	drip.release()
	drip.release()
	if err := next.grow(maxBodyChunk, time.Now().Add(time.Second)); err != nil {
		t.Error(err)
	}
	for _, l := range []*lease{steady, last, next} {
		l.release()
	}
	if b.used != 0 || b.evicting != 0 || b.partial.Len() != 0 {
		t.Errorf("quedó used=%d evicting=%d partial=%d", b.used, b.evicting, b.partial.Len())
	}
}
