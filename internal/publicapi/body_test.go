package publicapi

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
)

func dial(t *testing.T, srv *httptest.Server) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", srv.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// drip envía un byte cada pocos milisegundos hasta que la otra parte corte o se cierre stop.
func drip(conn net.Conn, stop <-chan struct{}) {
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
			if _, err := conn.Write([]byte("a")); err != nil {
				return
			}
		}
	}
}

// C10: un cuerpo grande, o sin longitud, enviado gota a gota pierde su turno mucho antes del plazo.
func TestSlowLargeSyncBodyLosesTurn(t *testing.T) {
	headers := map[string]string{
		"declarado grande": fmt.Sprintf("Content-Length: %d\r\n\r\n", 2<<20),
		"sin longitud":     "Transfer-Encoding: chunked\r\n\r\nfffff\r\n",
	}
	for name, tail := range headers {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, func(o *Options) { o.LargeBodyGrace = 80 * time.Millisecond })
			readErr := make(chan error, 1)
			f.sync = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, err := io.ReadAll(r.Body)
				readErr <- err
				notFound(w)
			})
			srv := httptest.NewServer(f.handler)
			defer srv.Close()
			conn := dial(t, srv)
			fmt.Fprintf(conn, "POST /sync HTTP/1.1\r\nHost: n\r\n%s", tail)
			stop := make(chan struct{})
			defer close(stop)
			go drip(conn, stop)

			start := time.Now()
			select {
			case err := <-readErr:
				if err == nil {
					t.Fatal("la lectura terminó sin error")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("el cuerpo gota a gota sigue reteniendo el turno")
			}
			if took := time.Since(start); took > time.Second {
				t.Errorf("tardó %v en soltar el turno", took)
			}
		})
	}
}

// C10: un cuerpo que avanza al ritmo pedido llega entero aunque supere el margen inicial.
func TestSteadyLargeSyncBodyArrives(t *testing.T) {
	const size = 2 << 20
	f := newFixture(t, func(o *Options) {
		o.LargeBodyGrace = 150 * time.Millisecond
		o.LargeBodyRate = 4 << 20
	})
	got := make(chan int, 1)
	f.sync = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("lectura: %v", err)
		}
		got <- len(raw)
	})
	srv := httptest.NewServer(f.handler)
	defer srv.Close()
	pr, pw := io.Pipe()
	go func() {
		chunk := make([]byte, size/8)
		for range 8 {
			_, _ = pw.Write(chunk)
			time.Sleep(30 * time.Millisecond) // en total supera el margen de 150 ms
		}
		pw.Close()
	}()
	resp, err := http.Post(srv.URL+"/sync", "application/json", pr)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if n := <-got; n != size {
		t.Errorf("llegaron %d bytes de %d", n, size)
	}
}

// Un cuerpo de /notify a medias agota el plazo, no la espera del servidor, y recibe un 400.
func TestNotifyBodyDeadline(t *testing.T) {
	f := newFixture(t, func(o *Options) { o.BodyTimeout = 60 * time.Millisecond })
	srv := httptest.NewServer(f.handler)
	defer srv.Close()
	conn := dial(t, srv)
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	fmt.Fprintf(conn, "POST /notify HTTP/1.1\r\nHost: n\r\nAuthorization: Bearer %s\r\nContent-Length: 100\r\n\r\n{\"message\":", f.token)
	start := time.Now()
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 400 {
		t.Errorf("estado = %d", resp.StatusCode)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("tardó %v", took)
	}
}

// El plazo del cuerpo no alcanza a la espera del motor: un /notify legítimo puede tardar 5 s.
func TestBodyDeadlineDoesNotCancelHandler(t *testing.T) {
	f := newFixture(t, func(o *Options) { o.BodyTimeout = 50 * time.Millisecond })
	f.engine.result = func(in delivery.AcceptInput) delivery.NotifyResult {
		time.Sleep(200 * time.Millisecond)
		return delivery.NotifyResult{HTTPStatus: 202, ID: "m", IdempotencyKey: in.IdempotencyKey, Status: "accepted", Pending: 1}
	}
	canceled := make(chan bool, 1)
	inner := f.handler
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inner.ServeHTTP(w, r)
		canceled <- r.Context().Err() != nil
	}))
	srv.Config.ReadTimeout = 100 * time.Millisecond
	srv.Start()
	defer srv.Close()

	req, _ := http.NewRequest("POST", srv.URL+"/notify", strings.NewReader(okBody))
	req.Header.Set("Authorization", "Bearer "+f.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 202 {
		t.Errorf("estado = %d", resp.StatusCode)
	}
	if <-canceled {
		t.Error("el plazo de lectura canceló el contexto de la petición")
	}
}
