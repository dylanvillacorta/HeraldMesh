package channel

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// silentServer acepta conexiones reales y deja de contestar en el punto indicado de la
// conversación SMTP. Avisa por el canal al llegar a él.
func silentServer(t *testing.T, hangAt string) (port int, reached <-chan struct{}) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("escuchar: %v", err)
	}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	t.Cleanup(func() {
		close(release)
		_ = ln.Close()
	})
	hang := func() {
		entered <- struct{}{}
		<-release
	}
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		if hangAt == "saludo" {
			hang()
			return
		}
		r := bufio.NewReader(c)
		send := func(lines ...string) {
			for _, line := range lines {
				_, _ = fmt.Fprintf(c, "%s\r\n", line)
			}
		}
		send("220 falso.local ESMTP")
		inBody := false
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			cmd := strings.ToUpper(strings.TrimRight(line, "\r\n"))
			switch {
			case inBody && cmd == ".":
				// hangAt == "punto final": recibió todo el mensaje y no confirma.
				hang()
				return
			case inBody:
			case strings.HasPrefix(cmd, "EHLO"):
				send("250-falso.local", "250-STARTTLS", "250 8BITMIME")
			case cmd == "STARTTLS":
				send("220 adelante")
				hang()
				return
			case cmd == "DATA":
				if hangAt == "DATA" {
					hang()
					return
				}
				send("354 adelante")
				inBody = true
			default:
				send("250 OK")
			}
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port, entered
}

// Hallazgo 10 (L12): con la conexión real de Shoutrrr, cancelar el contexto devuelve
// Send en menos de 1 segundo aunque el servidor acepte y no conteste.
func TestQA2_SMTPCancelUnblocksFast_L12(t *testing.T) {
	cases := []struct {
		security string
		hangAt   string
	}{
		{model.EmailSecurityNone, "saludo"},
		{model.EmailSecurityTLS, "saludo"},
		{model.EmailSecurityStartTLS, "STARTTLS"},
		{model.EmailSecurityNone, "DATA"},
		{model.EmailSecurityNone, "punto final"},
	}
	for _, tc := range cases {
		t.Run(tc.security+" "+tc.hangAt, func(t *testing.T) {
			t.Parallel()
			port, reached := silentServer(t, tc.hangAt)
			dest := emailDest(model.EmailConfig{
				Host: "127.0.0.1", Port: port, Security: tc.security,
				From: "ops@example.com", To: []string{"alice@example.com"},
			}, "")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				done <- NewShoutrrrSender(Options{Timeout: 10 * time.Second}).Send(ctx, Request{Destination: dest, Title: "T", Message: "M"})
			}()
			select {
			case <-reached:
			case err := <-done:
				t.Fatalf("Send terminó antes de que el servidor callara: %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("el servidor falso no llegó al punto de bloqueo")
			}

			start := time.Now()
			cancel()
			select {
			case err := <-done:
				if elapsed := time.Since(start); err == nil || elapsed >= time.Second {
					t.Fatalf("L12: Send devolvió %v tras %v", err, elapsed)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("L12: Send sigue bloqueado 3s después de cancelar")
			}
		})
	}
}
