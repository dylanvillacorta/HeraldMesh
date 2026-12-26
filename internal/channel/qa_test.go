package channel

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

type trackingSMTP struct {
	mu          sync.Mutex
	rcptCode    map[string]string
	mailCode    string
	dataCode    string
	dataEndCode string
	authCode    string
	quitCode    string
	ehloCode    string
	noStartTLS  bool
	rcptCalls   map[string]int
	delivered   map[string]int
	authLines   []string
	subjects    []string
	fromNames   []string
}

func newTrackingSMTP() *trackingSMTP {
	return &trackingSMTP{
		rcptCode:  make(map[string]string),
		rcptCalls: make(map[string]int),
		delivered: make(map[string]int),
	}
}

func (f *trackingSMTP) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	c, s := net.Pipe()
	go f.serve(s)
	return c, nil
}

func (f *trackingSMTP) serve(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	send := func(line string) {
		_, _ = fmt.Fprintf(w, "%s\r\n", line)
		_ = w.Flush()
	}

	send("220 fake.local ESMTP")
	var currentRcpt string
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		upper := strings.ToUpper(line)
		switch {
		case strings.HasPrefix(upper, "EHLO") || strings.HasPrefix(upper, "HELO"):
			f.mu.Lock()
			ehlo := f.ehloCode
			noST := f.noStartTLS
			f.mu.Unlock()
			if ehlo != "" {
				send(ehlo)
				continue
			}
			send("250-fake.local")
			if !noST {
				send("250-STARTTLS")
			}
			send("250 AUTH PLAIN")
		case strings.HasPrefix(upper, "AUTH PLAIN"):
			f.mu.Lock()
			f.authLines = append(f.authLines, line)
			code := f.authCode
			f.mu.Unlock()
			if code != "" {
				send(code)
			} else {
				send("235 OK")
			}
		case strings.HasPrefix(upper, "MAIL FROM:"):
			f.mu.Lock()
			code := f.mailCode
			f.mu.Unlock()
			if code != "" {
				send(code)
			} else {
				send("250 OK")
			}
		case strings.HasPrefix(upper, "RCPT TO:"):
			addr := strings.Trim(strings.TrimSpace(line[len("RCPT TO:"):]), "<>")
			currentRcpt = addr
			f.mu.Lock()
			f.rcptCalls[addr]++
			code := f.rcptCode[addr]
			f.mu.Unlock()
			if code != "" {
				send(code)
			} else {
				send("250 OK")
			}
		case upper == "DATA":
			f.mu.Lock()
			code := f.dataCode
			f.mu.Unlock()
			if code != "" {
				send(code)
				continue
			}
			send("354 End data with <CR><LF>.<CR><LF>")
			var raw strings.Builder
			for {
				dl, err := r.ReadString('\n')
				if err != nil {
					return
				}
				if strings.TrimRight(dl, "\r\n") == "." {
					break
				}
				raw.WriteString(dl)
			}
			msg := raw.String()
			f.mu.Lock()
			endCode := f.dataEndCode
			if endCode == "" {
				f.delivered[currentRcpt]++
			}
			for _, h := range strings.Split(msg, "\n") {
				h = strings.TrimRight(h, "\r")
				if h == "" {
					break
				}
				if strings.HasPrefix(h, "Subject: ") {
					f.subjects = append(f.subjects, strings.TrimPrefix(h, "Subject: "))
				}
				if strings.HasPrefix(h, "From: ") {
					f.fromNames = append(f.fromNames, strings.TrimPrefix(h, "From: "))
				}
			}
			f.mu.Unlock()
			if endCode != "" {
				send(endCode)
			} else {
				send("250 Queued")
			}
		case upper == "RSET":
			send("250 OK")
		case upper == "QUIT":
			f.mu.Lock()
			code := f.quitCode
			f.mu.Unlock()
			if code != "" {
				send(code)
			} else {
				send("221 Bye")
			}
			return
		default:
			send("500 Unknown command")
		}
	}
}

// Hallazgo 21 (E6): en el mismo nodo, un reintento de correo con varios destinatarios
// no debe repetir a los que ya recibieron ni a los que tuvieron error definitivo.
func TestQA_EmailMultiRecipientResume_E6(t *testing.T) {
	srv := newTrackingSMTP()
	srv.rcptCode["perm@example.com"] = "550 User unknown"
	srv.rcptCode["temp@example.com"] = "450 Try again later"

	sender := NewShoutrrrSender(Options{DialContext: srv.dial})
	dest := emailDest(model.EmailConfig{
		Host:     "localhost",
		Port:     2525,
		Security: model.EmailSecurityNone,
		From:     "ops@example.com",
		To:       []string{"ok@example.com", "perm@example.com", "temp@example.com"},
	}, "")

	resume := &ResumeState{}
	req := Request{Destination: dest, Message: "hola", Resume: resume}

	// Intento 1: ok=250, perm=550, temp=450 -> temporal.
	err := sender.Send(context.Background(), req)
	var se *SendError
	if !errors.As(err, &se) || se.Kind != ErrorTemporary {
		t.Fatalf("attempt 1: expected temporary error, got %v", err)
	}

	// Intento 2: temp ahora responde 250. No debe reintentar ni ok ni perm.
	srv.mu.Lock()
	delete(srv.rcptCode, "temp@example.com")
	srv.mu.Unlock()

	err = sender.Send(context.Background(), req)
	if !errors.As(err, &se) || se.Kind != ErrorPermanent {
		t.Fatalf("attempt 2: expected permanent error (from perm@example.com), got %v", err)
	}
	if !strings.Contains(se.Message, "perm@example.com") {
		t.Fatalf("attempt 2: expected perm@example.com in error detail, got %q", se.Message)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.rcptCalls["ok@example.com"] != 1 {
		t.Fatalf("ok@example.com contacted %d times, want 1", srv.rcptCalls["ok@example.com"])
	}
	if srv.rcptCalls["perm@example.com"] != 1 {
		t.Fatalf("perm@example.com contacted %d times, want 1", srv.rcptCalls["perm@example.com"])
	}
	if srv.rcptCalls["temp@example.com"] != 2 {
		t.Fatalf("temp@example.com contacted %d times, want 2", srv.rcptCalls["temp@example.com"])
	}
	if srv.delivered["ok@example.com"] != 1 || srv.delivered["temp@example.com"] != 1 {
		t.Fatalf("unexpected deliveries: %+v", srv.delivered)
	}
}

// Hallazgo 21 (E6): si el único fallido era temporal y en el reintento pasa, debe terminar OK
// sin reenviar a quien ya lo recibió.
func TestQA_EmailMultiRecipientResumeSucceeds_E6(t *testing.T) {
	srv := newTrackingSMTP()
	srv.rcptCode["b@example.com"] = "451 Try later"

	sender := NewShoutrrrSender(Options{DialContext: srv.dial})
	dest := emailDest(model.EmailConfig{
		Host:     "localhost",
		Port:     2525,
		Security: model.EmailSecurityNone,
		From:     "ops@example.com",
		To:       []string{"a@example.com", "b@example.com"},
	}, "")

	resume := &ResumeState{}
	req := Request{Destination: dest, Message: "hola", Resume: resume}

	if err := sender.Send(context.Background(), req); err == nil {
		t.Fatal("attempt 1 should fail temporarily")
	}
	srv.mu.Lock()
	delete(srv.rcptCode, "b@example.com")
	srv.mu.Unlock()

	if err := sender.Send(context.Background(), req); err != nil {
		t.Fatalf("attempt 2 should succeed, got %v", err)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.delivered["a@example.com"] != 1 || srv.delivered["b@example.com"] != 1 {
		t.Fatalf("expected exactly 1 delivery each, got %+v", srv.delivered)
	}
}

// Hallazgo 22 (E4): SplitTelegramUTF16 y sendTelegram no deben enviar partes formadas
// solo por espacios o saltos de línea (Telegram responde 400).
func TestQA_TelegramNoBlankParts_E4(t *testing.T) {
	const token = "123456:ABCDEF_secret-token"
	var mu sync.Mutex
	var received []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Text string `json:"text"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if strings.TrimSpace(body.Text) == "" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"ok":false,"error_code":400,"description":"Bad Request: message text is empty"}`)
			return
		}
		mu.Lock()
		received = append(received, body.Text)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true,"result":{}}`)
	}))
	defer srv.Close()

	// Texto con un bloque largo de solo espacios y saltos de línea que provoca una parte vacía al partir.
	msg := strings.Repeat("a", 100) + "\n" + strings.Repeat(" ", 4096) + "\n" + strings.Repeat("\n", 20) + "fin"
	parts := SplitTelegramUTF16(msg, TelegramMaxUTF16)
	for i, p := range parts {
		if strings.TrimSpace(p) == "" {
			t.Fatalf("SplitTelegramUTF16 produced blank part at index %d: %q", i, p)
		}
	}

	sender := NewShoutrrrSender(Options{
		HTTPClient:     srv.Client(),
		TelegramAPIURL: srv.URL,
	})
	if err := sender.Send(context.Background(), Request{
		Destination: telegramDest("-1001", token),
		Message:     msg,
	}); err != nil {
		t.Fatalf("sendTelegram failed on whitespace-heavy long message: %v", err)
	}
	if len(received) == 0 {
		t.Fatal("expected at least one non-blank part to be delivered")
	}
}

// Caso real de Shoutrrr Telegram: HTTP 200 con {"ok":false,"error_code":400|429,...}.
func TestQA_TelegramHTTP200ErrorBody_E2_E3(t *testing.T) {
	const token = "123456:ABCDEF_secret-token"
	t.Run("200 con error_code 403 => definitivo", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"ok":false,"error_code":403,"description":"Forbidden: bot was blocked by the user"}`)
		}))
		defer srv.Close()

		sender := NewShoutrrrSender(Options{
			HTTPClient:     srv.Client(),
			TelegramAPIURL: srv.URL,
		})
		err := sender.Send(context.Background(), Request{
			Destination: telegramDest("-1001", token),
			Message:     "hola",
		})
		var se *SendError
		if !errors.As(err, &se) || se.Kind != ErrorPermanent {
			t.Fatalf("expected permanent error for ok=false error_code=403, got %v", err)
		}
	})

	t.Run("200 con error_code 429 y retry_after => temporal con RetryAfter", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"ok":false,"error_code":429,"description":"Too Many Requests","parameters":{"retry_after":23}}`)
		}))
		defer srv.Close()

		sender := NewShoutrrrSender(Options{
			HTTPClient:     srv.Client(),
			TelegramAPIURL: srv.URL,
		})
		err := sender.Send(context.Background(), Request{
			Destination: telegramDest("-1001", token),
			Message:     "hola",
		})
		var se *SendError
		if !errors.As(err, &se) || se.Kind != ErrorTemporary || se.RetryAfter != 23*time.Second {
			t.Fatalf("expected temporary error with RetryAfter=23s, got %#v (%v)", se, err)
		}
	})
}

// Verificación real contra Shoutrrr SMTP: AUTH PLAIN y asunto con caracteres especiales.
func TestQA_EmailSpecialCharsRoundTrip(t *testing.T) {
	srv := newTrackingSMTP()
	sender := NewShoutrrrSender(Options{DialContext: srv.dial})

	const user = "user@dom:1+a&b"
	const pass = "p@ss:w/rd?a=1&b=2#3%4+5"
	dest := emailDest(model.EmailConfig{
		Host:     "localhost",
		Port:     2525,
		Security: model.EmailSecurityNone,
		Username: user,
		From:     "ops@example.com",
		FromName: "Ops & Alertas = 100%",
		To:       []string{"alice@example.com"},
	}, pass)

	err := sender.Send(context.Background(), Request{
		Destination: dest,
		Title:       "Alerta: 100% cpu + mem & disco = crítico",
		Message:     "Cuerpo",
	})
	if err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.authLines) != 1 {
		t.Fatalf("expected 1 AUTH PLAIN, got %d", len(srv.authLines))
	}
	b64 := strings.TrimPrefix(srv.authLines[0], "AUTH PLAIN ")
	decoded, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		t.Fatalf("decode AUTH PLAIN: %v", err)
	}
	wantAuth := "\x00" + user + "\x00" + pass
	if string(decoded) != wantAuth {
		t.Fatalf("AUTH PLAIN mismatch: got %q, want %q", string(decoded), wantAuth)
	}
	dec := new(mime.WordDecoder)
	subj, err := dec.DecodeHeader(srv.subjects[0])
	if err != nil {
		subj = srv.subjects[0]
	}
	if subj != "Alerta: 100% cpu + mem & disco = crítico" {
		t.Fatalf("subject mismatch: got %q", subj)
	}
}

// Verificación real contra Shoutrrr SMTP de todos los códigos clave (E2).
func TestQA_SMTPRealClassification_E2(t *testing.T) {
	cases := []struct {
		name     string
		setup    func(s *trackingSMTP)
		security string
		wantKind ErrorKind
	}{
		{"421 en EHLO => temporal", func(s *trackingSMTP) { s.ehloCode = "421 Service not available" }, model.EmailSecurityNone, ErrorTemporary},
		{"450 en MAIL FROM => temporal", func(s *trackingSMTP) { s.mailCode = "450 Busy" }, model.EmailSecurityNone, ErrorTemporary},
		{"550 en MAIL FROM => definitivo", func(s *trackingSMTP) { s.mailCode = "550 Sender rejected" }, model.EmailSecurityNone, ErrorPermanent},
		{"454 en AUTH => temporal", func(s *trackingSMTP) { s.authCode = "454 Temporary auth failure" }, model.EmailSecurityNone, ErrorTemporary},
		{"535 en AUTH => definitivo", func(s *trackingSMTP) { s.authCode = "535 Bad credentials" }, model.EmailSecurityNone, ErrorPermanent},
		{"451 en DATA => temporal", func(s *trackingSMTP) { s.dataCode = "451 Local error" }, model.EmailSecurityNone, ErrorTemporary},
		{"554 en DATA fin => definitivo", func(s *trackingSMTP) { s.dataEndCode = "554 Transaction failed" }, model.EmailSecurityNone, ErrorPermanent},
		{"452 en DATA fin => temporal", func(s *trackingSMTP) { s.dataEndCode = "452 Insufficient storage" }, model.EmailSecurityNone, ErrorTemporary},
		{"STARTTLS ausente requerido => temporal", func(s *trackingSMTP) { s.noStartTLS = true }, model.EmailSecurityStartTLS, ErrorTemporary},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newTrackingSMTP()
			tc.setup(srv)
			sender := NewShoutrrrSender(Options{DialContext: srv.dial})
			user := ""
			pass := ""
			if strings.Contains(tc.name, "AUTH") {
				user = "ops"
				pass = "SuperSecretPW!#"
			}
			dest := emailDest(model.EmailConfig{
				Host:     "localhost",
				Port:     2525,
				Security: tc.security,
				Username: user,
				From:     "ops@example.com",
				To:       []string{"alice@example.com"},
			}, pass)
			err := sender.Send(context.Background(), Request{Destination: dest, Message: "hola"})
			var se *SendError
			if !errors.As(err, &se) {
				t.Fatalf("expected *SendError, got %T: %v", err, err)
			}
			if se.Kind != tc.wantKind {
				t.Fatalf("got kind %q, want %q (msg=%q)", se.Kind, tc.wantKind, se.Message)
			}
			if pass != "" && strings.Contains(se.Message, pass) {
				t.Fatalf("password leaked: %q", se.Message)
			}
		})
	}
}
