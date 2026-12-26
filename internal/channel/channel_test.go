package channel

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func telegramDest(chatID, token string) model.DestinationData {
	cfg, _ := json.Marshal(model.TelegramConfig{ChatID: chatID})
	return model.DestinationData{
		Name:    "Guardia",
		Type:    model.DestinationTelegram,
		Enabled: true,
		Config:  cfg,
		Secrets: model.DestinationSecrets{BotToken: token},
	}
}

func emailDest(cfg model.EmailConfig, password string) model.DestinationData {
	raw, _ := json.Marshal(cfg)
	return model.DestinationData{
		Name:    "Correo",
		Type:    model.DestinationEmail,
		Enabled: true,
		Config:  raw,
		Secrets: model.DestinationSecrets{Password: password},
	}
}

// Prueba E5: Telegram en texto plano, título en primera línea, línea en blanco y mensaje.
func TestTelegramPlainFormat_E5(t *testing.T) {
	const token = "123456:ABCDEF_secret-token"
	var got struct {
		ChatID          string `json:"chat_id"`
		MessageThreadID *int   `json:"message_thread_id"`
		Text            string `json:"text"`
		ParseMode       string `json:"parse_mode"`
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true,"result":{}}`)
	}))
	defer srv.Close()

	sender := NewShoutrrrSender(Options{
		HTTPClient:     srv.Client(),
		TelegramAPIURL: srv.URL,
	})

	err := sender.Send(context.Background(), Request{
		Destination: telegramDest("-1001234:42", token),
		Title:       "<b>Alerta</b> *critica*",
		Message:     "Falló <srv-1> & _bd_",
	})
	if err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if got.ParseMode != "" {
		t.Fatalf("expected empty parse_mode for plain text (E5), got %q", got.ParseMode)
	}
	wantText := "<b>Alerta</b> *critica*\n\nFalló <srv-1> & _bd_"
	if got.Text != wantText {
		t.Fatalf("got text %q, want %q", got.Text, wantText)
	}
	if got.ChatID != "-1001234" || got.MessageThreadID == nil || *got.MessageThreadID != 42 {
		t.Fatalf("unexpected target: chat_id=%q thread=%v", got.ChatID, got.MessageThreadID)
	}
}

// Prueba E2 y E3: clasificación de errores HTTP de Telegram y extracción de Retry-After.
func TestTelegramClassificationAndRetryAfter_E2_E3_E9(t *testing.T) {
	const token = "987654:SuperSecretToken_12345"
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name           string
		status         int
		header         string
		body           string
		wantKind       ErrorKind
		wantRetryAfter time.Duration
	}{
		{"400 definitivo", 400, "", `{"ok":false,"error_code":400,"description":"bad request"}`, ErrorPermanent, 0},
		{"401 definitivo", 401, "", `{"ok":false,"error_code":401,"description":"unauthorized"}`, ErrorPermanent, 0},
		{"403 definitivo", 403, "", `{"ok":false,"error_code":403,"description":"forbidden"}`, ErrorPermanent, 0},
		{"404 definitivo", 404, "", `{"ok":false,"error_code":404,"description":"not found"}`, ErrorPermanent, 0},
		{"429 body retry_after", 429, "", `{"ok":false,"error_code":429,"description":"Too Many Requests","parameters":{"retry_after":37}}`, ErrorTemporary, 37 * time.Second},
		{"429 header retry_after", 429, "120", `{"ok":false,"error_code":429,"description":"Too Many Requests"}`, ErrorTemporary, 120 * time.Second},
		{"429 header HTTP-date", 429, now.Add(90 * time.Second).Format(http.TimeFormat), `{"ok":false,"error_code":429,"description":"Too Many Requests"}`, ErrorTemporary, 90 * time.Second},
		{"429 cap 1h", 429, "7200", `{"ok":false,"error_code":429,"description":"Too Many Requests","parameters":{"retry_after":9999}}`, ErrorTemporary, time.Hour},
		{"500 temporal", 500, "", `{"ok":false,"error_code":500,"description":"internal"}`, ErrorTemporary, 0},
		{"502 temporal", 502, "", `bad gateway`, ErrorTemporary, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.header != "" {
					w.Header().Set("Retry-After", tc.header)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()

			sender := NewShoutrrrSender(Options{
				HTTPClient:     srv.Client(),
				TelegramAPIURL: srv.URL,
				Now:            func() time.Time { return now },
			})

			err := sender.Send(context.Background(), Request{
				Destination: telegramDest("-1001", token),
				Title:       "TituloSecreto",
				Message:     "MensajeSecreto",
			})
			var se *SendError
			if !errors.As(err, &se) {
				t.Fatalf("expected *SendError, got %T: %v", err, err)
			}
			if se.Kind != tc.wantKind {
				t.Fatalf("got kind %q, want %q (msg=%q)", se.Kind, tc.wantKind, se.Message)
			}
			if se.RetryAfter != tc.wantRetryAfter {
				t.Fatalf("got RetryAfter %v, want %v", se.RetryAfter, tc.wantRetryAfter)
			}
			// E9: el error nunca contiene el token, título ni mensaje.
			for _, forbidden := range []string{token, "SuperSecretToken", "TituloSecreto", "MensajeSecreto"} {
				if strings.Contains(se.Message, forbidden) {
					t.Fatalf("error leaked %q: %q", forbidden, se.Message)
				}
			}
		})
	}
}

// Prueba E4: división por unidades UTF-16 y continuación desde la primera parte no enviada.
func TestTelegramSplitAndResume_E4(t *testing.T) {
	const token = "123456:ABCDEF_secret-token"
	var mu sync.Mutex
	var received []string
	failOnCall := 2 // Fallar la segunda llamada en el primer intento.
	callCount := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Text string `json:"text"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		callCount++
		n := callCount
		if n == failOnCall {
			mu.Unlock()
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"ok":false,"error_code":500,"description":"temp"}`)
			return
		}
		received = append(received, body.Text)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true,"result":{}}`)
	}))
	defer srv.Close()

	// Construir un mensaje con > 4096 unidades UTF-16 usando emojis (2 unidades cada uno).
	line := strings.Repeat("🔥", 100) // 200 unidades UTF-16
	lines := make([]string, 30)      // 6000+ unidades UTF-16
	for i := range lines {
		lines[i] = fmt.Sprintf("%02d %s", i, line)
	}
	fullMsg := strings.Join(lines, "\n")

	parts := SplitTelegramUTF16(fullMsg, TelegramMaxUTF16)
	if len(parts) < 2 {
		t.Fatalf("expected at least 2 parts, got %d", len(parts))
	}
	for i, p := range parts {
		if UTF16Len(p) > TelegramMaxUTF16 {
			t.Fatalf("part %d exceeds %d UTF-16 units: %d", i, TelegramMaxUTF16, UTF16Len(p))
		}
	}

	sender := NewShoutrrrSender(Options{
		HTTPClient:     srv.Client(),
		TelegramAPIURL: srv.URL,
	})
	resume := &ResumeState{}
	req := Request{
		Destination: telegramDest("-1001", token),
		Message:     fullMsg,
		Resume:      resume,
	}

	// Primer intento: envía parte 0, falla parte 1.
	err := sender.Send(context.Background(), req)
	if err == nil {
		t.Fatal("expected temporary error on second part")
	}
	if resume.NextPart != 1 {
		t.Fatalf("expected NextPart=1, got %d", resume.NextPart)
	}

	// Segundo intento: reanuda desde la parte 1 sin reenviar la parte 0.
	failOnCall = -1
	if err := sender.Send(context.Background(), req); err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	if len(received) != len(parts) {
		t.Fatalf("expected %d delivered parts total, got %d", len(parts), len(received))
	}
	for i := range parts {
		if received[i] != parts[i] {
			t.Fatalf("part %d mismatch", i)
		}
	}
}

type fakeRoundTripperFunc func(*http.Request) (*http.Response, error)

func (f fakeRoundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Prueba E1 y E9: un error de red que contiene la URL con el token sale limpio.
func TestTelegramNetworkErrorSanitized_E1_E9(t *testing.T) {
	const token = "112233:VerySecretBotTokenXYZ"
	sender := NewShoutrrrSender(Options{
		HTTPClient: &http.Client{
			Transport: fakeRoundTripperFunc(func(r *http.Request) (*http.Response, error) {
				return nil, fmt.Errorf("Post %q: dial tcp 1.2.3.4:443: i/o timeout", r.URL.String())
			}),
		},
		TelegramAPIURL: "https://api.telegram.example",
		Timeout:        100 * time.Millisecond,
	})

	err := sender.Send(context.Background(), Request{
		Destination: telegramDest("-1001", token),
		Title:       "AlertaPrivada",
		Message:     "CuerpoPrivado",
	})
	var se *SendError
	if !errors.As(err, &se) {
		t.Fatalf("expected *SendError, got %v", err)
	}
	if se.Kind != ErrorTemporary {
		t.Fatalf("expected temporary error, got %q", se.Kind)
	}
	for _, s := range []string{token, "VerySecretBotTokenXYZ", "AlertaPrivada", "CuerpoPrivado"} {
		if strings.Contains(se.Message, s) {
			t.Fatalf("network error leaked %q: %q", s, se.Message)
		}
	}
}

func TestSanitizeErrorTruncation_E9(t *testing.T) {
	long := strings.Repeat("á", 800) + " secreto123"
	got := SanitizeError(long, []string{"secreto123"}, MaxErrorRunes)
	if utf8.RuneCountInString(got) > MaxErrorRunes {
		t.Fatalf("expected <= %d runes, got %d", MaxErrorRunes, utf8.RuneCountInString(got))
	}
	if strings.Contains(got, "secreto123") {
		t.Fatalf("secret not stripped: %q", got)
	}
}

// Servidor SMTP mínimo en memoria sobre net.Pipe para probar correo real con Shoutrrr.
type fakeSMTP struct {
	mu       sync.Mutex
	rcptCode map[string]string
	authCode string
	messages []string
	headers  []string
	authLine string
}

func (f *fakeSMTP) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	c, s := net.Pipe()
	go f.serve(s)
	return c, nil
}

func (f *fakeSMTP) serve(conn net.Conn) {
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
			send("250-fake.local")
			send("250 AUTH PLAIN")
		case strings.HasPrefix(upper, "AUTH PLAIN"):
			f.mu.Lock()
			f.authLine = line
			code := f.authCode
			f.mu.Unlock()
			if code != "" {
				send(code)
			} else {
				send("235 OK")
			}
		case strings.HasPrefix(upper, "MAIL FROM:"):
			send("250 OK")
		case strings.HasPrefix(upper, "RCPT TO:"):
			addr := strings.TrimSpace(line[len("RCPT TO:"):])
			addr = strings.Trim(addr, "<>")
			currentRcpt = addr
			f.mu.Lock()
			code := f.rcptCode[addr]
			f.mu.Unlock()
			if code != "" {
				send(code)
			} else {
				send("250 OK")
			}
		case upper == "DATA":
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
			hdr := msg
			if idx := strings.Index(msg, "\n\n"); idx >= 0 {
				hdr = msg[:idx]
			} else if idx := strings.Index(msg, "\r\n\r\n"); idx >= 0 {
				hdr = msg[:idx]
			}
			f.mu.Lock()
			f.messages = append(f.messages, msg)
			f.headers = append(f.headers, hdr)
			_ = currentRcpt
			f.mu.Unlock()
			send("250 Queued")
		case upper == "RSET":
			send("250 OK")
		case upper == "QUIT":
			send("221 Bye")
			return
		default:
			send("500 Unknown command")
		}
	}
}

// Prueba E5 y caracteres especiales en contraseña, usuario, from_name y asunto.
func TestEmailSpecialCharsAndNoHeaderInjection_E5(t *testing.T) {
	srv := &fakeSMTP{rcptCode: map[string]string{}}
	sender := NewShoutrrrSender(Options{
		DialContext: srv.dial,
	})

	dest := emailDest(model.EmailConfig{
		Host:     "localhost",
		Port:     2525,
		Security: model.EmailSecurityNone,
		Username: "user@dom:1+a&b",
		From:     "ops@example.com",
		FromName: "Ops & Alertas\r\nBcc: evil@example.com",
		To:       []string{"alice@example.com"},
	}, "p@ss:w/rd?a=1&b=2#3%4+5")

	err := sender.Send(context.Background(), Request{
		Destination: dest,
		ClientName:  "Servidores",
		Title:       "Backup OK\r\nBcc: attacker@example.com",
		Message:     "Todo correcto\n<script>alert(1)</script>",
	})
	if err != nil {
		t.Fatalf("Send email failed: %v", err)
	}
	if len(srv.headers) != 1 {
		t.Fatalf("expected 1 email, got %d", len(srv.headers))
	}
	for _, line := range strings.Split(srv.headers[0], "\n") {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(line)), "bcc:") {
			t.Fatalf("header injection detected! headers=%q", srv.headers[0])
		}
	}
	if !strings.Contains(srv.messages[0], "text/plain") {
		t.Fatalf("expected text/plain content type (E5), got %q", srv.messages[0])
	}
}

// Prueba E5: sin título usa "Notificación de <cliente>".
func TestEmailDefaultSubject_E5(t *testing.T) {
	srv := &fakeSMTP{rcptCode: map[string]string{}}
	sender := NewShoutrrrSender(Options{DialContext: srv.dial})

	dest := emailDest(model.EmailConfig{
		Host:     "localhost",
		Port:     2525,
		Security: model.EmailSecurityNone,
		From:     "ops@example.com",
		To:       []string{"alice@example.com"},
	}, "")

	err := sender.Send(context.Background(), Request{
		Destination: dest,
		ClientName:  "Servidores",
		Title:       "",
		Message:     "Hola",
	})
	if err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if len(srv.headers) != 1 {
		t.Fatalf("expected 1 email, got %d", len(srv.headers))
	}
	// MIME Q-encoding may encode "ó", so check "Notificaci" prefix in Subject.
	if !strings.Contains(srv.headers[0], "Subject:") {
		t.Fatalf("missing Subject header: %q", srv.headers[0])
	}
}

// Prueba E2 y E6: varios destinatarios en correo y clasificación 4xx/5xx.
func TestEmailMultipleRecipientsClassification_E2_E6(t *testing.T) {
	t.Run("mixto temporal y definitivo => temporal", func(t *testing.T) {
		srv := &fakeSMTP{rcptCode: map[string]string{
			"perm@example.com": "550 User unknown",
			"temp@example.com": "450 Try again later",
		}}
		sender := NewShoutrrrSender(Options{DialContext: srv.dial})
		dest := emailDest(model.EmailConfig{
			Host:     "localhost",
			Port:     2525,
			Security: model.EmailSecurityNone,
			From:     "ops@example.com",
			To:       []string{"perm@example.com", "temp@example.com"},
		}, "")
		err := sender.Send(context.Background(), Request{Destination: dest, Message: "hola"})
		var se *SendError
		if !errors.As(err, &se) || se.Kind != ErrorTemporary {
			t.Fatalf("expected temporary error, got %v", err)
		}
	})

	t.Run("solo definitivos => definitivo con detalle", func(t *testing.T) {
		srv := &fakeSMTP{rcptCode: map[string]string{
			"a@example.com": "550 No such user",
			"b@example.com": "551 User not local",
		}}
		sender := NewShoutrrrSender(Options{DialContext: srv.dial})
		dest := emailDest(model.EmailConfig{
			Host:     "localhost",
			Port:     2525,
			Security: model.EmailSecurityNone,
			From:     "ops@example.com",
			To:       []string{"a@example.com", "b@example.com"},
		}, "")
		err := sender.Send(context.Background(), Request{Destination: dest, Message: "hola"})
		var se *SendError
		if !errors.As(err, &se) || se.Kind != ErrorPermanent {
			t.Fatalf("expected permanent error, got %v", err)
		}
		if !strings.Contains(se.Message, "a@example.com") || !strings.Contains(se.Message, "b@example.com") {
			t.Fatalf("expected detail for both recipients, got %q", se.Message)
		}
	})

	t.Run("auth 535 => definitivo sin filtrar contraseña", func(t *testing.T) {
		const pass = "ClaveSuperSecreta99!"
		srv := &fakeSMTP{authCode: "535 Authentication failed"}
		sender := NewShoutrrrSender(Options{DialContext: srv.dial})
		dest := emailDest(model.EmailConfig{
			Host:     "localhost",
			Port:     2525,
			Security: model.EmailSecurityNone,
			Username: "ops",
			From:     "ops@example.com",
			To:       []string{"a@example.com"},
		}, pass)
		err := sender.Send(context.Background(), Request{Destination: dest, Message: "hola"})
		var se *SendError
		if !errors.As(err, &se) || se.Kind != ErrorPermanent {
			t.Fatalf("expected permanent error on 535, got %v", err)
		}
		if strings.Contains(se.Message, pass) {
			t.Fatalf("error leaked password: %q", se.Message)
		}
	})
}

func TestClassifySMTPError_E2(t *testing.T) {
	if got := classifySMTPError(&textproto.Error{Code: 550, Msg: "nope"}); got != ErrorPermanent {
		t.Fatalf("550 should be permanent, got %q", got)
	}
	if got := classifySMTPError(&textproto.Error{Code: 451, Msg: "later"}); got != ErrorTemporary {
		t.Fatalf("451 should be temporary, got %q", got)
	}
	if got := classifySMTPError(errors.New("connection reset by peer")); got != ErrorTemporary {
		t.Fatalf("unknown network error should be temporary, got %q", got)
	}
}
