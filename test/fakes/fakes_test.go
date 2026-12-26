package main

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nicholas-fedor/shoutrrr/pkg/services/chat/telegram"
	"github.com/nicholas-fedor/shoutrrr/pkg/services/email/smtp"
	"github.com/nicholas-fedor/shoutrrr/pkg/types"
)

func startTestFakes(t *testing.T) (state *fakeState, tgURL string, smtpTLSAddr string, smtpStartTLSAddr string, caPEM []byte, cleanup func()) {
	t.Helper()

	certDir := t.TempDir()
	tlsCfg, ca, err := generateCerts([]string{"api.telegram.org", "smtp.lab", "localhost", "127.0.0.1"}, certDir)
	if err != nil {
		t.Fatalf("generateCerts: %v", err)
	}
	if _, err := os.Stat(filepath.Join(certDir, "ca.crt")); err != nil {
		t.Fatalf("ca.crt no existe: %v", err)
	}

	state = newFakeState(2 * time.Second)

	tgLn, err := tls.Listen("tcp", "127.0.0.1:0", tlsCfg)
	if err != nil {
		t.Fatalf("listen telegram: %v", err)
	}
	tgSrv := &http.Server{Handler: &telegramHandler{state: state}}
	go func() { _ = tgSrv.Serve(tgLn) }()

	tlsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen smtp tls: %v", err)
	}
	go func() { _ = (&smtpServer{state: state, tlsConfig: tlsCfg, implicit: true}).serve(tlsLn) }()

	startTLSLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen smtp starttls: %v", err)
	}
	go func() { _ = (&smtpServer{state: state, tlsConfig: tlsCfg, implicit: false}).serve(startTLSLn) }()

	cleanup = func() {
		_ = tgSrv.Close()
		_ = tlsLn.Close()
		_ = startTLSLn.Close()
	}
	return state, "https://" + tgLn.Addr().String(), tlsLn.Addr().String(), startTLSLn.Addr().String(), ca, cleanup
}

func TestShoutrrrTelegramProtocol(t *testing.T) {
	state, tgURL, _, _, caPEM, cleanup := startTestFakes(t)
	defer cleanup()

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("no se pudo agregar CA")
	}

	token := "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"
	newTG := func(t *testing.T) *telegram.Service {
		t.Helper()
		svc := &telegram.Service{}
		rawURL := "telegram://" + token + "@telegram/?chats=-1001234&notification=yes&apiurl=" + url.QueryEscape(tgURL) + "&skiptlsverify=yes"
		u, err := url.Parse(rawURL)
		if err != nil {
			t.Fatalf("url.Parse: %v", err)
		}
		if err := svc.Initialize(u, log.New(io.Discard, "", 0)); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		return svc
	}

	// Caso OK
	svc := newTG(t)
	if err := svc.Send("Mensaje con tildes: acción", nil); err != nil {
		t.Fatalf("Send OK falló: %v", err)
	}
	msgs := state.listMessages("telegram", token, "-1001234")
	if len(msgs) != 1 || !strings.Contains(msgs[0].Text, "acción") {
		t.Fatalf("mensaje inesperado: %+v", msgs)
	}

	// Errores 401, 429 con espera y 500
	cases := []struct {
		mode       string
		retryAfter int
		wantSubstr string
	}{
		{ModeUnauthorized, 0, "401"},
		{ModeRateLimited, 7, "429"},
		{ModeServerError, 0, "500"},
	}
	for _, tc := range cases {
		state.setRule(BehaviorRule{
			Channel:    "telegram",
			Credential: token,
			Mode:       tc.mode,
			RetryAfter: tc.retryAfter,
		})
		err := newTG(t).Send("prueba "+tc.mode, nil)
		if err == nil {
			t.Fatalf("esperaba error para modo %s, obtuvo nil", tc.mode)
		}
		if !strings.Contains(err.Error(), tc.wantSubstr) {
			t.Fatalf("modo %s: error %q no contiene %q", tc.mode, err.Error(), tc.wantSubstr)
		}
	}

	// Verificación directa del TLS con la CA generada y cabecera Retry-After en 429.
	state.setRule(BehaviorRule{
		Channel:    "telegram",
		Credential: token,
		Mode:       ModeRateLimited,
		RetryAfter: 9,
	})
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
	resp, err := client.Post(
		tgURL+"/bot"+token+"/sendMessage",
		"application/json",
		strings.NewReader(`{"chat_id":"-1001234","text":"hola"}`),
	)
	if err != nil {
		t.Fatalf("POST TLS directo falló: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status esperado 429, obtuvo %d", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") != "9" {
		t.Fatalf("Retry-After esperado 9, obtuvo %q", resp.Header.Get("Retry-After"))
	}
	var body struct {
		OK         bool `json:"ok"`
		ErrorCode  int  `json:"error_code"`
		Parameters struct {
			RetryAfter int `json:"retry_after"`
		} `json:"parameters"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decodificar JSON 429: %v", err)
	}
	if body.OK || body.ErrorCode != 429 || body.Parameters.RetryAfter != 9 {
		t.Fatalf("cuerpo 429 inesperado: %+v", body)
	}
}

func TestShoutrrrSMTPProtocol(t *testing.T) {
	state, _, tlsAddr, startTLSAddr, _, cleanup := startTestFakes(t)
	defer cleanup()

	_, tlsPort, _ := net.SplitHostPort(tlsAddr)
	_, startTLSPort, _ := net.SplitHostPort(startTLSAddr)

	newSMTP := func(t *testing.T, port, encryption string) *smtp.Service {
		t.Helper()
		svc := &smtp.Service{}
		q := url.Values{}
		q.Set("fromAddress", "avisos@lab.test")
		q.Set("toAddresses", "uno@lab.test,dos@lab.test")
		q.Set("auth", "Plain")
		q.Set("encryption", encryption)
		q.Set("skiptlsverify", "yes")
		if encryption == "ExplicitTLS" {
			q.Set("useStartTLS", "yes")
			q.Set("requirestarttls", "yes")
		}
		rawURL := "smtp://usuario:secreto@127.0.0.1:" + port + "/?" + q.Encode()
		u, err := url.Parse(rawURL)
		if err != nil {
			t.Fatalf("url.Parse: %v", err)
		}
		if err := svc.Initialize(u, log.New(io.Discard, "", 0)); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		return svc
	}

	// TLS implícito OK
	if err := newSMTP(t, tlsPort, "ImplicitTLS").Send("Cuerpo con ñ y á", &types.Params{"title": "Asunto con é"}); err != nil {
		t.Fatalf("SMTP ImplicitTLS falló: %v", err)
	}
	// STARTTLS OK
	if err := newSMTP(t, startTLSPort, "ExplicitTLS").Send("Cuerpo STARTTLS ó", &types.Params{"title": "Título í"}); err != nil {
		t.Fatalf("SMTP ExplicitTLS falló: %v", err)
	}

	msgs := state.listMessages("smtp", "secreto", "")
	if len(msgs) != 4 {
		t.Fatalf("esperaba 4 entregas SMTP (2 destinatarios x 2 envíos), obtuvo %d: %+v", len(msgs), msgs)
	}
	if msgs[0].Security != "tls" || msgs[0].Target != "uno@lab.test" || !strings.Contains(msgs[0].Subject, "é") || !strings.Contains(msgs[0].Text, "ñ") {
		t.Fatalf("primer mensaje SMTP inesperado: %+v", msgs[0])
	}
	if msgs[1].Security != "tls" || msgs[1].Target != "dos@lab.test" || !strings.Contains(msgs[1].Subject, "é") {
		t.Fatalf("segundo mensaje SMTP inesperado: %+v", msgs[1])
	}
	if msgs[2].Security != "starttls" || msgs[2].Target != "uno@lab.test" || !strings.Contains(msgs[2].Subject, "í") || !strings.Contains(msgs[2].Text, "ó") {
		t.Fatalf("tercer mensaje SMTP inesperado: %+v", msgs[2])
	}
	if msgs[3].Security != "starttls" || msgs[3].Target != "dos@lab.test" || !strings.Contains(msgs[3].Subject, "í") {
		t.Fatalf("cuarto mensaje SMTP inesperado: %+v", msgs[3])
	}

	// SMTP 4xx (temporal)
	state.setRule(BehaviorRule{Channel: "smtp", Credential: "secreto", Mode: ModeServerError, SMTPCode: 451})
	err := newSMTP(t, startTLSPort, "ExplicitTLS").Send("debe fallar 451", nil)
	if err == nil || !strings.Contains(err.Error(), "451") {
		t.Fatalf("esperaba error 451, obtuvo: %v", err)
	}

	// SMTP 5xx (definitivo)
	state.setRule(BehaviorRule{Channel: "smtp", Credential: "secreto", Mode: ModeUnauthorized, SMTPCode: 535})
	err = newSMTP(t, tlsPort, "ImplicitTLS").Send("debe fallar 535", nil)
	if err == nil || !strings.Contains(err.Error(), "535") {
		t.Fatalf("esperaba error 535, obtuvo: %v", err)
	}
}

func TestControlAPI(t *testing.T) {
	state := newFakeState(time.Second)
	srv := httptest.NewServer(newControlMux(state))
	defer srv.Close()

	// Salud
	resp, err := http.Get(srv.URL + "/health")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("health falló: %v %v", resp, err)
	}
	_ = resp.Body.Close()

	// Fijar comportamiento con count=1
	resp, err = http.Post(srv.URL+"/behavior", "application/json",
		strings.NewReader(`{"channel":"telegram","credential":"tok1","mode":"rate_limited","retry_after":3,"count":1}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /behavior falló: %v %v", resp, err)
	}
	_ = resp.Body.Close()

	if r := state.resolveRule("telegram", "tok1"); r.Mode != ModeRateLimited || r.RetryAfter != 3 {
		t.Fatalf("primera resolución inesperada: %+v", r)
	}
	if r := state.resolveRule("telegram", "tok1"); r.Mode != ModeOK {
		t.Fatalf("segunda resolución debía volver a ok: %+v", r)
	}

	// HTML index y borrado
	state.record(RecordedMessage{Channel: "telegram", Credential: "tok1", Target: "123", Text: "hola"})
	resp, err = http.Get(srv.URL + "/")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET / falló: %v %v", resp, err)
	}
	html, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(html), "hola") {
		t.Fatalf("HTML no contiene el mensaje recibido")
	}

	req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/messages", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /messages falló: %v %v", resp, err)
	}
	_ = resp.Body.Close()
	if len(state.listMessages("", "", "")) != 0 {
		t.Fatal("mensajes no se borraron")
	}

	// Validación y normalización en POST /behavior
	resp, err = http.Post(srv.URL+"/behavior", "application/json",
		strings.NewReader(`{"channel":"email","mode":"server_error","smtp_code":451}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /behavior email falló: %v %v", resp, err)
	}
	var setOut struct {
		Rule BehaviorRule `json:"rule"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&setOut); err != nil {
		t.Fatalf("decodificar respuesta /behavior: %v", err)
	}
	_ = resp.Body.Close()
	if setOut.Rule.Channel != "smtp" || setOut.Rule.Credential != "*" {
		t.Fatalf("POST /behavior devolvió regla sin normalizar: %+v", setOut.Rule)
	}

	resp, err = http.Post(srv.URL+"/behavior", "application/json",
		strings.NewReader(`{"channel":"smtp","mode":"server_error","smtp_code":999}`))
	if err != nil {
		t.Fatalf("POST /behavior smtp_code inválido: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("esperaba 400 para smtp_code=999, obtuvo %d", resp.StatusCode)
	}
}

func TestSMTPCountRuleNotConsumedTwiceByAuth(t *testing.T) {
	state, _, tlsAddr, _, _, cleanup := startTestFakes(t)
	defer cleanup()

	_, tlsPort, _ := net.SplitHostPort(tlsAddr)
	newSMTP := func() *smtp.Service {
		svc := &smtp.Service{}
		q := url.Values{}
		q.Set("fromAddress", "avisos@lab.test")
		q.Set("toAddresses", "uno@lab.test")
		q.Set("auth", "Plain")
		q.Set("encryption", "ImplicitTLS")
		q.Set("skiptlsverify", "yes")
		u, err := url.Parse("smtp://usuario:secreto@127.0.0.1:" + tlsPort + "/?" + q.Encode())
		if err != nil {
			t.Fatalf("url.Parse: %v", err)
		}
		if err := svc.Initialize(u, log.New(io.Discard, "", 0)); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		return svc
	}

	// Con count=1 en server_error (451), AUTH no debe consumir la regla antes de DATA.
	state.setRule(BehaviorRule{Channel: "smtp", Credential: "secreto", Mode: ModeServerError, SMTPCode: 451, Remaining: 1})
	err := newSMTP().Send("debe fallar una sola vez", nil)
	if err == nil || !strings.Contains(err.Error(), "451") {
		t.Fatalf("primer envío esperaba error 451 (count=1), obtuvo: %v", err)
	}
	if err := newSMTP().Send("segundo envio ok", nil); err != nil {
		t.Fatalf("segundo envío debía pasar tras agotarse count=1, obtuvo: %v", err)
	}
}

func TestSMTPStartTLSResetsState(t *testing.T) {
	_, _, _, startTLSAddr, caPEM, cleanup := startTestFakes(t)
	defer cleanup()

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)

	conn, err := net.DialTimeout("tcp", startTLSAddr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial starttls: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

	br := bufio.NewReader(conn)
	readReply := func() string {
		var out strings.Builder
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				t.Fatalf("leer respuesta SMTP: %v", err)
			}
			out.WriteString(line)
			if len(line) >= 4 && line[3] == ' ' {
				return out.String()
			}
		}
	}
	writeCmd := func(s string) {
		if _, err := conn.Write([]byte(s + "\r\n")); err != nil {
			t.Fatalf("escribir SMTP %q: %v", s, err)
		}
	}

	readReply() // 220
	writeCmd("EHLO cliente.test")
	readReply() // 250...
	writeCmd("MAIL FROM:<previo@lab.test>")
	readReply() // 250
	writeCmd("RCPT TO:<previo@lab.test>")
	readReply() // 250
	writeCmd("STARTTLS")
	if r := readReply(); !strings.HasPrefix(r, "220") {
		t.Fatalf("esperaba 220 Ready to start TLS, obtuvo: %q", r)
	}

	tlsConn := tls.Client(conn, &tls.Config{RootCAs: pool, ServerName: "smtp.lab"})
	if err := tlsConn.Handshake(); err != nil {
		t.Fatalf("handshake STARTTLS: %v", err)
	}
	conn = tlsConn
	br = bufio.NewReader(conn)
	writeCmd("DATA")
	reply := readReply()
	if !strings.HasPrefix(reply, "503") {
		t.Fatalf("tras STARTTLS el estado debía reiniciarse y DATA responder 503, obtuvo: %q", reply)
	}
}

func TestTelegramMessageTooLongAndRulePrecedence(t *testing.T) {
	state, tgURL, _, _, caPEM, cleanup := startTestFakes(t)
	defer cleanup()

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
	token := "123456:ABC-test-limit"

	// 4097 unidades UTF-16 (caracteres ASCII) debe devolver 400.
	longText := strings.Repeat("a", 4097)
	body, _ := json.Marshal(map[string]any{"chat_id": "-1001234", "text": longText})
	resp, err := client.Post(tgURL+"/bot"+token+"/sendMessage", "application/json", strings.NewReader(string(body)))
	if err != nil {
		t.Fatalf("POST largo falló: %v", err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(strings.ToLower(string(respBody)), "too long") {
		t.Fatalf("esperaba 400 message is too long, obtuvo %d: %s", resp.StatusCode, string(respBody))
	}

	// Regla unauthorized debe aplicarse aunque el cuerpo esté mal formado.
	state.setRule(BehaviorRule{Channel: "telegram", Credential: token, Mode: ModeUnauthorized})
	resp, err = client.Post(tgURL+"/bot"+token+"/sendMessage", "application/json", strings.NewReader("{malformed"))
	if err != nil {
		t.Fatalf("POST unauthorized falló: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("esperaba 401 con cuerpo mal formado, obtuvo %d", resp.StatusCode)
	}
}

func TestTelegramHangStopsOnClose(t *testing.T) {
	state := newFakeState(30 * time.Second)
	state.setRule(BehaviorRule{Channel: "telegram", Credential: "tok", Mode: ModeHang})

	srv := httptest.NewServer(&telegramHandler{state: state})
	defer srv.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := http.Post(srv.URL+"/bottok/sendMessage", "application/json", strings.NewReader(`{"chat_id":"1","text":"hi"}`))
		if err == nil {
			_ = resp.Body.Close()
		}
	}()

	time.Sleep(50 * time.Millisecond)
	state.close()

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("hang no se desbloqueó al cerrar fakeState")
	}
}
