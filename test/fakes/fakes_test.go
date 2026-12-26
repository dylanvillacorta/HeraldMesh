package main

import (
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
}
