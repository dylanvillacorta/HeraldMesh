package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	tg "github.com/nicholas-fedor/shoutrrr/pkg/services/chat/telegram"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

const maxCapturedBody = 64 * 1024

type telegramCapture struct {
	mu               sync.Mutex
	statusCode       int
	apiErrorCode     int
	retryAfterHeader string
	bodyRetryAfter   int
}

func (c *telegramCapture) reset() {
	c.mu.Lock()
	c.statusCode = 0
	c.apiErrorCode = 0
	c.retryAfterHeader = ""
	c.bodyRetryAfter = 0
	c.mu.Unlock()
}

func (c *telegramCapture) snapshot() (status, apiErrCode int, headerVal string, bodySecs int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.statusCode, c.apiErrorCode, c.retryAfterHeader, c.bodyRetryAfter
}

type capturingTransport struct {
	base    http.RoundTripper
	capture *telegramCapture
}

func (t *capturingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}

	var apiErrCode int
	var bodySecs int
	if resp.Body != nil && (resp.StatusCode >= 400 || strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "json")) {
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxCapturedBody+1))
		_ = resp.Body.Close()
		if readErr == nil && len(raw) <= maxCapturedBody {
			var parsed struct {
				OK         *bool `json:"ok"`
				ErrorCode  int   `json:"error_code"`
				Parameters struct {
					RetryAfter int `json:"retry_after"`
				} `json:"parameters"`
			}
			if json.Unmarshal(raw, &parsed) == nil && (resp.StatusCode >= 400 || (parsed.OK != nil && !*parsed.OK)) {
				if parsed.ErrorCode > 0 {
					apiErrCode = parsed.ErrorCode
				}
				if parsed.Parameters.RetryAfter > 0 {
					bodySecs = parsed.Parameters.RetryAfter
				}
			}
		}
		resp.Body = io.NopCloser(bytes.NewReader(raw))
	}

	t.capture.mu.Lock()
	t.capture.statusCode = resp.StatusCode
	t.capture.apiErrorCode = apiErrCode
	t.capture.retryAfterHeader = resp.Header.Get("Retry-After")
	t.capture.bodyRetryAfter = bodySecs
	t.capture.mu.Unlock()

	return resp, nil
}

func formatTelegramPlain(title, message string) string {
	if title == "" {
		return message
	}
	return title + "\n\n" + message
}

func (s *ShoutrrrSender) sendTelegram(ctx context.Context, req Request) error {
	var cfgData model.TelegramConfig
	if err := json.Unmarshal(req.Destination.Config, &cfgData); err != nil {
		return &SendError{Kind: ErrorPermanent, Message: "configuración de Telegram inválida"}
	}
	chatID := strings.TrimSpace(cfgData.ChatID)
	token := strings.TrimSpace(req.Destination.Secrets.BotToken)
	secrets := secretsForReq(req, token)

	if chatID == "" || token == "" {
		return &SendError{Kind: ErrorPermanent, Message: "configuración de Telegram incompleta"}
	}

	// E5: texto plano siempre; título en primera línea, línea en blanco y mensaje.
	// No se usa tg.Config.Title porque Shoutrrr cambiaría a HTML.
	tgCfg := &tg.Config{
		Token:        token,
		APIURL:       s.telegramAPIURL,
		Chats:        []string{chatID},
		ParseMode:    tg.ParseModeNone,
		Preview:      true,
		Notification: true,
	}
	svc := &tg.Service{}
	if err := svc.Initialize(tgCfg.GetURL(), noopLogger{}); err != nil {
		return &SendError{
			Kind:    ErrorPermanent,
			Message: sanitize("configuración de Telegram inválida: "+err.Error(), secrets),
		}
	}

	capture := &telegramCapture{}
	httpClient := &http.Client{
		Transport:     &capturingTransport{base: s.baseTransport, capture: capture},
		CheckRedirect: s.checkRedirect,
	}
	svc.SetHTTPClient(httpClient)

	attemptCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// E4: partir mensajes > 4096 unidades UTF-16 y continuar desde la primera parte sin enviar.
	fullText := formatTelegramPlain(req.Title, req.Message)
	parts := SplitTelegramUTF16(fullText, TelegramMaxUTF16)

	start := 0
	if req.Resume != nil && req.Resume.NextPart > 0 {
		if req.Resume.NextPart >= len(parts) {
			return nil
		}
		start = req.Resume.NextPart
	}

	for i := start; i < len(parts); i++ {
		if strings.TrimSpace(parts[i]) == "" {
			if req.Resume != nil {
				req.Resume.NextPart = i + 1
			}
			continue
		}
		capture.reset()
		err := svc.SendContext(attemptCtx, parts[i], nil)
		if err == nil {
			if req.Resume != nil {
				req.Resume.NextPart = i + 1
			}
			continue
		}
		return s.classifyTelegramError(err, capture, secrets)
	}
	return nil
}

func (s *ShoutrrrSender) classifyTelegramError(err error, capture *telegramCapture, secrets []string) *SendError {
	status, apiErrCode, headerVal, bodySecs := capture.snapshot()

	// Errores de validación local de Shoutrrr son definitivos (E2).
	if errors.Is(err, tg.ErrInvalidToken) ||
		errors.Is(err, tg.ErrNoChannelsDefined) ||
		errors.Is(err, tg.ErrInvalidAPIURL) ||
		errors.Is(err, tg.ErrInvalidThreadID) ||
		errors.Is(err, tg.ErrMessageTooLong) {
		return &SendError{
			Kind:    ErrorPermanent,
			Message: sanitize("configuración de Telegram inválida: "+err.Error(), secrets),
		}
	}

	// E2: 400, 401, 403 y 404 de Telegram son definitivos; todo lo demás es temporal.
	// Si Telegram responde HTTP 200 con ok=false y error_code en el cuerpo, usar error_code.
	effectiveStatus := status
	if effectiveStatus < 400 && apiErrCode >= 400 {
		effectiveStatus = apiErrCode
	}
	kind := ErrorTemporary
	switch effectiveStatus {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		kind = ErrorPermanent
	}

	var retryAfter time.Duration
	if bodySecs > 0 {
		retryAfter = time.Duration(bodySecs) * time.Second
	}
	if hd := ParseRetryAfter(headerVal, s.now()); hd > retryAfter {
		retryAfter = hd
	}
	if retryAfter > MaxRetryAfter {
		retryAfter = MaxRetryAfter
	}

	msg := err.Error()
	if effectiveStatus > 0 && !strings.Contains(msg, fmt.Sprintf("%d", effectiveStatus)) {
		msg = fmt.Sprintf("Telegram HTTP %d: %s", effectiveStatus, msg)
	}
	return &SendError{
		Kind:       kind,
		RetryAfter: retryAfter,
		Message:    sanitize(msg, secrets),
	}
}
