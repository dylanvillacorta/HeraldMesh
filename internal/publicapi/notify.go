package publicapi

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
)

// Códigos de error de /notify (contratos.md 1).
const (
	codeInvalidJSON           = "invalid_json"
	codeInvalidMessage        = "invalid_message"
	codeInvalidIdempotencyKey = "invalid_idempotency_key"
	codeBodyTooLarge          = "body_too_large"
	codeUnauthorized          = "unauthorized"
	codeRateLimited           = "rate_limited"
	codeUnavailable           = "unavailable"
)

const (
	// maxInvalidTokensPerMinute es el tope de peticiones con token inválido en todo el nodo (M12).
	maxInvalidTokensPerMinute = 60
	// pendingRetryAfter acompaña al 503 por falta de garantía (contratos.md 1).
	pendingRetryAfter = "5"

	headerIdempotencyKey = "Idempotency-Key"
)

// apiError es una respuesta de error de /notify.
type apiError struct {
	status  int
	code    string
	message string
}

type notifyInput struct {
	title    string
	message  string
	category string
}

// serveNotify aplica las comprobaciones en el orden de M1: ninguna posterior se evalúa, ni se
// revela su resultado, si falla una anterior.
func (h *handler) serveNotify(w http.ResponseWriter, r *http.Request) {
	replied := false
	defer func() {
		v := recover()
		if v == nil {
			return
		}
		if v == http.ErrAbortHandler {
			panic(v)
		}
		h.logPanic("/notify", v)
		if replied {
			panic(http.ErrAbortHandler)
		}
		writeError(w, apiError{http.StatusServiceUnavailable, codeUnavailable, "el nodo no pudo atender la petición"})
	}()
	fail := func(e apiError) {
		replied = true
		writeError(w, e)
	}

	// M1: método y ruta.
	if r.Method != http.MethodPost {
		replied = true
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	// M1: nodo operativo (S6, N15, N16, L12).
	rt := h.runtime()
	if rt == nil || !rt.Operational() {
		fail(apiError{http.StatusServiceUnavailable, codeUnavailable, "este nodo no acepta mensajes en este momento"})
		return
	}

	// M1: token (M12).
	now := h.now()
	token, ok := lookupToken(rt.State, r)
	if !ok {
		if allowed, wait := h.invalid.allow("", maxInvalidTokensPerMinute, now); !allowed {
			setRetryAfter(w, wait)
			fail(apiError{http.StatusTooManyRequests, codeRateLimited, "demasiadas peticiones con un token inválido"})
			return
		}
		w.Header().Set("WWW-Authenticate", "Bearer")
		fail(apiError{http.StatusUnauthorized, codeUnauthorized, "falta el token o no es válido"})
		return
	}

	// M1: límite (M11).
	if allowed, wait := h.tokens.allow(token.Record.ID, token.Data.RateLimit, now); !allowed {
		setRetryAfter(w, wait)
		fail(apiError{http.StatusTooManyRequests, codeRateLimited, "se superó el límite de mensajes por minuto de este token"})
		return
	}

	// M1: tamaño y JSON (M2).
	raw, apiErr := h.readNotifyBody(w, r)
	if apiErr != nil {
		fail(*apiErr)
		return
	}
	in, apiErr := parseNotifyBody(raw)
	if apiErr != nil {
		fail(*apiErr)
		return
	}

	// M3: la clave se valida con los demás datos de entrada, antes de buscar repeticiones.
	key, apiErr := idempotencyKey(r)
	if apiErr != nil {
		fail(*apiErr)
		return
	}

	// M1: idempotencia, destinos y capacidad los resuelve el motor, en ese orden (M4–M10, M13).
	started := time.Now()
	res := rt.Engine.AcceptAndWait(r.Context(), delivery.AcceptInput{
		TokenID:        token.Record.ID,
		IdempotencyKey: key,
		Title:          in.title,
		Message:        in.message,
		Category:       in.category,
	})
	h.logResult(token.Record.ID, res, time.Since(started))

	replied = true
	if res.ErrorCode != "" {
		writeError(w, apiError{res.HTTPStatus, res.ErrorCode, res.ErrorMessage})
		return
	}
	if res.HTTPStatus == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", pendingRetryAfter)
	}
	writeJSON(w, res.HTTPStatus, res)
}

// lookupToken busca el token de la cabecera Authorization entre los habilitados.
func lookupToken(st *state.State, r *http.Request) (state.TokenView, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return state.TokenView{}, false
	}
	scheme, secret, found := strings.Cut(values[0], " ")
	secret = strings.TrimSpace(secret)
	if !found || !strings.EqualFold(scheme, "Bearer") || secret == "" {
		return state.TokenView{}, false
	}
	return st.Snapshot().TokenByHash(model.HashToken(secret))
}

// readNotifyBody lee el cuerpo sin pasar de MaxNotifyBodyBytes, tenga o no longitud declarada.
func (h *handler) readNotifyBody(w http.ResponseWriter, r *http.Request) ([]byte, *apiError) {
	tooLarge := &apiError{http.StatusRequestEntityTooLarge, codeBodyTooLarge, "el cuerpo no puede superar 65536 bytes"}
	if r.ContentLength > MaxNotifyBodyBytes {
		return nil, tooLarge
	}
	timed := &timedBody{
		rc:   r.Body,
		ctl:  http.NewResponseController(w),
		hard: time.Now().Add(h.bodyTimeout),
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, timed, MaxNotifyBodyBytes))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return nil, tooLarge
		}
		return nil, &apiError{http.StatusBadRequest, codeInvalidJSON, "no se recibió el cuerpo completo"}
	}
	return raw, nil
}

// parseNotifyBody interpreta el cuerpo de M2. Los nombres de los campos distinguen mayúsculas, un
// null equivale a no enviar el campo y los campos desconocidos se ignoran.
func parseNotifyBody(raw []byte) (notifyInput, *apiError) {
	invalidJSON := func(msg string) (notifyInput, *apiError) {
		return notifyInput{}, &apiError{http.StatusBadRequest, codeInvalidJSON, msg}
	}
	if !utf8.Valid(raw) {
		return invalidJSON("el cuerpo debe estar en UTF-8")
	}
	if trimmed := bytes.TrimLeft(raw, " \t\r\n"); len(trimmed) == 0 || trimmed[0] != '{' {
		return invalidJSON("el cuerpo debe ser un objeto JSON")
	}
	// Unmarshal también rechaza cualquier contenido detrás del objeto.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return invalidJSON("el cuerpo no es un objeto JSON válido")
	}

	var in notifyInput
	for _, f := range []struct {
		name string
		dst  *string
	}{
		{"title", &in.title},
		{"message", &in.message},
		{"category", &in.category},
	} {
		value, present := fields[f.name]
		if !present {
			continue
		}
		if err := json.Unmarshal(value, f.dst); err != nil {
			return invalidJSON("el campo «" + f.name + "» debe ser un texto")
		}
	}

	if err := model.ValidateMessageInput(in.title, in.message, in.category); err != nil {
		return notifyInput{}, &apiError{http.StatusBadRequest, codeInvalidMessage, err.Error()}
	}
	return in, nil
}

// idempotencyKey devuelve la clave de la cabecera o genera una si no se envió (M3).
func idempotencyKey(r *http.Request) (string, *apiError) {
	values := r.Header.Values(headerIdempotencyKey)
	if len(values) == 0 {
		return rand.Text(), nil
	}
	if len(values) > 1 {
		return "", &apiError{http.StatusBadRequest, codeInvalidIdempotencyKey, "la cabecera Idempotency-Key está repetida"}
	}
	if err := model.ValidateIdempotencyKey(values[0]); err != nil {
		return "", &apiError{http.StatusBadRequest, codeInvalidIdempotencyKey, err.Error()}
	}
	return values[0], nil
}

// logResult anota el resultado de un mensaje que llegó al motor, solo con lo que permite G2.
func (h *handler) logResult(tokenID string, res delivery.NotifyResult, took time.Duration) {
	outcome := res.Status
	if res.ErrorCode != "" {
		outcome = res.ErrorCode
	}
	h.logger.Info("mensaje recibido",
		"message_id", res.ID,
		"token_id", tokenID,
		"status", outcome,
		"http_status", res.HTTPStatus,
		"duration_ms", took.Milliseconds(),
	)
}

func setRetryAfter(w http.ResponseWriter, wait time.Duration) {
	w.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds(wait)))
}

func writeError(w http.ResponseWriter, e apiError) {
	writeJSON(w, e.status, struct {
		Error   string `json:"error"`
		Message string `json:"message"`
	}{e.code, e.message})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}
