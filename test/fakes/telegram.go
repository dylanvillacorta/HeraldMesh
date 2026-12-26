package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
)

type telegramHandler struct {
	state *fakeState
}

func (h *telegramHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeTGError(w, http.StatusMethodNotAllowed, "Method Not Allowed", 0)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/bot")
	if path == r.URL.Path {
		writeTGError(w, http.StatusNotFound, "Not Found", 0)
		return
	}
	slash := strings.IndexByte(path, '/')
	if slash <= 0 {
		writeTGError(w, http.StatusNotFound, "Not Found", 0)
		return
	}
	token := path[:slash]
	method := path[slash+1:]
	if method != "sendMessage" {
		writeTGError(w, http.StatusNotFound, "Not Found", 0)
		return
	}

	rule := h.state.resolveRule("telegram", token)
	switch rule.Mode {
	case ModeUnauthorized:
		writeTGError(w, http.StatusUnauthorized, "Unauthorized", 0)
		return
	case ModeNotFound:
		writeTGError(w, http.StatusNotFound, "Not Found: chat not found", 0)
		return
	case ModeRateLimited:
		ra := rule.RetryAfter
		if ra <= 0 {
			ra = 2
		}
		w.Header().Set("Retry-After", strconv.Itoa(ra))
		writeTGError(w, http.StatusTooManyRequests, fmt.Sprintf("Too Many Requests: retry after %d", ra), ra)
		return
	case ModeServerError:
		writeTGError(w, http.StatusInternalServerError, "Internal Server Error", 0)
		return
	case ModeHang:
		timer := time.NewTimer(h.state.hangWait)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
		case <-h.state.stopCh:
		case <-timer.C:
		}
		return
	case ModeRefuse:
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		panic(http.ErrAbortHandler)
	}

	chatID, threadID, text, parseMode, err := parseTelegramBody(r)
	if err != nil {
		writeTGError(w, http.StatusBadRequest, "Bad Request: "+err.Error(), 0)
		return
	}

	if chatID == "" {
		writeTGError(w, http.StatusBadRequest, "Bad Request: chat_id is empty", 0)
		return
	}
	if text == "" {
		writeTGError(w, http.StatusBadRequest, "Bad Request: message text is empty", 0)
		return
	}
	if len(utf16.Encode([]rune(text))) > 4096 {
		writeTGError(w, http.StatusBadRequest, "Bad Request: message is too long", 0)
		return
	}

	rec := h.state.record(RecordedMessage{
		Channel:    "telegram",
		Credential: token,
		Target:     chatID,
		Targets:    []string{chatID},
		ThreadID:   threadID,
		Text:       text,
		ParseMode:  parseMode,
	})

	chatPayload := map[string]any{"type": "private"}
	if n, err := strconv.ParseInt(chatID, 10, 64); err == nil {
		chatPayload["id"] = n
		if n < 0 {
			chatPayload["type"] = "supergroup"
		}
	} else {
		chatPayload["id"] = 0
		chatPayload["username"] = strings.TrimPrefix(chatID, "@")
		chatPayload["type"] = "channel"
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok": true,
		"result": map[string]any{
			"message_id": rec.ID,
			"date":       rec.ReceivedAt.Unix(),
			"chat":       chatPayload,
			"text":       text,
		},
	})
}

func parseTelegramBody(r *http.Request) (chatID string, threadID int64, text string, parseMode string, err error) {
	ct := strings.ToLower(r.Header.Get("Content-Type"))
	if strings.Contains(ct, "application/x-www-form-urlencoded") {
		if err := r.ParseForm(); err != nil {
			return "", 0, "", "", err
		}
		chatID = r.FormValue("chat_id")
		text = r.FormValue("text")
		parseMode = r.FormValue("parse_mode")
		if th := r.FormValue("message_thread_id"); th != "" {
			n, err := strconv.ParseInt(th, 10, 64)
			if err != nil {
				return "", 0, "", "", fmt.Errorf("message_thread_id inválido")
			}
			threadID = n
		}
		return chatID, threadID, text, parseMode, nil
	}

	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return "", 0, "", "", err
	}
	var payload map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&payload); err != nil {
		return "", 0, "", "", err
	}
	switch v := payload["chat_id"].(type) {
	case string:
		chatID = v
	case float64:
		chatID = strconv.FormatInt(int64(v), 10)
	case json.Number:
		chatID = v.String()
	}
	if v, ok := payload["text"].(string); ok {
		text = v
	}
	if v, ok := payload["parse_mode"].(string); ok {
		parseMode = v
	}
	switch v := payload["message_thread_id"].(type) {
	case float64:
		threadID = int64(v)
	case json.Number:
		if n, err := v.Int64(); err == nil {
			threadID = n
		}
	case string:
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			threadID = n
		}
	}
	return chatID, threadID, text, parseMode, nil
}

func writeTGError(w http.ResponseWriter, code int, desc string, retryAfter int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	body := map[string]any{
		"ok":          false,
		"error_code":  code,
		"description": desc,
	}
	if retryAfter > 0 {
		body["parameters"] = map[string]any{"retry_after": retryAfter}
	}
	_ = json.NewEncoder(w).Encode(body)
}
