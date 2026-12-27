package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"time"
)

type apiClient struct {
	baseURL string
	http    *http.Client
	secrets *secretRegistry
}

func newAPIClient(baseURL string) *apiClient {
	jar, _ := cookiejar.New(nil)
	return &apiClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		http: &http.Client{
			Timeout: 15 * time.Second,
			Jar:     jar,
		},
	}
}

func (c *apiClient) do(ctx context.Context, method, path string, body any, headers map[string]string) (int, http.Header, []byte, error) {
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, nil, err
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, r)
	if err != nil {
		return 0, nil, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if method != http.MethodGet && method != http.MethodHead {
		// P4: Origin debe coincidir con Host en la API privada.
		req.Header.Set("Origin", c.baseURL)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, nil, err
	}
	return resp.StatusCode, resp.Header, data, nil
}

func (c *apiClient) doJSON(ctx context.Context, method, path string, body any, out any) (int, error) {
	status, _, data, err := c.do(ctx, method, path, body, nil)
	if err != nil {
		return status, err
	}
	if out != nil && len(data) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			return status, fmt.Errorf("%s %s (status %d): decodificar JSON %q: %w", method, path, status, string(data), err)
		}
	}
	return status, nil
}

func (c *apiClient) notify(ctx context.Context, token, idempKey string, payload any) (int, http.Header, []byte, error) {
	if c.secrets != nil {
		c.secrets.add(token)
		c.secrets.add(idempKey)
		if m, ok := payload.(map[string]any); ok {
			if t, ok := m["title"].(string); ok {
				c.secrets.add(t)
			}
			if msg, ok := m["message"].(string); ok {
				c.secrets.add(msg)
			}
		}
	}
	headers := map[string]string{}
	if token != "" {
		headers["Authorization"] = "Bearer " + token
	}
	if idempKey != "" {
		headers["Idempotency-Key"] = idempKey
	}
	return c.do(ctx, http.MethodPost, "/notify", payload, headers)
}

// rawHTTPRequest envía una petición HTTP/1.1 sin normalizar la ruta (conserva .., // y mayúsculas).
func rawHTTPRequest(ctx context.Context, baseURL, method, rawPath string, timeout time.Duration) (int, []byte, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return 0, nil, err
	}
	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", u.Host)
	if err != nil {
		return 0, nil, err
	}
	defer conn.Close()
	if timeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(timeout))
	}
	var req strings.Builder
	req.WriteString(method)
	req.WriteByte(' ')
	req.WriteString(rawPath)
	req.WriteString(" HTTP/1.1\r\nHost: ")
	req.WriteString(u.Host)
	req.WriteString("\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
	if _, err := io.WriteString(conn, req.String()); err != nil {
		return 0, nil, err
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: method})
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, body, nil
}

func httpGetStatus(ctx context.Context, url string, timeout time.Duration) (int, []byte, error) {
	client := &http.Client{Timeout: timeout}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, body, nil
}

func waitUntil(ctx context.Context, timeout, interval time.Duration, desc string, fn func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		ok, err := fn()
		if ok {
			return nil
		}
		if err != nil {
			lastErr = err
		}
		if time.Now().After(deadline) {
			if lastErr != nil {
				return fmt.Errorf("plazo agotado esperando %s: %w", desc, lastErr)
			}
			return fmt.Errorf("plazo agotado esperando %s", desc)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cancelado esperando %s: %w", desc, ctx.Err())
		case <-time.After(interval):
		}
	}
}

type fakeMessage struct {
	ID         int64    `json:"id"`
	Channel    string   `json:"channel"`
	Credential string   `json:"credential"`
	Target     string   `json:"target"`
	Targets    []string `json:"targets"`
	Subject    string   `json:"subject"`
	Text       string   `json:"text"`
	Security   string   `json:"security"`
}

func setFakeBehavior(ctx context.Context, controlURL string, rule map[string]any) error {
	c := newAPIClient(controlURL)
	status, _, data, err := c.do(ctx, http.MethodPost, "/behavior", rule, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("POST /behavior devolvió %d: %s", status, string(data))
	}
	return nil
}

func clearFakeBehavior(ctx context.Context, controlURL string) error {
	c := newAPIClient(controlURL)
	status, _, data, err := c.do(ctx, http.MethodDelete, "/behavior", nil, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("DELETE /behavior devolvió %d: %s", status, string(data))
	}
	return nil
}

// countFakeRules devuelve cuántas reglas de comportamiento quedan activas en los canales falsos.
func countFakeRules(ctx context.Context, controlURL string) (int, error) {
	var out struct {
		Rules []json.RawMessage `json:"rules"`
	}
	status, err := newAPIClient(controlURL).doJSON(ctx, http.MethodGet, "/behavior", nil, &out)
	if err != nil {
		return 0, err
	}
	if status != http.StatusOK {
		return 0, fmt.Errorf("GET /behavior devolvió %d", status)
	}
	return len(out.Rules), nil
}

func listFakeMessages(ctx context.Context, controlURL string) ([]fakeMessage, error) {
	c := newAPIClient(controlURL)
	var out struct {
		Messages []fakeMessage `json:"messages"`
	}
	status, err := c.doJSON(ctx, http.MethodGet, "/messages", nil, &out)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("GET /messages devolvió %d", status)
	}
	return out.Messages, nil
}

func clearFakeMessages(ctx context.Context, controlURL string) error {
	c := newAPIClient(controlURL)
	status, _, _, err := c.do(ctx, http.MethodDelete, "/messages", nil, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("DELETE /messages devolvió %d", status)
	}
	return nil
}
