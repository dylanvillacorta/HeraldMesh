package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

type smokeConfig struct {
	workerURL string
	nodes     []string
	token     string
	timeout   time.Duration
}

type smokeResult struct {
	Name   string
	OK     bool
	Detail string
}

func runSmoke(ctx context.Context, cfg smokeConfig) ([]smokeResult, error) {
	if cfg.workerURL == "" {
		return nil, fmt.Errorf("falta -url")
	}
	if cfg.timeout <= 0 {
		cfg.timeout = 15 * time.Second
	}
	client := &http.Client{Timeout: cfg.timeout}
	var results []smokeResult

	check := func(name string, fn func() (string, error)) {
		detail, err := fn()
		if err != nil {
			results = append(results, smokeResult{Name: name, OK: false, Detail: err.Error()})
			return
		}
		results = append(results, smokeResult{Name: name, OK: true, Detail: detail})
	}

	doReq := func(method, url string, token, idempKey string, body any) (int, []byte, error) {
		var r io.Reader
		if body != nil {
			raw, err := json.Marshal(body)
			if err != nil {
				return 0, nil, err
			}
			r = bytes.NewReader(raw)
		}
		req, err := http.NewRequestWithContext(ctx, method, url, r)
		if err != nil {
			return 0, nil, err
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if idempKey != "" {
			req.Header.Set("Idempotency-Key", idempKey)
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, nil, err
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		if err != nil {
			return resp.StatusCode, nil, err
		}
		return resp.StatusCode, data, nil
	}

	worker := strings.TrimRight(cfg.workerURL, "/")
	var nodes []string
	for _, n := range cfg.nodes {
		if trimmed := strings.TrimRight(strings.TrimSpace(n), "/"); trimmed != "" {
			nodes = append(nodes, trimmed)
		}
	}

	// 1. /health de cada nodo
	for _, n := range nodes {
		check("health "+n, func() (string, error) {
			st, data, err := doReq(http.MethodGet, n+"/health", "", "", nil)
			if err != nil {
				return "", err
			}
			if st != http.StatusOK {
				return "", fmt.Errorf("esperaba 200, obtuvo %d", st)
			}
			if strings.TrimSpace(string(data)) != "ok" {
				return "", fmt.Errorf("esperaba cuerpo ok, obtuvo %q", string(data))
			}
			return "200", nil
		})
	}

	// 2. 404 en /, /api y /api/setup en cada nodo y en el Worker
	targets := append([]string{worker}, nodes...)
	for _, base := range targets {
		for _, p := range []string{"/", "/api", "/api/setup"} {
			check("404 "+base+p, func() (string, error) {
				st, _, err := doReq(http.MethodGet, base+p, "", "", nil)
				if err != nil {
					return "", err
				}
				if st != http.StatusNotFound {
					return "", fmt.Errorf("esperaba 404, obtuvo %d", st)
				}
				return "404", nil
			})
		}
	}

	// 3. 401 con token falso en Worker y cada nodo
	for _, base := range targets {
		check("401 "+base+"/notify", func() (string, error) {
			st, _, err := doReq(http.MethodPost, base+"/notify", "nt_token_falso_smoke_invalido", "smoke-fake-"+fmt.Sprint(time.Now().UnixNano()), map[string]any{
				"message": "smoke-check-invalid-token",
			})
			if err != nil {
				return "", err
			}
			if st != http.StatusUnauthorized {
				return "", fmt.Errorf("esperaba 401, obtuvo %d", st)
			}
			return "401", nil
		})
	}

	// 4. Con token real: envío de prueba y repetición con la misma clave
	if cfg.token != "" {
		ts := time.Now().UTC().Format("20060102T150405Z")
		for idx, base := range targets {
			key := fmt.Sprintf("smoke-%s-%d", ts, idx)
			payload := map[string]any{
				"title":   "Comprobación HeraldMesh",
				"message": fmt.Sprintf("Prueba de humo (%s)", base),
			}
			check("notify "+base, func() (string, error) {
				st1, body1, err := doReq(http.MethodPost, base+"/notify", cfg.token, key, payload)
				if err != nil {
					return "", err
				}
				if st1 != http.StatusOK && st1 != http.StatusAccepted {
					return "", fmt.Errorf("primer envío esperaba 200/202, obtuvo %d", st1)
				}
				st2, body2, err := doReq(http.MethodPost, base+"/notify", cfg.token, key, payload)
				if err != nil {
					return "", err
				}
				if st2 != http.StatusOK && st2 != http.StatusAccepted {
					return "", fmt.Errorf("repetición esperaba 200/202, obtuvo %d", st2)
				}
				var r1, r2 struct {
					ID string `json:"id"`
				}
				if err := json.Unmarshal(body1, &r1); err == nil && r1.ID != "" {
					if err := json.Unmarshal(body2, &r2); err == nil && r2.ID != "" && r1.ID != r2.ID {
						return "", fmt.Errorf("repetición devolvió distinto id: %s vs %s", r1.ID, r2.ID)
					}
				}
				return fmt.Sprintf("%d/%d", st1, st2), nil
			})
		}
	}

	return results, nil
}

func main() {
	urlFlag := flag.String("url", "", "URL pública del Worker (ej. https://notifier.ejemplo.com)")
	nodesFlag := flag.String("nodos", "", "URLs de nodos separadas por coma (ej. https://n1.ejemplo.com,https://n2.ejemplo.com)")
	tokenFlag := flag.String("token", "", "token Bearer (opcional; por defecto lee HERALDMESH_TOKEN)")
	timeoutFlag := flag.Duration("timeout", 15*time.Second, "plazo máximo por petición")
	flag.Parse()

	token := *tokenFlag
	if token == "" {
		token = os.Getenv("HERALDMESH_TOKEN")
	}

	var nodes []string
	if *nodesFlag != "" {
		nodes = strings.Split(*nodesFlag, ",")
	}

	ctx := context.Background()
	results, err := runSmoke(ctx, smokeConfig{
		workerURL: *urlFlag,
		nodes:     nodes,
		token:     token,
		timeout:   *timeoutFlag,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}

	failed := 0
	for _, r := range results {
		status := "OK"
		if !r.OK {
			status = "FALLO"
			failed++
		}
		fmt.Printf("[%s] %s (%s)\n", status, r.Name, r.Detail)
	}
	if failed > 0 {
		fmt.Fprintf(os.Stderr, "%d comprobación(es) fallaron\n", failed)
		os.Exit(1)
	}
}
