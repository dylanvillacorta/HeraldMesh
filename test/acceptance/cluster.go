package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	adminUser     = "admin"
	adminPass     = "clave-segura-1234"
	defaultTGChat = "-100123456"
	defaultTGTok  = "123456:ABCDEF-test-bot-token"
)

type secretRegistry struct {
	mu     sync.Mutex
	values []string
}

func (r *secretRegistry) add(s string) {
	if s == "" {
		return
	}
	r.mu.Lock()
	r.values = append(r.values, s)
	r.mu.Unlock()
}

func (r *secretRegistry) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.values))
	copy(out, r.values)
	return out
}

type scenarioCluster struct {
	env        *dockerEnv
	name       string
	certVol    string
	meshNet    string
	chanNets   map[string]string
	dataVols   map[string]string
	fakesCont  string
	controlURL string
	nodes      map[string]*runningNode
	admins     map[string]*apiClient
	publics    map[string]*apiClient
	secrets    *secretRegistry
	mu         sync.Mutex
}

func newScenarioCluster(ctx context.Context, env *dockerEnv, name string, secrets *secretRegistry) (*scenarioCluster, error) {
	if secrets == nil {
		secrets = &secretRegistry{}
	}
	certVol, err := env.createVolume(ctx, name+"-certs")
	if err != nil {
		return nil, err
	}
	meshNet, err := env.createNetwork(ctx, name+"-mesh")
	if err != nil {
		return nil, err
	}
	// Red para los canales falsos; el contenedor de canales se conecta también a la red de cada nodo.
	chanNet, err := env.createNetwork(ctx, name+"-chan-base")
	if err != nil {
		return nil, err
	}
	fakesCont, ctrlURL, err := env.startFakes(ctx, name+"-fakes", certVol, chanNet)
	if err != nil {
		return nil, err
	}
	if err := waitUntil(ctx, 20*time.Second, 200*time.Millisecond, "canales falsos listos", func() (bool, error) {
		status, _, err := httpGetStatus(ctx, ctrlURL+"/health", 3*time.Second)
		if err != nil {
			return false, err
		}
		return status == http.StatusOK, nil
	}); err != nil {
		return nil, err
	}
	return &scenarioCluster{
		env:        env,
		name:       name,
		certVol:    certVol,
		meshNet:    meshNet,
		chanNets:   map[string]string{"base": chanNet},
		dataVols:   map[string]string{},
		fakesCont:  fakesCont,
		controlURL: ctrlURL,
		nodes:      map[string]*runningNode{},
		admins:     map[string]*apiClient{},
		publics:    map[string]*apiClient{},
		secrets:    secrets,
	}, nil
}

func (c *scenarioCluster) addNode(ctx context.Context, nodeID string, opts ...func(*nodeSpec)) (*runningNode, error) {
	chanNet, err := c.env.createNetwork(ctx, c.name+"-chan-"+nodeID)
	if err != nil {
		return nil, err
	}
	if err := c.env.connectNetwork(ctx, chanNet, c.fakesCont, "api.telegram.org", "smtp.lab", "canales"); err != nil {
		return nil, err
	}

	spec := nodeSpec{
		name:       c.name + "-" + nodeID,
		certVolume: c.certVol,
		chanNet:    chanNet,
		meshNet:    c.meshNet,
		meshAlias:  nodeID,
	}
	for _, opt := range opts {
		opt(&spec)
	}
	if spec.dataMount == "" && spec.dataVolume == "" {
		vol, err := c.env.createVolume(ctx, c.name+"-data-"+nodeID)
		if err != nil {
			return nil, err
		}
		if err := c.env.chownVolume(ctx, vol, "65532:65532"); err != nil {
			return nil, err
		}
		spec.dataVolume = vol
		c.mu.Lock()
		c.dataVols[nodeID] = vol
		c.mu.Unlock()
	}

	n, err := c.env.startNode(ctx, spec)
	if err != nil {
		return nil, err
	}
	if err := waitUntil(ctx, 25*time.Second, 250*time.Millisecond, "health de "+nodeID, func() (bool, error) {
		status, _, err := httpGetStatus(ctx, n.publicURL+"/health", 3*time.Second)
		if err != nil {
			return false, err
		}
		return status == http.StatusOK, nil
	}); err != nil {
		return nil, err
	}

	c.mu.Lock()
	c.chanNets[nodeID] = chanNet
	c.nodes[nodeID] = n
	c.admins[nodeID] = newAPIClient(n.adminURL)
	pub := newAPIClient(n.publicURL)
	pub.secrets = c.secrets
	c.publics[nodeID] = pub
	c.mu.Unlock()
	return n, nil
}

func (c *scenarioCluster) waitSetupCode(ctx context.Context, nodeID string) (string, error) {
	n := c.nodes[nodeID]
	var code string
	err := waitUntil(ctx, 15*time.Second, 200*time.Millisecond, "código de configuración de "+nodeID, func() (bool, error) {
		logs, err := c.env.logs(ctx, n.container)
		if err != nil {
			return false, err
		}
		got, ok := extractSetupCode(logs)
		if ok {
			code = got
			return true, nil
		}
		return false, nil
	})
	// P1/G2: setup_code es la única excepción permitida en logs, por eso no se agrega a secrets.
	return code, err
}

func (c *scenarioCluster) setupCreate(ctx context.Context, nodeID string) (string, error) {
	code, err := c.waitSetupCode(ctx, nodeID)
	if err != nil {
		return "", err
	}
	var out struct {
		NodeID  string `json:"node_id"`
		KeyFile struct {
			Content string `json:"content"`
		} `json:"key_file"`
	}
	status, err := c.admins[nodeID].doJSON(ctx, http.MethodPost, "/api/setup", map[string]any{
		"code":     code,
		"mode":     "create",
		"username": adminUser,
		"password": adminPass,
		"node_id":  nodeID,
		"url":      "http://" + nodeID + ":8080",
	}, &out)
	if err != nil {
		return "", err
	}
	if status != http.StatusCreated {
		return "", fmt.Errorf("POST /api/setup create (%s) devolvió %d", nodeID, status)
	}
	c.secrets.add(adminPass)
	if keyFile, _, err := parseClusterKey([]byte(out.KeyFile.Content)); err == nil {
		c.secrets.add(keyFile.Key)
		if keyFile.Previous != nil {
			c.secrets.add(*keyFile.Previous)
		}
	}
	return out.KeyFile.Content, nil
}

func (c *scenarioCluster) inviteNode(ctx context.Context, inviterID, newNodeID string, rejoin bool) (string, error) {
	var out struct {
		Code string `json:"code"`
	}
	status, err := c.admins[inviterID].doJSON(ctx, http.MethodPost, "/api/cluster/nodes", map[string]any{
		"id":     newNodeID,
		"url":    "http://" + newNodeID + ":8080",
		"rejoin": rejoin,
	}, &out)
	if err != nil {
		return "", err
	}
	if status != http.StatusCreated {
		return "", fmt.Errorf("POST /api/cluster/nodes (%s -> %s) devolvió %d", inviterID, newNodeID, status)
	}
	c.secrets.add(out.Code)
	return out.Code, nil
}

func (c *scenarioCluster) setupJoin(ctx context.Context, nodeID, inviteCode string) error {
	code, err := c.waitSetupCode(ctx, nodeID)
	if err != nil {
		return err
	}
	status, _, data, err := c.admins[nodeID].do(ctx, http.MethodPost, "/api/setup", map[string]any{
		"code":   code,
		"mode":   "join",
		"invite": inviteCode,
	}, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("POST /api/setup join (%s) devolvió %d: %s", nodeID, status, string(data))
	}
	return c.login(ctx, nodeID)
}

func (c *scenarioCluster) login(ctx context.Context, nodeID string) error {
	status, _, data, err := c.admins[nodeID].do(ctx, http.MethodPost, "/api/login", map[string]any{
		"username": adminUser,
		"password": adminPass,
	}, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("POST /api/login (%s) devolvió %d: %s", nodeID, status, string(data))
	}
	return nil
}

func (c *scenarioCluster) createClientAndToken(ctx context.Context, nodeID, name string, rateLimit int) (clientID, tokenID, secret string, err error) {
	var cl struct {
		ID string `json:"id"`
	}
	status, err := c.admins[nodeID].doJSON(ctx, http.MethodPost, "/api/clients", map[string]any{"name": name}, &cl)
	if err != nil || status != http.StatusCreated {
		return "", "", "", fmt.Errorf("crear cliente (%s): status=%d err=%v", nodeID, status, err)
	}
	var tk struct {
		Token struct {
			ID string `json:"id"`
		} `json:"token"`
		Secret string `json:"secret"`
	}
	body := map[string]any{}
	if rateLimit > 0 {
		body["rate_limit"] = rateLimit
	}
	status, err = c.admins[nodeID].doJSON(ctx, http.MethodPost, "/api/clients/"+cl.ID+"/tokens", body, &tk)
	if err != nil || status != http.StatusCreated {
		return "", "", "", fmt.Errorf("crear token (%s): status=%d err=%v", nodeID, status, err)
	}
	c.secrets.add(tk.Secret)
	return cl.ID, tk.Token.ID, tk.Secret, nil
}

func (c *scenarioCluster) createTelegramDest(ctx context.Context, nodeID, name, chatID, botToken string) (string, error) {
	c.secrets.add(botToken)
	var ds struct {
		ID string `json:"id"`
	}
	status, err := c.admins[nodeID].doJSON(ctx, http.MethodPost, "/api/destinations", map[string]any{
		"name":    name,
		"type":    "telegram",
		"config":  map[string]any{"chat_id": chatID},
		"secrets": map[string]any{"bot_token": botToken},
	}, &ds)
	if err != nil || status != http.StatusCreated {
		return "", fmt.Errorf("crear destino telegram (%s): status=%d err=%v", nodeID, status, err)
	}
	return ds.ID, nil
}

func (c *scenarioCluster) createEmailDest(ctx context.Context, nodeID, name string, port int, security, user, pass string, to []string) (string, error) {
	c.secrets.add(pass)
	var ds struct {
		ID string `json:"id"`
	}
	status, err := c.admins[nodeID].doJSON(ctx, http.MethodPost, "/api/destinations", map[string]any{
		"name": name,
		"type": "email",
		"config": map[string]any{
			"host":      "smtp.lab",
			"port":      port,
			"security":  security,
			"username":  user,
			"from":      "avisos@lab.test",
			"from_name": "HeraldMesh Lab",
			"to":        to,
		},
		"secrets": map[string]any{"password": pass},
	}, &ds)
	if err != nil || status != http.StatusCreated {
		return "", fmt.Errorf("crear destino email (%s): status=%d err=%v", nodeID, status, err)
	}
	return ds.ID, nil
}

func (c *scenarioCluster) setRoute(ctx context.Context, nodeID, tokenID, category string, destIDs []string) error {
	status, _, data, err := c.admins[nodeID].do(ctx, http.MethodPut, "/api/routes", map[string]any{
		"token_id":        tokenID,
		"category":        category,
		"destination_ids": destIDs,
	}, nil)
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("PUT /api/routes (%s): status=%d err=%v body=%s", nodeID, status, err, string(data))
	}
	return nil
}

func (c *scenarioCluster) allContainers() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.nodes)+1)
	if c.fakesCont != "" {
		out = append(out, c.fakesCont)
	}
	for _, n := range c.nodes {
		out = append(out, n.container)
	}
	return out
}

func (c *scenarioCluster) saveAllLogs(ctx context.Context, scenario string) {
	c.mu.Lock()
	nodes := make([]*runningNode, 0, len(c.nodes))
	for _, n := range c.nodes {
		nodes = append(nodes, n)
	}
	c.mu.Unlock()
	for _, n := range nodes {
		if logs, err := c.env.logs(ctx, n.container); err == nil || logs != "" {
			c.env.recordNodeLog(scenario+"/"+n.name, logs)
		}
	}
	c.env.saveLogs(ctx, scenario, c.allContainers()...)
}

func (c *scenarioCluster) waitHealth(ctx context.Context, nodeID string) error {
	c.mu.Lock()
	n := c.nodes[nodeID]
	c.mu.Unlock()
	if err := c.env.refreshNodePorts(ctx, n); err != nil {
		return err
	}
	c.mu.Lock()
	c.admins[nodeID] = newAPIClient(n.adminURL)
	pub := newAPIClient(n.publicURL)
	pub.secrets = c.secrets
	c.publics[nodeID] = pub
	c.mu.Unlock()
	return waitUntil(ctx, 25*time.Second, 250*time.Millisecond, "health tras reinicio de "+nodeID, func() (bool, error) {
		status, _, err := httpGetStatus(ctx, n.publicURL+"/health", 3*time.Second)
		if err != nil {
			return false, err
		}
		return status == http.StatusOK, nil
	})
}

// resolveWorkerPath devuelve deploy/worker/src/index.js si existe, o extrae el Worker de docs/especificacion.md 10.3.
func resolveWorkerPath(repoRoot, explicit string) (string, func(), error) {
	if explicit != "" {
		abs, err := filepath.Abs(explicit)
		if err != nil {
			return "", nil, err
		}
		return abs, func() {}, nil
	}
	defaultPath := filepath.Join(repoRoot, "deploy", "worker", "src", "index.js")
	if _, err := os.Stat(defaultPath); err == nil {
		return defaultPath, func() {}, nil
	}
	specPath := filepath.Join(repoRoot, "docs", "especificacion.md")
	data, err := os.ReadFile(specPath)
	if err != nil {
		return "", nil, fmt.Errorf("leer especificacion.md: %w", err)
	}
	content := string(data)
	idx := strings.Index(content, "### 10.3 Worker")
	if idx < 0 {
		return "", nil, fmt.Errorf("no se encontró la sección 10.3 Worker")
	}
	jsStart := strings.Index(content[idx:], "```js")
	if jsStart < 0 {
		return "", nil, fmt.Errorf("no se encontró bloque js del Worker")
	}
	jsStart += idx + 5
	jsEnd := strings.Index(content[jsStart:], "```")
	if jsEnd < 0 {
		return "", nil, fmt.Errorf("bloque js sin cerrar")
	}
	tmpDir, err := os.MkdirTemp("", "hm-worker-*")
	if err != nil {
		return "", nil, err
	}
	out := filepath.Join(tmpDir, "worker.mjs")
	if err := os.WriteFile(out, []byte(strings.TrimSpace(content[jsStart:jsStart+jsEnd])+"\n"), 0o644); err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", nil, err
	}
	return out, func() { _ = os.RemoveAll(tmpDir) }, nil
}

// startWorkerProcess arranca test/worker-runner/runner.mjs en un puerto aleatorio de 127.0.0.1.
func startWorkerProcess(ctx context.Context, repoRoot, workerPath, nodesJSON string) (url string, stop func(), err error) {
	runner := filepath.Join(repoRoot, "test", "worker-runner", "runner.mjs")
	cmd := exec.CommandContext(ctx, "node", runner, "--worker", workerPath, "--host", "127.0.0.1", "--port", "0", "--nodes", nodesJSON)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", nil, err
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return "", nil, fmt.Errorf("arrancar worker-runner: %w", err)
	}
	br := bufio.NewReader(stdout)
	line, err := br.ReadString('\n')
	if err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return "", nil, fmt.Errorf("leer inicio de worker-runner: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	var ready struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &ready); err != nil || ready.URL == "" {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return "", nil, fmt.Errorf("salida inesperada de worker-runner: %q (stderr: %s)", strings.TrimSpace(line), strings.TrimSpace(stderr.String()))
	}
	// Drena stdout en segundo plano para que el proceso hijo nunca se bloquee.
	go func() { _, _ = io.Copy(io.Discard, br) }()
	stop = func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	}
	return ready.URL, stop, nil
}
