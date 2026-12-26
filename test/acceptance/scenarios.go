package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

type scenarioDef struct {
	code string
	desc string
	fn   func(ctx context.Context, env *dockerEnv, repoRoot, workerPath string, secrets *secretRegistry) error
}

func allScenarios() []scenarioDef {
	return []scenarioDef{
		{"A1", "Worker con un nodo apagado entrega 10 POST", scenarioA1},
		{"A2", "Relevo tras muerte del dueño entre 25 y 45 s", scenarioA2},
		{"A3", "Disco lleno y solo lectura aceptan y envían", scenarioA3},
		{"A4", "Partición de red y reconciliación", scenarioA4},
		{"A5", "Sincronización al volver sin revivir borrados", scenarioA5},
		{"A6", "Canal caído da 503 y al reparar da 200", scenarioA6},
		{"A7", "Rechazos idénticos en /sync", scenarioA7},
		{"A8", "Rutas privadas dan 404 en 8080 y en el Worker", scenarioA8},
		{"A9", "Unión de n3 sin reiniciar n1 ni n2", scenarioA9},
		{"A10", "Código usado/caducado y retiro de n3", scenarioA10},
		{"X1", "Correo TLS y STARTTLS con tildes y varios destinatarios", scenarioX1},
		{"X2", "Credencial inválida 422 y reintento manual", scenarioX2},
		{"X3", "Idempotencia mismo y distinto contenido en dos nodos", scenarioX3},
		{"X4", "Límite por token 429 con Retry-After", scenarioX4},
		{"X5", "Reinicio abrupto con pendientes", scenarioX5},
		{"X6", "Apagado ordenado cede pendientes sin esperar 30 s", scenarioX6},
		{"X7", "Logs sin secretos ni contenido de mensajes", scenarioX7},
		{"X8", "Conflicto de edición concurrente visible en el panel", scenarioX8},
	}
}

func waitForNodeCount(ctx context.Context, c *scenarioCluster, nodeID string, want int) error {
	return waitUntil(ctx, 45*time.Second, 500*time.Millisecond, fmt.Sprintf("%s vea %d nodos", nodeID, want), func() (bool, error) {
		var out struct {
			Nodes []struct {
				ID      string `json:"id"`
				Enabled bool   `json:"enabled"`
			} `json:"nodes"`
		}
		status, err := c.admins[nodeID].doJSON(ctx, http.MethodGet, "/api/cluster", nil, &out)
		if err != nil || status != http.StatusOK {
			return false, err
		}
		active := 0
		for _, n := range out.Nodes {
			if n.Enabled {
				active++
			}
		}
		return active >= want, nil
	})
}

func setupTwoNodes(ctx context.Context, env *dockerEnv, name string, secrets *secretRegistry) (*scenarioCluster, string, string, string, error) {
	c, err := newScenarioCluster(ctx, env, name)
	if err != nil {
		return nil, "", "", "", err
	}
	c.secrets = secrets
	if _, err := c.addNode(ctx, "n1"); err != nil {
		return c, "", "", "", err
	}
	if _, err := c.addNode(ctx, "n2"); err != nil {
		return c, "", "", "", err
	}
	if _, err := c.setupCreate(ctx, "n1"); err != nil {
		return c, "", "", "", err
	}
	inv, err := c.inviteNode(ctx, "n1", "n2", false)
	if err != nil {
		return c, "", "", "", err
	}
	if err := c.setupJoin(ctx, "n2", inv); err != nil {
		return c, "", "", "", err
	}
	if err := waitForNodeCount(ctx, c, "n1", 2); err != nil {
		return c, "", "", "", err
	}
	if err := waitForNodeCount(ctx, c, "n2", 2); err != nil {
		return c, "", "", "", err
	}
	_, tokID, tok, err := c.createClientAndToken(ctx, "n1", "Cliente "+name, 60)
	if err != nil {
		return c, "", "", "", err
	}
	destID, err := c.createTelegramDest(ctx, "n1", "TG "+name, defaultTGChat, defaultTGTok)
	if err != nil {
		return c, "", "", "", err
	}
	if err := c.setRoute(ctx, "n1", tokID, "", []string{destID}); err != nil {
		return c, "", "", "", err
	}
	// Espera a que n2 tenga el token listo.
	if err := waitUntil(ctx, 20*time.Second, 250*time.Millisecond, "n2 sincronice token y destino", func() (bool, error) {
		var out struct {
			Routes []any `json:"routes"`
		}
		status, err := c.admins["n2"].doJSON(ctx, http.MethodGet, "/api/routes", nil, &out)
		return err == nil && status == http.StatusOK && len(out.Routes) > 0, err
	}); err != nil {
		return c, "", "", "", err
	}
	return c, tokID, tok, destID, nil
}

func scenarioA1(ctx context.Context, env *dockerEnv, repoRoot, workerPath string, secrets *secretRegistry) error {
	c, _, tok, _, err := setupTwoNodes(ctx, env, "a1", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "A1")
	}
	if err != nil {
		return err
	}
	nodesJSON, _ := json.Marshal(map[string]string{
		"n1": c.nodes["n1"].publicURL,
		"n2": c.nodes["n2"].publicURL,
	})
	workerURL, stopWorker, err := startWorkerProcess(ctx, repoRoot, workerPath, string(nodesJSON))
	if err != nil {
		return err
	}
	defer stopWorker()
	workerClient := newAPIClient(workerURL)

	checkWithStopped := func(stopped, alive string) error {
		if _, err := env.run(ctx, "stop", c.nodes[stopped].container); err != nil {
			return err
		}
		if err := clearFakeMessages(ctx, c.controlURL); err != nil {
			return err
		}
		for i := range 10 {
			msg := fmt.Sprintf("a1-%s-%d", alive, i)
			secrets.add(msg)
			status, _, data, err := workerClient.notify(ctx, tok, fmt.Sprintf("a1-%s-%d", alive, i), map[string]any{"message": msg})
			if err != nil {
				return fmt.Errorf("POST %d con %s apagado: %w", i, stopped, err)
			}
			if status != http.StatusOK && status != http.StatusAccepted {
				return fmt.Errorf("POST %d con %s apagado devolvió %d: %s", i, stopped, status, string(data))
			}
		}
		if err := waitUntil(ctx, 20*time.Second, 250*time.Millisecond, "10 mensajes en canales falsos", func() (bool, error) {
			msgs, err := listFakeMessages(ctx, c.controlURL)
			return err == nil && len(msgs) >= 10, err
		}); err != nil {
			return err
		}
		if _, err := env.run(ctx, "start", c.nodes[stopped].container); err != nil {
			return err
		}
		if err := c.waitHealth(ctx, stopped); err != nil {
			return err
		}
		nodesJSON, _ = json.Marshal(map[string]string{
			"n1": c.nodes["n1"].publicURL,
			"n2": c.nodes["n2"].publicURL,
		})
		return nil
	}

	if err := checkWithStopped("n2", "n1"); err != nil {
		return err
	}
	stopWorker()
	workerURL, stopWorker, err = startWorkerProcess(ctx, repoRoot, workerPath, string(nodesJSON))
	if err != nil {
		return err
	}
	defer stopWorker()
	workerClient = newAPIClient(workerURL)
	return checkWithStopped("n1", "n2")
}

func scenarioA2(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, tok, _, err := setupTwoNodes(ctx, env, "a2", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "A2")
	}
	if err != nil {
		return err
	}
	if _, err := c.addNode(ctx, "n3"); err != nil {
		return err
	}
	inv3, err := c.inviteNode(ctx, "n1", "n3", false)
	if err != nil {
		return err
	}
	if err := c.setupJoin(ctx, "n3", inv3); err != nil {
		return err
	}
	if err := waitForNodeCount(ctx, c, "n1", 3); err != nil {
		return err
	}
	if err := setFakeBehavior(ctx, c.controlURL, map[string]any{"channel": "telegram", "credential": "*", "mode": "hang"}); err != nil {
		return err
	}
	msgText := "a2-relevo-urgente"
	secrets.add(msgText)
	status, _, data, err := c.publics["n1"].notify(ctx, tok, "a2-key-1", map[string]any{"message": msgText})
	if err != nil {
		return err
	}
	if status != http.StatusAccepted {
		return fmt.Errorf("esperaba 202 con canal colgado, obtuvo %d: %s", status, string(data))
	}
	killedAt := time.Now()
	if _, err := env.run(ctx, "kill", c.nodes["n1"].container); err != nil {
		return err
	}
	if err := clearFakeBehavior(ctx, c.controlURL); err != nil {
		return err
	}
	if err := waitUntil(ctx, 50*time.Second, 500*time.Millisecond, "entrega tras relevo", func() (bool, error) {
		msgs, err := listFakeMessages(ctx, c.controlURL)
		if err != nil {
			return false, err
		}
		for _, m := range msgs {
			if strings.Contains(m.Text, msgText) {
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		return err
	}
	elapsed := time.Since(killedAt)
	if elapsed < 25*time.Second || elapsed > 45*time.Second {
		return fmt.Errorf("relevo llegó en %s, fuera del rango 25s–45s", elapsed.Round(time.Second))
	}
	return nil
}

func scenarioA3(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, err := newScenarioCluster(ctx, env, "a3")
	if c != nil {
		defer c.saveAllLogs(ctx, "A3")
	}
	if err != nil {
		return err
	}
	c.secrets = secrets

	// Nodo con tmpfs pequeño llenado a propósito.
	if _, err := c.addNode(ctx, "n1", func(s *nodeSpec) {
		s.dataMount = "type=tmpfs,destination=/data,tmpfs-size=1048576,tmpfs-mode=1777"
	}); err != nil {
		return err
	}
	if _, err := c.setupCreate(ctx, "n1"); err != nil {
		return err
	}
	_, tokID, tok, err := c.createClientAndToken(ctx, "n1", "A3", 60)
	if err != nil {
		return err
	}
	destID, err := c.createTelegramDest(ctx, "n1", "TG A3", defaultTGChat, defaultTGTok)
	if err != nil {
		return err
	}
	if err := c.setRoute(ctx, "n1", tokID, "", []string{destID}); err != nil {
		return err
	}
	// Llenamos /data con docker cp (funciona sobre scratch).
	filler := make([]byte, 900*1024)
	_ = env.copyTo(ctx, c.nodes["n1"].container, "/data/fill.bin", filler)
	msg1 := "a3-disco-lleno"
	secrets.add(msg1)
	status, _, data, err := c.publics["n1"].notify(ctx, tok, "a3-full", map[string]any{"message": msg1})
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("POST con disco lleno: status=%d err=%v body=%s", status, err, string(data))
	}

	// Segundo nodo: preparamos un volumen configurado y lo arrancamos en solo lectura.
	roVol, err := env.createVolume(ctx, "a3-data-ro")
	if err != nil {
		return err
	}
	if err := env.chownVolume(ctx, roVol, "65532:65532"); err != nil {
		return err
	}
	if _, err := c.addNode(ctx, "seed", func(s *nodeSpec) {
		s.dataVolume = roVol
	}); err != nil {
		return err
	}
	if _, err := c.setupCreate(ctx, "seed"); err != nil {
		return err
	}
	_, tokID2, tok2, err := c.createClientAndToken(ctx, "seed", "A3 RO", 60)
	if err != nil {
		return err
	}
	destID2, err := c.createTelegramDest(ctx, "seed", "TG A3 RO", defaultTGChat, defaultTGTok)
	if err != nil {
		return err
	}
	if err := c.setRoute(ctx, "seed", tokID2, "", []string{destID2}); err != nil {
		return err
	}
	_, _ = env.run(ctx, "rm", "-f", c.nodes["seed"].container)
	if _, err := c.addNode(ctx, "ro", func(s *nodeSpec) {
		s.dataVolume = roVol
		s.readOnly = true
	}); err != nil {
		return err
	}
	msg2 := "a3-solo-lectura"
	secrets.add(msg2)
	status, _, data, err = c.publics["ro"].notify(ctx, tok2, "a3-ro", map[string]any{"message": msg2})
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("POST con /data en solo lectura: status=%d err=%v body=%s", status, err, string(data))
	}
	return nil
}

func scenarioA4(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, tok, _, err := setupTwoNodes(ctx, env, "a4", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "A4")
	}
	if err != nil {
		return err
	}
	if err := env.disconnectNetwork(ctx, c.meshNet, c.nodes["n2"].container); err != nil {
		return err
	}
	// Comprueba que el puerto publicado de n2 sigue respondiendo tras desconectar la malla.
	if resp, err := http.Get(c.nodes["n2"].publicURL + "/health"); err != nil {
		return fmt.Errorf("puerto publicado de n2 inaccesible tras desconectar la malla: %w", err)
	} else {
		_ = resp.Body.Close()
	}

	m1, m2 := "a4-n1", "a4-n2"
	secrets.add(m1)
	secrets.add(m2)
	if st, _, d, err := c.publics["n1"].notify(ctx, tok, "a4-k1", map[string]any{"message": m1}); err != nil || st != http.StatusOK {
		return fmt.Errorf("POST n1 aislado: %d %v %s", st, err, string(d))
	}
	if st, _, d, err := c.publics["n2"].notify(ctx, tok, "a4-k2", map[string]any{"message": m2}); err != nil || st != http.StatusOK {
		return fmt.Errorf("POST n2 aislado: %d %v %s", st, err, string(d))
	}
	msgs, err := listFakeMessages(ctx, c.controlURL)
	if err != nil {
		return err
	}
	var got1, got2 bool
	for _, m := range msgs {
		if strings.Contains(m.Text, m1) {
			got1 = true
		}
		if strings.Contains(m.Text, m2) {
			got2 = true
		}
	}
	if !got1 || !got2 {
		return fmt.Errorf("mensajes aislados incompletos: got1=%v got2=%v", got1, got2)
	}
	if err := env.connectNetwork(ctx, c.meshNet, c.nodes["n2"].container, "n2"); err != nil {
		return err
	}
	return waitUntil(ctx, 30*time.Second, 500*time.Millisecond, "convergencia sin pendientes", func() (bool, error) {
		var c1, c2 struct {
			Queue struct {
				Owned int `json:"owned"`
			} `json:"queue"`
		}
		if s, err := c.admins["n1"].doJSON(ctx, http.MethodGet, "/api/cluster", nil, &c1); err != nil || s != http.StatusOK {
			return false, err
		}
		if s, err := c.admins["n2"].doJSON(ctx, http.MethodGet, "/api/cluster", nil, &c2); err != nil || s != http.StatusOK {
			return false, err
		}
		return c1.Queue.Owned == 0 && c2.Queue.Owned == 0, nil
	})
}

func scenarioA5(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, tok, destID, err := setupTwoNodes(ctx, env, "a5", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "A5")
	}
	if err != nil {
		return err
	}
	editClientID, editTokID, _, err := c.createClientAndToken(ctx, "n1", "Editar", 60)
	if err != nil {
		return err
	}
	if _, err := env.run(ctx, "stop", c.nodes["n2"].container); err != nil {
		return err
	}
	// Crear cliente nuevo, editar existente, borrar destino y revocar token.
	var newCl struct {
		ID string `json:"id"`
	}
	if st, err := c.admins["n1"].doJSON(ctx, http.MethodPost, "/api/clients", map[string]any{"name": "Creado Offline"}, &newCl); err != nil || st != http.StatusCreated {
		return fmt.Errorf("crear cliente offline: %d %v", st, err)
	}
	if st, _, _, err := c.admins["n1"].do(ctx, http.MethodPatch, "/api/clients/"+editClientID, map[string]any{"name": "Editado Offline"}, nil); err != nil || st != http.StatusOK {
		return fmt.Errorf("editar cliente offline: %d %v", st, err)
	}
	if st, _, _, err := c.admins["n1"].do(ctx, http.MethodDelete, "/api/destinations/"+destID, nil, nil); err != nil || st != http.StatusNoContent {
		return fmt.Errorf("borrar destino offline: %d %v", st, err)
	}
	if st, _, _, err := c.admins["n1"].do(ctx, http.MethodDelete, "/api/clients/"+editClientID+"/tokens/"+editTokID, nil, nil); err != nil || st != http.StatusNoContent {
		return fmt.Errorf("revocar token offline: %d %v", st, err)
	}
	if _, err := env.run(ctx, "start", c.nodes["n2"].container); err != nil {
		return err
	}
	if err := c.waitHealth(ctx, "n2"); err != nil {
		return err
	}
	if err := c.login(ctx, "n2"); err != nil {
		return err
	}
	return waitUntil(ctx, 60*time.Second, 500*time.Millisecond, "n2 sincronizado sin borrados", func() (bool, error) {
		var cls struct {
			Clients []struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"clients"`
		}
		if s, err := c.admins["n2"].doJSON(ctx, http.MethodGet, "/api/clients", nil, &cls); err != nil || s != http.StatusOK {
			return false, err
		}
		var sawNew, sawEdited bool
		for _, cl := range cls.Clients {
			if cl.ID == newCl.ID && cl.Name == "Creado Offline" {
				sawNew = true
			}
			if cl.ID == editClientID && cl.Name == "Editado Offline" {
				sawEdited = true
			}
		}
		var dsts struct {
			Destinations []struct {
				ID string `json:"id"`
			} `json:"destinations"`
		}
		if s, err := c.admins["n2"].doJSON(ctx, http.MethodGet, "/api/destinations", nil, &dsts); err != nil || s != http.StatusOK {
			return false, err
		}
		destGone := true
		for _, d := range dsts.Destinations {
			if d.ID == destID {
				destGone = false
			}
		}
		st, _, _, _ := c.publics["n2"].notify(ctx, tok, "a5-check", map[string]any{"message": "x"})
		return sawNew && sawEdited && destGone && st != http.StatusOK, nil
	})
}

func scenarioA6(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, err := newScenarioCluster(ctx, env, "a6")
	if c != nil {
		defer c.saveAllLogs(ctx, "A6")
	}
	if err != nil {
		return err
	}
	c.secrets = secrets
	if _, err := c.addNode(ctx, "n1"); err != nil {
		return err
	}
	if _, err := c.setupCreate(ctx, "n1"); err != nil {
		return err
	}
	_, tokID, tok, err := c.createClientAndToken(ctx, "n1", "A6", 60)
	if err != nil {
		return err
	}
	destID, err := c.createTelegramDest(ctx, "n1", "TG A6", defaultTGChat, defaultTGTok)
	if err != nil {
		return err
	}
	if err := c.setRoute(ctx, "n1", tokID, "", []string{destID}); err != nil {
		return err
	}
	if err := setFakeBehavior(ctx, c.controlURL, map[string]any{"channel": "telegram", "credential": "*", "mode": "server_error"}); err != nil {
		return err
	}
	start := time.Now()
	status, _, data, err := c.publics["n1"].notify(ctx, tok, "a6-k1", map[string]any{"message": "a6-test"})
	elapsed := time.Since(start)
	if err != nil {
		return err
	}
	if status != http.StatusServiceUnavailable {
		return fmt.Errorf("esperaba 503 con canal en error, obtuvo %d: %s", status, string(data))
	}
	if elapsed < 4500*time.Millisecond || elapsed > 7500*time.Millisecond {
		return fmt.Errorf("503 tardó %s, esperaba entre 5 y 6 s", elapsed.Round(time.Millisecond))
	}
	if err := clearFakeBehavior(ctx, c.controlURL); err != nil {
		return err
	}
	return waitUntil(ctx, 25*time.Second, 500*time.Millisecond, "reintento devuelve 200", func() (bool, error) {
		st, _, _, err := c.publics["n1"].notify(ctx, tok, "a6-k1", map[string]any{"message": "a6-test"})
		return err == nil && st == http.StatusOK, err
	})
}

func scenarioA7(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, _, _, err := setupTwoNodes(ctx, env, "a7", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "A7")
	}
	if err != nil {
		return err
	}
	rawKey, err := env.copyFrom(ctx, c.nodes["n1"].container, "/data/cluster.key")
	if err != nil {
		return fmt.Errorf("leer cluster.key con docker cp: %w", err)
	}
	_, clusterKey, err := parseClusterKey(rawKey)
	if err != nil {
		return err
	}
	hc := &http.Client{Timeout: 10 * time.Second}
	validEnv, err := makeSyncEnvelope(clusterKey, "n2", "n1", time.Now(), "config_digest", map[string]any{"entries": []any{}})
	if err != nil {
		return err
	}
	st, _, _, err := postSyncEnvelope(hc, c.nodes["n1"].publicURL, validEnv)
	if err != nil || st != http.StatusOK {
		return fmt.Errorf("sobre válido esperaba 200, obtuvo %d (err=%v)", st, err)
	}

	var refBody string
	assert404 := func(name string, env SyncEnvelope) error {
		st, _, body, err := postSyncEnvelope(hc, c.nodes["n1"].publicURL, env)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if st != http.StatusNotFound {
			return fmt.Errorf("%s esperaba 404, obtuvo %d", name, st)
		}
		if refBody == "" {
			refBody = string(body)
		} else if string(body) != refBody {
			return fmt.Errorf("%s devolvió cuerpo 404 distinto", name)
		}
		return nil
	}

	// Repetición del mismo sobre.
	if err := assert404("repetido", validEnv); err != nil {
		return err
	}
	// Byte alterado en data.
	badData := validEnv
	badData.ID, _ = randomHex(16)
	raw, _ := base64.StdEncoding.DecodeString(badData.Data)
	raw[0] ^= 0xff
	badData.Data = base64.StdEncoding.EncodeToString(raw)
	if err := assert404("data alterado", badData); err != nil {
		return err
	}
	// Hora vieja.
	oldEnv, _ := makeSyncEnvelope(clusterKey, "n2", "n1", time.Now().Add(-5*time.Minute), "config_digest", map[string]any{"entries": []any{}})
	if err := assert404("hora vieja", oldEnv); err != nil {
		return err
	}
	// Emisor inexistente.
	ghostEnv, _ := makeSyncEnvelope(clusterKey, "fantasma", "n1", time.Now(), "config_digest", map[string]any{"entries": []any{}})
	return assert404("emisor inexistente", ghostEnv)
}

func scenarioA8(ctx context.Context, env *dockerEnv, repoRoot, workerPath string, secrets *secretRegistry) error {
	c, _, _, _, err := setupTwoNodes(ctx, env, "a8", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "A8")
	}
	if err != nil {
		return err
	}
	nodesJSON, _ := json.Marshal(map[string]string{
		"n1": c.nodes["n1"].publicURL,
		"n2": c.nodes["n2"].publicURL,
	})
	workerURL, stopWorker, err := startWorkerProcess(ctx, repoRoot, workerPath, string(nodesJSON))
	if err != nil {
		return err
	}
	defer stopWorker()

	paths := []string{"/", "/api", "/api/setup", "/index.html", "/api/../api/setup", "//api", "/API", "/Notify"}
	for _, base := range []string{c.nodes["n1"].publicURL, workerURL} {
		for _, p := range paths {
			resp, err := http.Get(base + p)
			if err != nil {
				return fmt.Errorf("GET %s%s: %w", base, p, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusNotFound {
				return fmt.Errorf("GET %s%s esperaba 404, obtuvo %d", base, p, resp.StatusCode)
			}
		}
	}
	return nil
}

func scenarioA9(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, tok, _, err := setupTwoNodes(ctx, env, "a9", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "A9")
	}
	if err != nil {
		return err
	}
	if _, err := c.addNode(ctx, "n3"); err != nil {
		return err
	}
	inv3, err := c.inviteNode(ctx, "n1", "n3", false)
	if err != nil {
		return err
	}
	if err := c.setupJoin(ctx, "n3", inv3); err != nil {
		return err
	}
	if err := waitForNodeCount(ctx, c, "n2", 3); err != nil {
		return err
	}
	st, _, data, err := c.publics["n3"].notify(ctx, tok, "a9-k1", map[string]any{"message": "hola desde n3"})
	if err != nil || (st != http.StatusOK && st != http.StatusAccepted) {
		return fmt.Errorf("POST en n3 tras unirse: status=%d err=%v body=%s", st, err, string(data))
	}
	return nil
}

func scenarioA10(ctx context.Context, env *dockerEnv, repoRoot, _ string, secrets *secretRegistry) error {
	c, _, _, _, err := setupTwoNodes(ctx, env, "a10", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "A10")
	}
	if err != nil {
		return err
	}
	if _, err := c.addNode(ctx, "n3"); err != nil {
		return err
	}
	inv3, err := c.inviteNode(ctx, "n1", "n3", false)
	if err != nil {
		return err
	}
	if err := c.setupJoin(ctx, "n3", inv3); err != nil {
		return err
	}
	if err := waitForNodeCount(ctx, c, "n1", 3); err != nil {
		return err
	}

	// Código usado debe rechazarse.
	if _, err := c.addNode(ctx, "n4"); err != nil {
		return err
	}
	if err := c.setupJoin(ctx, "n4", inv3); err == nil {
		return fmt.Errorf("el código de invitación reutilizado fue aceptado")
	}

	// Código caducado: cubierto por la prueba unitaria de Go con reloj simulado.
	cmd := exec.CommandContext(ctx, "go", "test", "./internal/setup/...")
	cmd.Dir = repoRoot
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("go test ./internal/setup/... falló: %w (%s)", err, string(out))
	}

	// Retirar n3: sus peticiones con la clave vieja deben dar 404.
	oldKeyRaw, err := env.copyFrom(ctx, c.nodes["n3"].container, "/data/cluster.key")
	if err != nil {
		return err
	}
	_, oldKey, err := parseClusterKey(oldKeyRaw)
	if err != nil {
		return err
	}
	st, _, data, err := c.admins["n1"].do(ctx, http.MethodDelete, "/api/cluster/nodes/n3", nil, nil)
	if err != nil || st != http.StatusOK {
		return fmt.Errorf("DELETE n3: %d %v %s", st, err, string(data))
	}
	hc := &http.Client{Timeout: 10 * time.Second}
	return waitUntil(ctx, 20*time.Second, 500*time.Millisecond, "n3 rechazado tras retiro", func() (bool, error) {
		e, err := makeSyncEnvelope(oldKey, "n3", "n1", time.Now(), "config_digest", map[string]any{"entries": []any{}})
		if err != nil {
			return false, err
		}
		code, _, _, err := postSyncEnvelope(hc, c.nodes["n1"].publicURL, e)
		return err == nil && code == http.StatusNotFound, err
	})
}

func scenarioX1(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, err := newScenarioCluster(ctx, env, "x1")
	if c != nil {
		defer c.saveAllLogs(ctx, "X1")
	}
	if err != nil {
		return err
	}
	c.secrets = secrets
	if _, err := c.addNode(ctx, "n1"); err != nil {
		return err
	}
	if _, err := c.setupCreate(ctx, "n1"); err != nil {
		return err
	}
	_, tokID, tok, err := c.createClientAndToken(ctx, "n1", "X1", 60)
	if err != nil {
		return err
	}
	dTLS, err := c.createEmailDest(ctx, "n1", "Correo TLS", 465, "tls", "u1", "p1", []string{"a@lab.test", "b@lab.test"})
	if err != nil {
		return err
	}
	dStart, err := c.createEmailDest(ctx, "n1", "Correo STARTTLS", 587, "starttls", "u2", "p2", []string{"c@lab.test", "d@lab.test"})
	if err != nil {
		return err
	}
	if err := c.setRoute(ctx, "n1", tokID, "", []string{dTLS, dStart}); err != nil {
		return err
	}
	st, _, data, err := c.publics["n1"].notify(ctx, tok, "x1-k1", map[string]any{
		"title":   "Aviso con ñ y á",
		"message": "Cuerpo con é, í, ó y ú",
	})
	if err != nil || st != http.StatusOK {
		return fmt.Errorf("POST X1: %d %v %s", st, err, string(data))
	}
	msgs, err := listFakeMessages(ctx, c.controlURL)
	if err != nil {
		return err
	}
	var sawTLS, sawStart bool
	for _, m := range msgs {
		if m.Channel == "smtp" && m.Security == "tls" && strings.Contains(m.Subject, "ñ") && strings.Contains(m.Text, "é") {
			sawTLS = true
		}
		if m.Channel == "smtp" && m.Security == "starttls" && strings.Contains(m.Subject, "ñ") && strings.Contains(m.Text, "é") {
			sawStart = true
		}
	}
	if !sawTLS || !sawStart {
		return fmt.Errorf("faltan entregas SMTP esperadas: tls=%v starttls=%v (total=%d)", sawTLS, sawStart, len(msgs))
	}
	return nil
}

func scenarioX2(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, err := newScenarioCluster(ctx, env, "x2")
	if c != nil {
		defer c.saveAllLogs(ctx, "X2")
	}
	if err != nil {
		return err
	}
	c.secrets = secrets
	if _, err := c.addNode(ctx, "n1"); err != nil {
		return err
	}
	if _, err := c.setupCreate(ctx, "n1"); err != nil {
		return err
	}
	_, tokID, tok, err := c.createClientAndToken(ctx, "n1", "X2", 60)
	if err != nil {
		return err
	}
	destID, err := c.createTelegramDest(ctx, "n1", "TG X2", defaultTGChat, defaultTGTok)
	if err != nil {
		return err
	}
	if err := c.setRoute(ctx, "n1", tokID, "", []string{destID}); err != nil {
		return err
	}
	if err := setFakeBehavior(ctx, c.controlURL, map[string]any{"channel": "telegram", "credential": defaultTGTok, "mode": "unauthorized"}); err != nil {
		return err
	}
	var resp struct {
		ID string `json:"id"`
	}
	st, _, data, err := c.publics["n1"].notify(ctx, tok, "x2-k1", map[string]any{"message": "x2-msg"})
	if err != nil || st != http.StatusUnprocessableEntity {
		return fmt.Errorf("credencial inválida esperaba 422, obtuvo %d: %s", st, string(data))
	}
	if err := json.Unmarshal(data, &resp); err != nil || resp.ID == "" {
		return fmt.Errorf("respuesta 422 sin id: %s", string(data))
	}
	if err := clearFakeBehavior(ctx, c.controlURL); err != nil {
		return err
	}
	st, _, data, err = c.admins["n1"].do(ctx, http.MethodPost, "/api/messages/"+resp.ID+"/retry", nil, nil)
	if err != nil || st != http.StatusAccepted {
		return fmt.Errorf("retry manual esperaba 202, obtuvo %d: %s", st, string(data))
	}
	return waitUntil(ctx, 20*time.Second, 300*time.Millisecond, "mensaje enviado tras retry", func() (bool, error) {
		var m struct {
			Status string `json:"status"`
		}
		s, err := c.admins["n1"].doJSON(ctx, http.MethodGet, "/api/messages/"+resp.ID, nil, &m)
		return err == nil && s == http.StatusOK && m.Status == "sent", err
	})
}

func scenarioX3(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, tok, _, err := setupTwoNodes(ctx, env, "x3", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "X3")
	}
	if err != nil {
		return err
	}
	if st, _, d, err := c.publics["n1"].notify(ctx, tok, "x3-key", map[string]any{"message": "original"}); err != nil || st != http.StatusOK {
		return fmt.Errorf("primer POST X3: %d %v %s", st, err, string(d))
	}
	if st, _, d, err := c.publics["n1"].notify(ctx, tok, "x3-key", map[string]any{"message": "original"}); err != nil || st != http.StatusOK {
		return fmt.Errorf("repetido mismo nodo: %d %v %s", st, err, string(d))
	}
	if st, _, d, err := c.publics["n1"].notify(ctx, tok, "x3-key", map[string]any{"message": "distinto"}); err != nil || st != http.StatusConflict {
		return fmt.Errorf("conflicto mismo nodo esperaba 409, obtuvo %d: %s", st, string(d))
	}
	if st, _, d, err := c.publics["n2"].notify(ctx, tok, "x3-key", map[string]any{"message": "distinto"}); err != nil || st != http.StatusConflict {
		return fmt.Errorf("conflicto otro nodo esperaba 409, obtuvo %d: %s", st, string(d))
	}
	msgs, err := listFakeMessages(ctx, c.controlURL)
	if err != nil {
		return err
	}
	if len(msgs) != 1 {
		return fmt.Errorf("esperaba 1 solo envío real, obtuvo %d", len(msgs))
	}
	return nil
}

func scenarioX4(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, err := newScenarioCluster(ctx, env, "x4")
	if c != nil {
		defer c.saveAllLogs(ctx, "X4")
	}
	if err != nil {
		return err
	}
	c.secrets = secrets
	if _, err := c.addNode(ctx, "n1"); err != nil {
		return err
	}
	if _, err := c.setupCreate(ctx, "n1"); err != nil {
		return err
	}
	_, tokID1, tok1, err := c.createClientAndToken(ctx, "n1", "Limitado", 1)
	if err != nil {
		return err
	}
	_, tokID2, tok2, err := c.createClientAndToken(ctx, "n1", "Libre", 60)
	if err != nil {
		return err
	}
	destID, err := c.createTelegramDest(ctx, "n1", "TG X4", defaultTGChat, defaultTGTok)
	if err != nil {
		return err
	}
	if err := c.setRoute(ctx, "n1", tokID1, "", []string{destID}); err != nil {
		return err
	}
	if err := c.setRoute(ctx, "n1", tokID2, "", []string{destID}); err != nil {
		return err
	}
	if st, _, d, err := c.publics["n1"].notify(ctx, tok1, "x4-1", map[string]any{"message": "uno"}); err != nil || st != http.StatusOK {
		return fmt.Errorf("primer POST tok1: %d %v %s", st, err, string(d))
	}
	st, hdr, d, err := c.publics["n1"].notify(ctx, tok1, "x4-2", map[string]any{"message": "dos"})
	if err != nil || st != http.StatusTooManyRequests {
		return fmt.Errorf("segundo POST tok1 esperaba 429, obtuvo %d: %s", st, string(d))
	}
	if ra, err := strconv.Atoi(hdr.Get("Retry-After")); err != nil || ra < 1 {
		return fmt.Errorf("Retry-After inválido: %q", hdr.Get("Retry-After"))
	}
	if st, _, d, err := c.publics["n1"].notify(ctx, tok2, "x4-3", map[string]any{"message": "libre"}); err != nil || st != http.StatusOK {
		return fmt.Errorf("POST tok2 no debió verse afectado: %d %v %s", st, err, string(d))
	}
	return nil
}

func scenarioX5(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, tok, _, err := setupTwoNodes(ctx, env, "x5", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "X5")
	}
	if err != nil {
		return err
	}
	if err := setFakeBehavior(ctx, c.controlURL, map[string]any{"channel": "telegram", "credential": "*", "mode": "hang"}); err != nil {
		return err
	}
	msg := "x5-reinicio"
	secrets.add(msg)
	if st, _, d, err := c.publics["n1"].notify(ctx, tok, "x5-k1", map[string]any{"message": msg}); err != nil || st != http.StatusAccepted {
		return fmt.Errorf("esperaba 202 antes de kill: %d %v %s", st, err, string(d))
	}
	if _, err := env.run(ctx, "kill", c.nodes["n1"].container); err != nil {
		return err
	}
	if err := clearFakeBehavior(ctx, c.controlURL); err != nil {
		return err
	}
	if _, err := env.run(ctx, "start", c.nodes["n1"].container); err != nil {
		return err
	}
	if err := c.waitHealth(ctx, "n1"); err != nil {
		return err
	}
	return waitUntil(ctx, 25*time.Second, 300*time.Millisecond, "pendiente enviado tras reinicio", func() (bool, error) {
		msgs, err := listFakeMessages(ctx, c.controlURL)
		if err != nil {
			return false, err
		}
		for _, m := range msgs {
			if strings.Contains(m.Text, msg) {
				return true, nil
			}
		}
		return false, nil
	})
}

func scenarioX6(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, tok, _, err := setupTwoNodes(ctx, env, "x6", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "X6")
	}
	if err != nil {
		return err
	}
	if err := setFakeBehavior(ctx, c.controlURL, map[string]any{"channel": "telegram", "credential": "*", "mode": "hang"}); err != nil {
		return err
	}
	msg := "x6-ordenado"
	secrets.add(msg)
	if st, _, d, err := c.publics["n1"].notify(ctx, tok, "x6-k1", map[string]any{"message": msg}); err != nil || st != http.StatusAccepted {
		return fmt.Errorf("esperaba 202 antes de SIGTERM: %d %v %s", st, err, string(d))
	}
	stopAt := time.Now()
	if _, err := env.run(ctx, "stop", "--time", "15", c.nodes["n1"].container); err != nil {
		return err
	}
	if err := clearFakeBehavior(ctx, c.controlURL); err != nil {
		return err
	}
	if err := waitUntil(ctx, 25*time.Second, 300*time.Millisecond, "cesión tras apagado ordenado", func() (bool, error) {
		msgs, err := listFakeMessages(ctx, c.controlURL)
		if err != nil {
			return false, err
		}
		for _, m := range msgs {
			if strings.Contains(m.Text, msg) {
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		return err
	}
	if elapsed := time.Since(stopAt); elapsed >= 30*time.Second {
		return fmt.Errorf("cesión tardó %s, debía ser menor a 30s", elapsed.Round(time.Second))
	}
	return nil
}

func scenarioX7(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, tok, _, err := setupTwoNodes(ctx, env, "x7", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "X7")
	}
	if err != nil {
		return err
	}
	secretMsg := "secreto-no-loguear-x7"
	secretTitle := "titulo-no-loguear-x7"
	secretKey := "idemp-no-loguear-x7"
	secrets.add(secretMsg)
	secrets.add(secretTitle)
	secrets.add(secretKey)
	if st, _, d, err := c.publics["n1"].notify(ctx, tok, secretKey, map[string]any{"title": secretTitle, "message": secretMsg}); err != nil || st != http.StatusOK {
		return fmt.Errorf("POST X7: %d %v %s", st, err, string(d))
	}
	for _, n := range c.nodes {
		logs, err := env.logs(ctx, n.container)
		if err != nil {
			return err
		}
		for _, s := range secrets.all() {
			if len(s) >= 6 && strings.Contains(logs, s) {
				return fmt.Errorf("log de %s contiene un secreto filtrado", n.name)
			}
		}
	}
	return nil
}

func scenarioX8(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, _, _, err := setupTwoNodes(ctx, env, "x8", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "X8")
	}
	if err != nil {
		return err
	}
	var cl struct {
		ID string `json:"id"`
	}
	if st, err := c.admins["n1"].doJSON(ctx, http.MethodPost, "/api/clients", map[string]any{"name": "Inicial"}, &cl); err != nil || st != http.StatusCreated {
		return fmt.Errorf("crear cliente X8: %d %v", st, err)
	}
	if err := waitUntil(ctx, 20*time.Second, 250*time.Millisecond, "n2 tenga cliente inicial", func() (bool, error) {
		st, _, _, err := c.admins["n2"].do(ctx, http.MethodGet, "/api/clients/"+cl.ID, nil, nil)
		return err == nil && st == http.StatusOK, err
	}); err != nil {
		return err
	}
	if err := env.disconnectNetwork(ctx, c.meshNet, c.nodes["n2"].container); err != nil {
		return err
	}
	var wg sync.WaitGroup
	var err1, err2 error
	wg.Add(2)
	go func() {
		defer wg.Done()
		st, _, d, err := c.admins["n1"].do(ctx, http.MethodPatch, "/api/clients/"+cl.ID, map[string]any{"name": "Desde N1"}, nil)
		if err != nil || st != http.StatusOK {
			err1 = fmt.Errorf("PATCH n1: %d %v %s", st, err, string(d))
		}
	}()
	go func() {
		defer wg.Done()
		st, _, d, err := c.admins["n2"].do(ctx, http.MethodPatch, "/api/clients/"+cl.ID, map[string]any{"name": "Desde N2"}, nil)
		if err != nil || st != http.StatusOK {
			err2 = fmt.Errorf("PATCH n2: %d %v %s", st, err, string(d))
		}
	}()
	wg.Wait()
	if err1 != nil {
		return err1
	}
	if err2 != nil {
		return err2
	}
	if err := env.connectNetwork(ctx, c.meshNet, c.nodes["n2"].container, "n2"); err != nil {
		return err
	}
	return waitUntil(ctx, 45*time.Second, 500*time.Millisecond, "conflicto visible y convergencia", func() (bool, error) {
		var c1, c2 struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if s, err := c.admins["n1"].doJSON(ctx, http.MethodGet, "/api/clients/"+cl.ID, nil, &c1); err != nil || s != http.StatusOK {
			return false, err
		}
		if s, err := c.admins["n2"].doJSON(ctx, http.MethodGet, "/api/clients/"+cl.ID, nil, &c2); err != nil || s != http.StatusOK {
			return false, err
		}
		if c1.Name != c2.Name {
			return false, nil
		}
		var cl1, cl2 struct {
			Conflicts []any `json:"conflicts"`
		}
		_, _ = c.admins["n1"].doJSON(ctx, http.MethodGet, "/api/cluster", nil, &cl1)
		_, _ = c.admins["n2"].doJSON(ctx, http.MethodGet, "/api/cluster", nil, &cl2)
		return len(cl1.Conflicts) > 0 || len(cl2.Conflicts) > 0, nil
	})
}
