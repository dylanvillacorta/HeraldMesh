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
		expected := make([]string, 0, 10)
		for i := range 10 {
			msg := fmt.Sprintf("a1-%s-%d", alive, i)
			expected = append(expected, msg)
			secrets.add(msg)
			status, _, data, err := workerClient.notify(ctx, tok, msg, map[string]any{"message": msg})
			if err != nil {
				return fmt.Errorf("POST %d con %s apagado: %w", i, stopped, err)
			}
			if status != http.StatusOK && status != http.StatusAccepted {
				return fmt.Errorf("POST %d con %s apagado devolvió %d: %s", i, stopped, status, string(data))
			}
		}
		if err := waitUntil(ctx, 20*time.Second, 250*time.Millisecond, "10 mensajes distintos en canales falsos", func() (bool, error) {
			msgs, err := listFakeMessages(ctx, c.controlURL)
			if err != nil {
				return false, err
			}
			for _, want := range expected {
				found := false
				for _, m := range msgs {
					if strings.Contains(m.Text, want) {
						found = true
						break
					}
				}
				if !found {
					return false, nil
				}
			}
			return true, nil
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
	if err := waitForNodeCount(ctx, c, "n2", 3); err != nil {
		return err
	}
	if err := waitForNodeCount(ctx, c, "n3", 3); err != nil {
		return err
	}
	if err := waitUntil(ctx, 20*time.Second, 250*time.Millisecond, "n3 sincronice ruta", func() (bool, error) {
		var out struct {
			Routes []any `json:"routes"`
		}
		s, err := c.admins["n3"].doJSON(ctx, http.MethodGet, "/api/routes", nil, &out)
		return err == nil && s == http.StatusOK && len(out.Routes) > 0, err
	}); err != nil {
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
	// Llenamos /data (tmpfs 1 MiB) con docker cp hasta agotar el espacio real.
	chunkIdx := 0
	var filledAny bool
	var hitFull bool
	for _, size := range []int{256 * 1024, 64 * 1024, 16 * 1024, 4 * 1024} {
		filler := make([]byte, size)
		for chunkIdx < 64 {
			err := env.copyTo(ctx, c.nodes["n1"].container, fmt.Sprintf("/data/fill-%d.bin", chunkIdx), filler)
			if err == nil {
				filledAny = true
				chunkIdx++
				continue
			}
			if strings.Contains(strings.ToLower(err.Error()), "no space left") {
				hitFull = true
				break
			}
			return fmt.Errorf("llenar tmpfs /data: %w", err)
		}
		if hitFull {
			break
		}
	}
	if !filledAny || !hitFull {
		return fmt.Errorf("no se pudo confirmar disco lleno en tmpfs (filledAny=%v hitFull=%v)", filledAny, hitFull)
	}
	msg1 := "a3-disco-lleno"
	secrets.add(msg1)
	status, _, data, err := c.publics["n1"].notify(ctx, tok, "a3-full", map[string]any{"message": msg1})
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("POST con disco lleno: status=%d err=%v body=%s", status, err, string(data))
	}
	if err := waitUntil(ctx, 15*time.Second, 200*time.Millisecond, "entrega con disco lleno", func() (bool, error) {
		msgs, err := listFakeMessages(ctx, c.controlURL)
		if err != nil {
			return false, err
		}
		for _, m := range msgs {
			if strings.Contains(m.Text, msg1) {
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		return err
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
	if _, err := env.run(ctx, "rm", "-f", c.nodes["seed"].container); err != nil {
		return fmt.Errorf("eliminar nodo seed: %w", err)
	}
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
	return waitUntil(ctx, 15*time.Second, 200*time.Millisecond, "entrega con /data solo lectura", func() (bool, error) {
		msgs, err := listFakeMessages(ctx, c.controlURL)
		if err != nil {
			return false, err
		}
		for _, m := range msgs {
			if strings.Contains(m.Text, msg2) {
				return true, nil
			}
		}
		return false, nil
	})
}

func scenarioA4(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, tokID, tok, _, err := setupTwoNodes(ctx, env, "a4", secrets)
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
	if st, _, err := httpGetStatus(ctx, c.nodes["n2"].publicURL+"/health", 3*time.Second); err != nil || st != http.StatusOK {
		return fmt.Errorf("puerto publicado de n2 inaccesible tras desconectar la malla: status=%d err=%v", st, err)
	}

	m1, m2 := "a4-n1", "a4-n2"
	id1, id2 := computeMessageID(tokID, "a4-k1"), computeMessageID(tokID, "a4-k2")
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
	return waitUntil(ctx, 30*time.Second, 500*time.Millisecond, "convergencia sin pendientes y mismo estado", func() (bool, error) {
		var c1, c2 struct {
			Queue struct {
				Owned  int `json:"owned"`
				Copies int `json:"copies"`
			} `json:"queue"`
		}
		if s, err := c.admins["n1"].doJSON(ctx, http.MethodGet, "/api/cluster", nil, &c1); err != nil || s != http.StatusOK {
			return false, err
		}
		if s, err := c.admins["n2"].doJSON(ctx, http.MethodGet, "/api/cluster", nil, &c2); err != nil || s != http.StatusOK {
			return false, err
		}
		if c1.Queue.Owned != 0 || c2.Queue.Owned != 0 || c1.Queue.Copies != 0 || c2.Queue.Copies != 0 {
			return false, nil
		}
		for _, nid := range []string{"n1", "n2"} {
			for _, mid := range []string{id1, id2} {
				var m struct {
					Status string `json:"status"`
				}
				s, err := c.admins[nid].doJSON(ctx, http.MethodGet, "/api/messages/"+mid, nil, &m)
				if err != nil || s != http.StatusOK || m.Status != "sent" {
					return false, nil
				}
			}
		}
		return true, nil
	})
}

func scenarioA5(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, _, destID, err := setupTwoNodes(ctx, env, "a5", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "A5")
	}
	if err != nil {
		return err
	}
	editClientID, editTokID, editTok, err := c.createClientAndToken(ctx, "n1", "Editar", 60)
	if err != nil {
		return err
	}
	if err := waitUntil(ctx, 20*time.Second, 250*time.Millisecond, "n2 sincronice cliente Editar", func() (bool, error) {
		s, _, _, err := c.admins["n2"].do(ctx, http.MethodGet, "/api/clients/"+editClientID, nil, nil)
		return err == nil && s == http.StatusOK, err
	}); err != nil {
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
	return waitUntil(ctx, 60*time.Second, 500*time.Millisecond, "n2 sincronizado sin borrados y token revocado da 401", func() (bool, error) {
		var cls struct {
			Clients []struct {
				ID     string `json:"id"`
				Name   string `json:"name"`
				Tokens []struct {
					ID string `json:"id"`
				} `json:"tokens"`
			} `json:"clients"`
		}
		if s, err := c.admins["n2"].doJSON(ctx, http.MethodGet, "/api/clients", nil, &cls); err != nil || s != http.StatusOK {
			return false, err
		}
		var sawNew, sawEdited bool
		tokGone := true
		for _, cl := range cls.Clients {
			if cl.ID == newCl.ID && cl.Name == "Creado Offline" {
				sawNew = true
			}
			if cl.ID == editClientID && cl.Name == "Editado Offline" {
				sawEdited = true
			}
			for _, tk := range cl.Tokens {
				if tk.ID == editTokID {
					tokGone = false
				}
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
		st, _, _, err := c.publics["n2"].notify(ctx, editTok, "a5-check", map[string]any{"message": "x"})
		return sawNew && sawEdited && destGone && tokGone && err == nil && st == http.StatusUnauthorized, err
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
	status, hdr, data, err := c.publics["n1"].notify(ctx, tok, "a6-k1", map[string]any{"message": "a6-test"})
	elapsed := time.Since(start)
	if err != nil {
		return err
	}
	if status != http.StatusServiceUnavailable {
		return fmt.Errorf("esperaba 503 con canal en error, obtuvo %d: %s", status, string(data))
	}
	if hdr.Get("Retry-After") != "5" {
		return fmt.Errorf("503 esperaba Retry-After: 5, obtuvo %q", hdr.Get("Retry-After"))
	}
	var body503 struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(data, &body503); err != nil || body503.Status != "pending" {
		return fmt.Errorf("503 esperaba status=pending, obtuvo %q (err=%v)", string(data), err)
	}
	if elapsed < 4500*time.Millisecond || elapsed > 7500*time.Millisecond {
		return fmt.Errorf("503 tardó %s, esperaba entre 5 y 6 s", elapsed.Round(time.Millisecond))
	}
	if err := clearFakeBehavior(ctx, c.controlURL); err != nil {
		return err
	}
	if err := waitUntil(ctx, 25*time.Second, 500*time.Millisecond, "reintento devuelve 200", func() (bool, error) {
		st, _, _, err := c.publics["n1"].notify(ctx, tok, "a6-k1", map[string]any{"message": "a6-test"})
		return err == nil && st == http.StatusOK, err
	}); err != nil {
		return err
	}
	msgs, err := listFakeMessages(ctx, c.controlURL)
	if err != nil {
		return err
	}
	count := 0
	for _, m := range msgs {
		if strings.Contains(m.Text, "a6-test") {
			count++
		}
	}
	if count != 1 {
		return fmt.Errorf("esperaba exactamente 1 mensaje entregado para a6-k1, obtuvo %d", count)
	}
	return nil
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
	st, _, respBody, err := postSyncEnvelope(hc, c.nodes["n1"].publicURL, validEnv)
	if err != nil || st != http.StatusOK {
		return fmt.Errorf("sobre válido esperaba 200, obtuvo %d (err=%v)", st, err)
	}
	var resEnv SyncEnvelope
	if err := json.Unmarshal(respBody, &resEnv); err != nil {
		return fmt.Errorf("respuesta /sync 200 no es sobre JSON: %w", err)
	}
	n1Key, err := deriveSyncKey(clusterKey, "n1")
	if err != nil {
		return err
	}
	resPT, err := openEnvelope(n1Key, "res", resEnv)
	if err != nil {
		return fmt.Errorf("descifrar respuesta /sync de n1: %w", err)
	}
	var syncRes SyncResponse
	if err := json.Unmarshal(resPT, &syncRes); err != nil || !syncRes.OK || resEnv.From != "n1" || resEnv.To != "n2" || resEnv.ID != validEnv.ID {
		return fmt.Errorf("respuesta /sync inválida: ok=%v from=%s to=%s id=%s err=%v", syncRes.OK, resEnv.From, resEnv.To, resEnv.ID, err)
	}

	var hasRef bool
	var refBody string
	assert404 := func(name string, env SyncEnvelope) error {
		st, _, body, err := postSyncEnvelope(hc, c.nodes["n1"].publicURL, env)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if st != http.StatusNotFound {
			return fmt.Errorf("%s esperaba 404, obtuvo %d", name, st)
		}
		if len(body) != 0 {
			return fmt.Errorf("%s esperaba 404 sin cuerpo, obtuvo %q", name, string(body))
		}
		if !hasRef {
			hasRef = true
			refBody = string(body)
		} else if string(body) != refBody {
			return fmt.Errorf("%s devolvió cuerpo 404 distinto", name)
		}
		return nil
	}

	flipBase64Byte := func(s string) string {
		raw, _ := base64.StdEncoding.DecodeString(s)
		raw[0] ^= 0xff
		return base64.StdEncoding.EncodeToString(raw)
	}

	// Repetición del mismo sobre.
	if err := assert404("repetido", validEnv); err != nil {
		return err
	}
	// Alteración en cada campo del sobre.
	tamperCases := []struct {
		name   string
		mutate func(*SyncEnvelope)
	}{
		{"v", func(e *SyncEnvelope) { e.V = 2 }},
		{"key_id", func(e *SyncEnvelope) { e.KeyID = flipHexChar(e.KeyID) }},
		{"from", func(e *SyncEnvelope) { e.From = "n9" }},
		{"to", func(e *SyncEnvelope) { e.To = "n9" }},
		{"ts", func(e *SyncEnvelope) { e.TS++ }},
		{"id", func(e *SyncEnvelope) { e.ID = flipHexChar(e.ID) }},
		{"nonce", func(e *SyncEnvelope) { e.Nonce = flipBase64Byte(e.Nonce) }},
		{"data", func(e *SyncEnvelope) { e.Data = flipBase64Byte(e.Data) }},
	}
	for _, tc := range tamperCases {
		bad := validEnv
		if tc.name != "id" {
			bad.ID, _ = randomHex(16)
		}
		tc.mutate(&bad)
		if err := assert404("campo "+tc.name, bad); err != nil {
			return err
		}
	}
	// Hora vieja y hora futura.
	oldEnv, _ := makeSyncEnvelope(clusterKey, "n2", "n1", time.Now().Add(-5*time.Minute), "config_digest", map[string]any{"entries": []any{}})
	if err := assert404("hora vieja", oldEnv); err != nil {
		return err
	}
	futEnv, _ := makeSyncEnvelope(clusterKey, "n2", "n1", time.Now().Add(5*time.Minute), "config_digest", map[string]any{"entries": []any{}})
	if err := assert404("hora futura", futEnv); err != nil {
		return err
	}
	// Emisor inexistente.
	ghostEnv, _ := makeSyncEnvelope(clusterKey, "fantasma", "n1", time.Now(), "config_digest", map[string]any{"entries": []any{}})
	return assert404("emisor inexistente", ghostEnv)
}

func flipHexChar(s string) string {
	if len(s) == 0 {
		return "0"
	}
	if s[0] == '0' {
		return "1" + s[1:]
	}
	return "0" + s[1:]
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

	paths := []string{"/", "/api", "/api/setup", "/index.html", "/api/../api/setup", "/api/../notify", "//api", "//notify", "/API", "/api/Setup", "/Notify", "/NOTIFY", "/health/"}
	for _, base := range []string{c.nodes["n1"].publicURL, c.nodes["n2"].publicURL, workerURL} {
		isNode := base != workerURL
		for _, p := range paths {
			st, body, err := httpGetStatus(ctx, base+p, 5*time.Second)
			if err != nil {
				return fmt.Errorf("GET %s%s: %w", base, p, err)
			}
			if st != http.StatusNotFound {
				return fmt.Errorf("GET %s%s esperaba 404, obtuvo %d", base, p, st)
			}
			if isNode && len(body) != 0 {
				return fmt.Errorf("GET %s%s esperaba 404 sin cuerpo, obtuvo %q", base, p, string(body))
			}
		}
	}
	return nil
}

func scenarioA9(ctx context.Context, env *dockerEnv, _, _ string, secrets *secretRegistry) error {
	c, _, tok, destID, err := setupTwoNodes(ctx, env, "a9", secrets)
	if c != nil {
		defer c.saveAllLogs(ctx, "A9")
	}
	if err != nil {
		return err
	}
	startN1, restartsN1, _, err := env.inspectContainer(ctx, c.nodes["n1"].container)
	if err != nil {
		return err
	}
	startN2, restartsN2, _, err := env.inspectContainer(ctx, c.nodes["n2"].container)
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
	// Verifica que n3 recibió clientes, tokens, destinos y rutas.
	if err := waitUntil(ctx, 20*time.Second, 250*time.Millisecond, "n3 tenga configuración completa", func() (bool, error) {
		var cls struct {
			Clients []struct {
				Tokens []any `json:"tokens"`
			} `json:"clients"`
		}
		var dsts struct {
			Destinations []struct {
				ID string `json:"id"`
			} `json:"destinations"`
		}
		var rts struct {
			Routes []any `json:"routes"`
		}
		if s, err := c.admins["n3"].doJSON(ctx, http.MethodGet, "/api/clients", nil, &cls); err != nil || s != http.StatusOK || len(cls.Clients) == 0 || len(cls.Clients[0].Tokens) == 0 {
			return false, err
		}
		if s, err := c.admins["n3"].doJSON(ctx, http.MethodGet, "/api/destinations", nil, &dsts); err != nil || s != http.StatusOK {
			return false, err
		}
		hasDest := false
		for _, d := range dsts.Destinations {
			if d.ID == destID {
				hasDest = true
			}
		}
		if s, err := c.admins["n3"].doJSON(ctx, http.MethodGet, "/api/routes", nil, &rts); err != nil || s != http.StatusOK || len(rts.Routes) == 0 {
			return false, err
		}
		return hasDest, nil
	}); err != nil {
		return err
	}
	msgText := "hola desde n3"
	st, _, data, err := c.publics["n3"].notify(ctx, tok, "a9-k1", map[string]any{"message": msgText})
	if err != nil || (st != http.StatusOK && st != http.StatusAccepted) {
		return fmt.Errorf("POST en n3 tras unirse: status=%d err=%v body=%s", st, err, string(data))
	}
	if err := waitUntil(ctx, 15*time.Second, 250*time.Millisecond, "entrega de mensaje enviado a n3", func() (bool, error) {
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
	// Confirma que ni n1 ni n2 se reiniciaron.
	afterStartN1, afterRestartsN1, _, err := env.inspectContainer(ctx, c.nodes["n1"].container)
	if err != nil {
		return err
	}
	afterStartN2, afterRestartsN2, _, err := env.inspectContainer(ctx, c.nodes["n2"].container)
	if err != nil {
		return err
	}
	if startN1 != afterStartN1 || restartsN1 != afterRestartsN1 {
		return fmt.Errorf("n1 se reinició durante la unión de n3 (%s/%d -> %s/%d)", startN1, restartsN1, afterStartN1, afterRestartsN1)
	}
	if startN2 != afterStartN2 || restartsN2 != afterRestartsN2 {
		return fmt.Errorf("n2 se reinició durante la unión de n3 (%s/%d -> %s/%d)", startN2, restartsN2, afterStartN2, afterRestartsN2)
	}
	return nil
}

func scenarioA10(ctx context.Context, env *dockerEnv, repoRoot, _ string, secrets *secretRegistry) error {
	c, _, tok, _, err := setupTwoNodes(ctx, env, "a10", secrets)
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

	// Código usado debe rechazarse con 422.
	if _, err := c.addNode(ctx, "n4"); err != nil {
		return err
	}
	code4, err := c.waitSetupCode(ctx, "n4")
	if err != nil {
		return err
	}
	stUsed, _, bodyUsed, err := c.admins["n4"].do(ctx, http.MethodPost, "/api/setup", map[string]any{
		"code":   code4,
		"mode":   "join",
		"invite": inv3,
	}, nil)
	if err != nil {
		return err
	}
	if stUsed != http.StatusUnprocessableEntity {
		return fmt.Errorf("código de invitación reutilizado esperaba 422, obtuvo %d: %s", stUsed, string(bodyUsed))
	}

	// Código caducado: cubierto por la prueba unitaria de Go con reloj simulado.
	cmd := exec.CommandContext(ctx, "go", "test", "./internal/setup/...")
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("go test ./internal/setup/... falló: %w (%s)", err, string(out))
	}
	if strings.Contains(string(out), "[no test files]") || !strings.Contains(string(out), "ok ") {
		return fmt.Errorf("go test ./internal/setup/... no ejecutó pruebas: %s", strings.TrimSpace(string(out)))
	}

	// Retirar n3: sus peticiones con la clave vieja deben dar 404 en n1 y n2.
	oldKeyRaw, err := env.copyFrom(ctx, c.nodes["n3"].container, "/data/cluster.key")
	if err != nil {
		return err
	}
	oldKeyFile, oldKey, err := parseClusterKey(oldKeyRaw)
	if err != nil {
		return err
	}
	st, _, data, err := c.admins["n1"].do(ctx, http.MethodDelete, "/api/cluster/nodes/n3", nil, nil)
	if err != nil || st != http.StatusOK {
		return fmt.Errorf("DELETE n3: %d %v %s", st, err, string(data))
	}
	// Espera a que n1 y n2 roten a la época nueva.
	if err := waitUntil(ctx, 25*time.Second, 300*time.Millisecond, "n1 y n2 roten de época", func() (bool, error) {
		var c1, c2 struct {
			Epoch int64 `json:"epoch"`
		}
		if s, err := c.admins["n1"].doJSON(ctx, http.MethodGet, "/api/cluster", nil, &c1); err != nil || s != http.StatusOK {
			return false, err
		}
		if s, err := c.admins["n2"].doJSON(ctx, http.MethodGet, "/api/cluster", nil, &c2); err != nil || s != http.StatusOK {
			return false, err
		}
		return c1.Epoch > oldKeyFile.Epoch && c2.Epoch > oldKeyFile.Epoch, nil
	}); err != nil {
		return err
	}
	hc := &http.Client{Timeout: 10 * time.Second}
	if err := waitUntil(ctx, 20*time.Second, 500*time.Millisecond, "n3 rechazado en n1 y n2 tras retiro", func() (bool, error) {
		for _, target := range []string{"n1", "n2"} {
			e, err := makeSyncEnvelope(oldKey, "n3", target, time.Now(), "config_digest", map[string]any{"entries": []any{}})
			if err != nil {
				return false, err
			}
			code, _, _, err := postSyncEnvelope(hc, c.nodes[target].publicURL, e)
			if err != nil || code != http.StatusNotFound {
				return false, err
			}
		}
		return true, nil
	}); err != nil {
		return err
	}
	// Confirma que n1 y n2 siguen sincronizando tras retirar n3.
	var postCl struct {
		ID string `json:"id"`
	}
	if st, err := c.admins["n1"].doJSON(ctx, http.MethodPost, "/api/clients", map[string]any{"name": "Post Retiro"}, &postCl); err != nil || st != http.StatusCreated {
		return fmt.Errorf("crear cliente tras retiro: %d %v", st, err)
	}
	if err := waitUntil(ctx, 20*time.Second, 300*time.Millisecond, "n2 reciba cliente tras retiro", func() (bool, error) {
		s, _, _, err := c.admins["n2"].do(ctx, http.MethodGet, "/api/clients/"+postCl.ID, nil, nil)
		return err == nil && s == http.StatusOK, err
	}); err != nil {
		return err
	}
	// Confirma que los secretos se leen y usan con la clave nueva.
	msgAfter := "a10-post-rotacion"
	if st, _, d, err := c.publics["n2"].notify(ctx, tok, "a10-k1", map[string]any{"message": msgAfter}); err != nil || (st != http.StatusOK && st != http.StatusAccepted) {
		return fmt.Errorf("POST tras rotación de clave: %d %v %s", st, err, string(d))
	}
	return waitUntil(ctx, 15*time.Second, 250*time.Millisecond, "entrega usando secreto con clave nueva", func() (bool, error) {
		msgs, err := listFakeMessages(ctx, c.controlURL)
		if err != nil {
			return false, err
		}
		for _, m := range msgs {
			if strings.Contains(m.Text, msgAfter) {
				return true, nil
			}
		}
		return false, nil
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
	seen := map[string]string{}
	for _, m := range msgs {
		if m.Channel != "smtp" {
			continue
		}
		if strings.Contains(m.Subject, "ñ") && strings.Contains(m.Subject, "á") &&
			strings.Contains(m.Text, "é") && strings.Contains(m.Text, "í") &&
			strings.Contains(m.Text, "ó") && strings.Contains(m.Text, "ú") {
			for _, rcpt := range m.Targets {
				seen[rcpt] = m.Security
			}
			if len(m.Targets) == 0 && m.Target != "" {
				seen[m.Target] = m.Security
			}
		}
	}
	want := map[string]string{
		"a@lab.test": "tls",
		"b@lab.test": "tls",
		"c@lab.test": "starttls",
		"d@lab.test": "starttls",
	}
	for rcpt, sec := range want {
		if seen[rcpt] != sec {
			return fmt.Errorf("entrega SMTP faltante o seguridad incorrecta para %s: obtuvo %q, esperaba %q (total=%d)", rcpt, seen[rcpt], sec, len(msgs))
		}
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
	var before struct {
		Status     string `json:"status"`
		Deliveries []struct {
			DestinationID string `json:"destination_id"`
			Status        string `json:"status"`
		} `json:"deliveries"`
	}
	if s, err := c.admins["n1"].doJSON(ctx, http.MethodGet, "/api/messages/"+resp.ID, nil, &before); err != nil || s != http.StatusOK {
		return fmt.Errorf("GET mensaje fallido antes de retry: status=%d err=%v", s, err)
	}
	if before.Status != "failed" || len(before.Deliveries) == 0 || before.Deliveries[0].Status != "failed" {
		return fmt.Errorf("historial debía mostrar destino fallido antes de retry: %+v", before)
	}
	if err := clearFakeBehavior(ctx, c.controlURL); err != nil {
		return err
	}
	st, _, data, err = c.admins["n1"].do(ctx, http.MethodPost, "/api/messages/"+resp.ID+"/retry", nil, nil)
	if err != nil || st != http.StatusAccepted {
		return fmt.Errorf("retry manual esperaba 202, obtuvo %d: %s", st, string(data))
	}
	if err := waitUntil(ctx, 20*time.Second, 300*time.Millisecond, "mensaje enviado tras retry", func() (bool, error) {
		var m struct {
			Status string `json:"status"`
		}
		s, err := c.admins["n1"].doJSON(ctx, http.MethodGet, "/api/messages/"+resp.ID, nil, &m)
		return err == nil && s == http.StatusOK && m.Status == "sent", err
	}); err != nil {
		return err
	}
	msgs, err := listFakeMessages(ctx, c.controlURL)
	if err != nil {
		return err
	}
	for _, m := range msgs {
		if strings.Contains(m.Text, "x2-msg") {
			return nil
		}
	}
	return fmt.Errorf("mensaje reintentado no llegó a canales falsos")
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
	if st, _, d, err := c.publics["n2"].notify(ctx, tok, "x3-key", map[string]any{"message": "original"}); err != nil || st != http.StatusOK {
		return fmt.Errorf("repetido otro nodo: %d %v %s", st, err, string(d))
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
	if _, _, exitCode, err := env.inspectContainer(ctx, c.nodes["n1"].container); err != nil {
		return err
	} else if exitCode != 0 {
		return fmt.Errorf("n1 no cerró limpiamente tras SIGTERM: exitCode=%d", exitCode)
	}
	if err := clearFakeBehavior(ctx, c.controlURL); err != nil {
		return err
	}
	if err := waitUntil(ctx, 29*time.Second, 300*time.Millisecond, "cesión tras apagado ordenado", func() (bool, error) {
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
	// Registra también una contraseña de correo para comprobar que tampoco aparece en logs.
	if _, err := c.createEmailDest(ctx, "n1", "SMTP X7", 465, "tls", "user-x7", "smtp-clave-secreta-x7", []string{"sec@lab.test"}); err != nil {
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
		if strings.TrimSpace(logs) == "" {
			return fmt.Errorf("log vacío inesperado en %s", n.name)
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
		loser := "Desde N1"
		if c1.Name == "Desde N1" {
			loser = "Desde N2"
		}
		type conflictEntry struct {
			Kind      string `json:"kind"`
			RecordID  string `json:"record_id"`
			Discarded struct {
				Name string `json:"name"`
			} `json:"discarded"`
		}
		var cl1, cl2 struct {
			Conflicts []conflictEntry `json:"conflicts"`
		}
		if s, err := c.admins["n1"].doJSON(ctx, http.MethodGet, "/api/cluster", nil, &cl1); err != nil || s != http.StatusOK {
			return false, err
		}
		if s, err := c.admins["n2"].doJSON(ctx, http.MethodGet, "/api/cluster", nil, &cl2); err != nil || s != http.StatusOK {
			return false, err
		}
		for _, cf := range append(cl1.Conflicts, cl2.Conflicts...) {
			if cf.Kind == "client" && cf.RecordID == cl.ID && cf.Discarded.Name == loser {
				return true, nil
			}
		}
		return false, nil
	})
}
