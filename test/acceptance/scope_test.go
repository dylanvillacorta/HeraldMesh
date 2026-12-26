package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func newFakeEnv(t *testing.T) (env *dockerEnv, calls func() []string) {
	t.Helper()
	binDir, logFile := installFakeDocker(t)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FAKE_DOCKER_LOG", logFile)
	t.Setenv("FAKE_DOCKER_FAIL", "")
	t.Setenv("FAKE_DOCKER_SECRET", "")
	env = newDockerEnv("prueba", "img", "fakes", t.TempDir(), false)
	return env, func() []string {
		raw, err := os.ReadFile(logFile)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		return strings.Split(strings.TrimSpace(string(raw)), "\n")
	}
}

// fakeScenario crea tres redes, un volumen y un nodo, y después hace lo que se le pida.
func fakeScenario(code string, after func(ctx context.Context, env *dockerEnv, node string) error) scenarioDef {
	return scenarioDef{code: code, desc: code, fn: func(ctx context.Context, env *dockerEnv, _, _ string, _ *secretRegistry) error {
		var chanNet string
		for _, n := range []string{"-mesh", "-chan-base", "-chan-n1"} {
			net, err := env.createNetwork(ctx, code+n)
			if err != nil {
				return err
			}
			chanNet = net
		}
		if _, err := env.createVolume(ctx, code+"-data"); err != nil {
			return err
		}
		node, err := env.startNode(ctx, nodeSpec{name: code + "-n1", chanNet: chanNet})
		if err != nil {
			return err
		}
		if after != nil {
			return after(ctx, env, node.container)
		}
		return nil
	}}
}

func position(t *testing.T, calls []string, prefix, contains string) int {
	t.Helper()
	i := slices.IndexFunc(calls, func(c string) bool { return strings.HasPrefix(c, prefix) && strings.Contains(c, contains) })
	if i < 0 {
		t.Fatalf("falta la orden %q de %q en:\n%s", prefix, contains, strings.Join(calls, "\n"))
	}
	return i
}

func TestScenarioSavesLogsThenRemovesThenReleasesTurn(t *testing.T) {
	env, calls := newFakeEnv(t)
	fail := func(context.Context, *dockerEnv, string) error { return errors.New("fallo previsto") }
	results := runScenarios(context.Background(), env, []scenarioDef{fakeScenario("S1", nil), fakeScenario("S2", fail)}, 1, "", "")
	if !results[0].OK || results[1].OK {
		t.Fatalf("resultados inesperados: %+v", results)
	}
	got := calls()
	codes := []string{"S1", "S2"}
	// Con un solo turno, el que entra primero debe haberlo borrado todo antes de que el otro cree algo.
	if position(t, got, "network create", "S2-mesh") < position(t, got, "network create", "S1-mesh") {
		codes = []string{"S2", "S1"}
	}
	for _, code := range codes {
		node := "hm-prueba-" + code + "-n1"
		logs := position(t, got, "logs ", node)
		removed := position(t, got, "rm -f -v ", node)
		if !(logs < removed && removed < position(t, got, "network rm", code+"-mesh") && removed < position(t, got, "volume rm", code+"-data")) {
			t.Errorf("%s: se esperaba logs, contenedor y después redes y volúmenes:\n%s", code, strings.Join(got, "\n"))
		}
	}
	lastRemoval := max(position(t, got, "volume rm", codes[0]+"-data"), position(t, got, "network rm", codes[0]+"-chan-n1"))
	if lastRemoval > position(t, got, "network create", codes[1]+"-mesh") {
		t.Errorf("el turno se liberó antes de borrar:\n%s", strings.Join(got, "\n"))
	}

	pruneLogs(env.logsDir, results)
	if _, err := os.Stat(filepath.Join(env.logsDir, "S1")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("los logs del escenario correcto deben borrarse: %v", err)
	}
	kept, err := os.ReadFile(filepath.Join(env.logsDir, "S2", "hm-prueba-S2-n1.log"))
	if err != nil || !strings.Contains(string(kept), "stdout de ") || !strings.Contains(string(kept), "stderr de ") {
		t.Errorf("faltan los logs completos del escenario fallido: %q %v", kept, err)
	}
}

func TestLiveNetworksNeverExceedTurns(t *testing.T) {
	env, calls := newFakeEnv(t)
	slow := func(context.Context, *dockerEnv, string) error { time.Sleep(50 * time.Millisecond); return nil }
	var defs []scenarioDef
	for _, code := range []string{"S1", "S2", "S3", "S4", "S5", "S6", "S7", "S8", "S9"} {
		defs = append(defs, fakeScenario(code, slow))
	}
	const turns, perScenario = 4, 3
	runScenarios(context.Background(), env, defs, turns, "", "")
	live, peak := 0, 0
	for _, c := range calls() {
		switch {
		case strings.HasPrefix(c, "network create"):
			live++
		case strings.HasPrefix(c, "network rm"):
			live--
		}
		peak = max(peak, live)
	}
	if peak > turns*perScenario || live != 0 {
		t.Fatalf("redes vivas: máximo %d (límite %d), al final %d", peak, turns*perScenario, live)
	}
}

func TestScenarioPanic(t *testing.T) {
	env, calls := newFakeEnv(t)
	boom := func(context.Context, *dockerEnv, string) error {
		var nodes map[string]*runningNode
		_ = nodes["n1"].container
		return nil
	}
	results := runScenarios(context.Background(), env, []scenarioDef{fakeScenario("S1", boom), fakeScenario("S2", nil)}, 1, "", "")
	if results[0].OK || !strings.Contains(results[0].Error, "panic:") || !results[1].OK {
		t.Fatalf("resultados inesperados: %+v", results)
	}
	trace, err := os.ReadFile(filepath.Join(env.logsDir, "S1", "panic.log"))
	if err != nil || !strings.Contains(string(trace), "scope_test.go") {
		t.Fatalf("falta la traza: %q %v", trace, err)
	}
	for _, code := range []string{"S1", "S2"} {
		position(t, calls(), "network rm", code+"-mesh")
		position(t, calls(), "rm -f -v", code+"-n1")
	}
}

func TestCheckNodeLogs(t *testing.T) {
	const secret = "secreto-de-prueba"
	removeMidway := func(ctx context.Context, env *dockerEnv, node string) error {
		return env.removeContainer(ctx, node)
	}

	t.Run("sin ningún log", func(t *testing.T) {
		env, _ := newFakeEnv(t)
		if err := env.checkNodeLogs([]string{secret}); err == nil {
			t.Fatal("no puede pasar sin haber leído logs")
		}
	})
	t.Run("falta el de un nodo creado", func(t *testing.T) {
		env, _ := newFakeEnv(t)
		t.Setenv("FAKE_DOCKER_FAIL", "logs hm-prueba-S2")
		runScenarios(context.Background(), env, []scenarioDef{fakeScenario("S1", nil), fakeScenario("S2", nil)}, 2, "", "")
		if err := env.checkNodeLogs([]string{secret}); err == nil || !strings.Contains(err.Error(), "S2-n1") {
			t.Fatalf("debe señalar el log que falta: %v", err)
		}
	})
	t.Run("revisa los nodos borrados a mitad y los recreados", func(t *testing.T) {
		env, _ := newFakeEnv(t)
		recreate := func(ctx context.Context, scope *dockerEnv, node string) error {
			t.Setenv("FAKE_DOCKER_SECRET", secret)
			if err := scope.removeContainer(ctx, node); err != nil {
				return err
			}
			t.Setenv("FAKE_DOCKER_SECRET", "")
			_, err := scope.startNode(ctx, nodeSpec{name: "S1-n1"})
			return err
		}
		runScenarios(context.Background(), env, []scenarioDef{fakeScenario("S1", recreate)}, 1, "", "")
		logs, err := env.store.read()
		if err != nil || len(logs) != 2 {
			t.Fatalf("se esperaban dos logs, uno por creación: %v %v", logs, err)
		}
		if err := env.checkNodeLogs([]string{secret}); err == nil {
			t.Fatal("el secreto del contenedor borrado no se detectó")
		}
	})
	t.Run("sin secretos", func(t *testing.T) {
		env, _ := newFakeEnv(t)
		runScenarios(context.Background(), env, []scenarioDef{fakeScenario("S1", removeMidway)}, 1, "", "")
		if err := env.checkNodeLogs([]string{secret}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestKeepKeepsResources(t *testing.T) {
	env, calls := newFakeEnv(t)
	env.keep = true
	runScenarios(context.Background(), env, []scenarioDef{fakeScenario("S1", nil)}, 1, "", "")
	for _, c := range calls() {
		if strings.HasPrefix(c, "rm ") || strings.Contains(c, " rm ") {
			t.Fatalf("con -keep no se borra nada: %s", c)
		}
	}
	if err := env.checkNodeLogs(nil); err != nil {
		t.Fatal(err)
	}
}

func TestPruneLogsKeepsEverythingWhenX7Fails(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "S1"), 0o755); err != nil {
		t.Fatal(err)
	}
	pruneLogs(dir, []scenarioResult{{Code: "S1", OK: true}, {Code: "X7"}})
	if _, err := os.Stat(filepath.Join(dir, "S1")); err != nil {
		t.Fatal(err)
	}
}

func TestNetworkWhenPoolsAreExhausted(t *testing.T) {
	env, calls := newFakeEnv(t)
	t.Setenv("FAKE_DOCKER_FAIL", "network create --label")
	t.Setenv("FAKE_DOCKER_STDERR", "all predefined address pools have been fully subnetted")
	if _, err := env.scope("S1").createNetwork(context.Background(), "a"); err != nil {
		t.Fatalf("debe crear la red con una subred explícita: %v", err)
	}
	position(t, calls(), "network create --subnet 10.213.", "-a")

	t.Setenv("FAKE_DOCKER_STDERR", "permission denied")
	before := len(calls())
	if _, err := env.createNetwork(context.Background(), "b"); err == nil || len(calls()) != before+1 {
		t.Fatalf("otro error no se reintenta: %v", err)
	}
}
