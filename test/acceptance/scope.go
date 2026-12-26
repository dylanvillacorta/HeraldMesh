package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"
)

// nodeLogStore reúne, para toda la ejecución, el archivo de log de cada nodo creado. X7 lee esos archivos.
type nodeLogStore struct {
	mu    sync.Mutex
	files map[string]bool // ruta → guardado
}

// register reserva un archivo distinto para cada contenedor creado, aunque se repita el nombre.
func (s *nodeLogStore) register(dir, container string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := filepath.Join(dir, container+".log")
	for n := 2; ; n++ {
		if _, used := s.files[path]; !used {
			break
		}
		path = filepath.Join(dir, fmt.Sprintf("%s-%d.log", container, n))
	}
	s.files[path] = false
	return path
}

func (s *nodeLogStore) saved(path string) {
	s.mu.Lock()
	s.files[path] = true
	s.mu.Unlock()
}

// read devuelve el contenido de todos los logs y falla si falta el de algún nodo creado.
func (s *nodeLogStore) read() (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.files))
	var missing []string
	for path, ok := range s.files {
		name := filepath.Base(path)
		data, err := os.ReadFile(path)
		if !ok || err != nil {
			missing = append(missing, name)
			continue
		}
		out[name] = string(data)
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return nil, fmt.Errorf("falta el log de: %s", strings.Join(missing, ", "))
	}
	return out, nil
}

// scope devuelve un entorno con sus propios recursos, que se borran con teardown (V4).
func (d *dockerEnv) scope(code string) *dockerEnv {
	s := newDockerEnv(d.runID, d.image, d.fakesImage, d.logsDir, d.keep)
	s.scenario = code
	s.store = d.store
	s.subnets = d.subnets
	return s
}

func (d *dockerEnv) track(list *[]string, name string) {
	d.mu.Lock()
	*list = append(*list, name)
	d.mu.Unlock()
}

func (d *dockerEnv) scenarioLogsDir() string {
	return filepath.Join(d.logsDir, d.scenario)
}

// captureLog guarda stdout y stderr completos de un contenedor.
func (d *dockerEnv) captureLog(ctx context.Context, container string) error {
	d.mu.Lock()
	path, isNode := d.nodeLogFiles[container]
	d.mu.Unlock()
	if !isNode {
		path = filepath.Join(d.scenarioLogsDir(), container+".log")
	}
	out, err := d.logs(ctx, container)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(path, []byte(out), 0o644); err != nil {
		return err
	}
	if isNode {
		d.store.saved(path)
	}
	return nil
}

// captureLogs guarda los logs de los contenedores del ámbito que siguen vivos.
func (d *dockerEnv) captureLogs(ctx context.Context) error {
	d.mu.Lock()
	containers := slices.Clone(d.containers)
	d.mu.Unlock()
	var errs []error
	for _, c := range containers {
		errs = append(errs, d.captureLog(ctx, c))
	}
	return errors.Join(errs...)
}

// removeContainer borra un contenedor a mitad de un escenario sin perder sus logs.
func (d *dockerEnv) removeContainer(ctx context.Context, container string) error {
	if err := d.captureLog(ctx, container); err != nil {
		return err
	}
	if _, err := d.run(ctx, "rm", "-f", "-v", container); err != nil {
		return err
	}
	d.mu.Lock()
	d.containers = slices.DeleteFunc(d.containers, func(c string) bool { return c == container })
	delete(d.nodeLogFiles, container)
	d.mu.Unlock()
	return nil
}

// teardown guarda los logs y después borra contenedores, redes y volúmenes del ámbito. No depende del contexto del
// escenario, que puede estar cancelado.
func (d *dockerEnv) teardown() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	d.mu.Lock()
	containers := slices.Clone(d.containers)
	networks := slices.Clone(d.networks)
	volumes := slices.Clone(d.volumes)
	d.mu.Unlock()

	remove := func(args ...string) {
		_, err := d.run(ctx, args...)
		// Un recurso que no llegó a crearse no es un problema; otro fallo queda para la limpieza final.
		if err != nil && !strings.Contains(err.Error(), "No such") && !strings.Contains(err.Error(), "not found") {
			fmt.Fprintf(os.Stderr, "aviso (%s): %v\n", d.scenario, err)
		}
	}
	for _, c := range containers {
		if err := d.captureLog(ctx, c); err != nil {
			fmt.Fprintf(os.Stderr, "aviso (%s): guardar log de %s: %v\n", d.scenario, c, err)
		}
		if !d.keep {
			remove("rm", "-f", "-v", c)
		}
	}
	if d.keep {
		return
	}
	for _, n := range networks {
		remove("network", "rm", n)
	}
	for _, v := range volumes {
		remove("volume", "rm", v)
	}
}

// runScenario ejecuta un escenario en su ámbito; un panic lo convierte en fallo sin tumbar a los demás.
func runScenario(ctx context.Context, env *dockerEnv, def scenarioDef, repoRoot, workerPath string, secrets *secretRegistry) (err error) {
	scope := env.scope(def.code)
	defer scope.teardown()
	defer func() {
		if r := recover(); r != nil {
			err = scope.panicError(r, debug.Stack())
		}
	}()
	return def.fn(ctx, scope, repoRoot, workerPath, secrets)
}

func (d *dockerEnv) panicError(value any, stack []byte) error {
	path := filepath.Join(d.scenarioLogsDir(), "panic.log")
	content := fmt.Appendf(nil, "panic: %v\n\n%s", value, stack)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err == nil {
		if err = os.WriteFile(path, content, 0o644); err == nil {
			return fmt.Errorf("panic: %v (traza en %s)", value, path)
		}
	}
	return fmt.Errorf("%s", content)
}

// runScenarios ejecuta como mucho «workers» escenarios a la vez. Cada turno se libera después de borrar los recursos.
// X7 corre al final para revisar los logs de todos los nodos.
func runScenarios(ctx context.Context, env *dockerEnv, selected []scenarioDef, workers int, repoRoot, workerPath string) []scenarioResult {
	if workers < 1 {
		workers = 1
	}
	sem := make(chan struct{}, workers)
	results := make([]scenarioResult, len(selected))
	globalSecrets := &secretRegistry{}

	execute := func(idx int, secrets *secretRegistry) {
		def := selected[idx]
		start := time.Now()
		err := runScenario(ctx, env, def, repoRoot, workerPath, secrets)
		res := scenarioResult{
			Code:     def.code,
			Desc:     def.desc,
			OK:       err == nil,
			Duration: time.Since(start).Round(100 * time.Millisecond).String(),
		}
		if err != nil {
			res.Error = err.Error()
		}
		results[idx] = res
	}
	cancelled := func(idx int) {
		results[idx] = scenarioResult{Code: selected[idx].code, Desc: selected[idx].desc, Duration: "0s", Error: "cancelado"}
	}

	var wg sync.WaitGroup
	x7Idx := -1
	for i, sc := range selected {
		if sc.code == "X7" {
			x7Idx = i
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				cancelled(idx)
				return
			}
			defer func() { <-sem }()
			if ctx.Err() != nil {
				cancelled(idx)
				return
			}
			secrets := &secretRegistry{}
			defer func() {
				for _, s := range secrets.all() {
					globalSecrets.add(s)
				}
			}()
			execute(idx, secrets)
		}(i)
	}
	wg.Wait()

	if x7Idx >= 0 {
		if ctx.Err() != nil {
			cancelled(x7Idx)
		} else {
			execute(x7Idx, globalSecrets)
		}
	}
	return results
}

// pruneLogs borra los logs de los escenarios correctos; los de los fallidos se quedan. Si falla X7 se conservan todos,
// porque la filtración puede estar en el log de un escenario correcto.
func pruneLogs(logsDir string, results []scenarioResult) {
	if slices.ContainsFunc(results, func(r scenarioResult) bool { return r.Code == "X7" && !r.OK }) {
		return
	}
	for _, r := range results {
		if r.OK {
			if err := os.RemoveAll(filepath.Join(logsDir, r.Code)); err != nil {
				fmt.Fprintf(os.Stderr, "aviso: borrar logs de %s: %v\n", r.Code, err)
			}
		}
	}
}
