package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"
)

type scenarioResult struct {
	Code     string `json:"code"`
	Desc     string `json:"description"`
	OK       bool   `json:"ok"`
	Duration string `json:"duration"`
	Error    string `json:"error,omitempty"`
}

func main() {
	os.Exit(run())
}

// run devuelve el código de salida en vez de llamar a os.Exit, para que los defer limpien siempre.
func run() int {
	image := flag.String("image", "heraldmesh:dev", "imagen Docker del servicio a probar")
	runRe := flag.String("run", "", "expresión regular para filtrar escenarios (ej. A1|X3)")
	parallel := flag.Int("parallel", 4, "número máximo de escenarios en paralelo")
	keep := flag.Bool("keep", false, "no borrar contenedores, redes ni volúmenes al terminar")
	logsDir := flag.String("logs", "", "carpeta donde guardar logs en caso de fallo")
	workerFlag := flag.String("worker", "", "ruta al archivo del Worker (opcional)")
	flag.Parse()

	var filter *regexp.Regexp
	if *runRe != "" {
		var err error
		filter, err = regexp.Compile(*runRe)
		if err != nil {
			fmt.Fprintf(os.Stderr, "expresión regular inválida en -run: %v\n", err)
			return 2
		}
	}

	var selected []scenarioDef
	for _, s := range allScenarios() {
		if filter == nil || filter.MatchString(s.code) {
			selected = append(selected, s)
		}
	}
	if len(selected) == 0 {
		fmt.Fprintln(os.Stderr, "ningún escenario coincide con -run")
		return 2
	}

	repoRoot, err := os.Getwd()
	if err != nil {
		fmt.Fprintf(os.Stderr, "obtener directorio actual: %v\n", err)
		return 1
	}
	if _, err := os.Stat(filepath.Join(repoRoot, "test", "fakes", "Dockerfile")); err != nil {
		fmt.Fprintf(os.Stderr, "ejecuta este programa desde la raíz del repositorio (no existe %s)\n", filepath.Join(repoRoot, "test", "fakes", "Dockerfile"))
		return 1
	}
	workerPath, cleanupWorker, err := resolveWorkerPath(repoRoot, *workerFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolver Worker: %v\n", err)
		return 1
	}
	defer cleanupWorker()

	runIDBytes := make([]byte, 4)
	_, _ = rand.Read(runIDBytes)
	runID := hex.EncodeToString(runIDBytes)

	outLogs := *logsDir
	if outLogs == "" {
		outLogs = filepath.Join(os.TempDir(), "heraldmesh-acceptance-"+runID)
	}
	if err := os.MkdirAll(outLogs, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "crear carpeta de logs: %v\n", err)
		return 1
	}

	env := newDockerEnv(runID, *image, "heraldmesh-fakes:test-"+runID, outLogs, *keep)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	var interrupted sync.Map
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	go func() {
		<-sigCh
		interrupted.Store("yes", true)
		fmt.Fprintln(os.Stderr, "\ninterrumpido: esperando operaciones en curso y limpiando recursos de Docker...")
		cancel()
	}()
	defer env.cleanup()

	if err := env.buildFakesImage(ctx, repoRoot); err != nil {
		if _, wasInt := interrupted.Load("yes"); wasInt {
			return 130
		}
		fmt.Fprintf(os.Stderr, "construir imagen de canales falsos: %v\n", err)
		return 1
	}

	workers := *parallel
	if workers < 1 {
		workers = 1
	}
	sem := make(chan struct{}, workers)
	results := make([]scenarioResult, len(selected))
	globalSecrets := &secretRegistry{}
	x7Idx := -1

	for i, sc := range selected {
		if sc.code == "X7" {
			x7Idx = i
			continue
		}
		wg.Add(1)
		go func(idx int, def scenarioDef) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				results[idx] = scenarioResult{
					Code:     def.code,
					Desc:     def.desc,
					OK:       false,
					Duration: "0s",
					Error:    "cancelado",
				}
				return
			}
			defer func() { <-sem }()

			start := time.Now()
			secrets := &secretRegistry{}
			err := def.fn(ctx, env, repoRoot, workerPath, secrets)
			for _, s := range secrets.all() {
				globalSecrets.add(s)
			}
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
		}(i, sc)
	}
	wg.Wait()

	if _, wasInt := interrupted.Load("yes"); wasInt {
		return 130
	}

	// X7 corre al final para revisar los logs de todos los nodos de todos los escenarios.
	if x7Idx >= 0 {
		def := selected[x7Idx]
		start := time.Now()
		err := def.fn(ctx, env, repoRoot, workerPath, globalSecrets)
		res := scenarioResult{
			Code:     def.code,
			Desc:     def.desc,
			OK:       err == nil,
			Duration: time.Since(start).Round(100 * time.Millisecond).String(),
		}
		if err != nil {
			res.Error = err.Error()
		}
		results[x7Idx] = res
	}

	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ESCENARIO\tRESULTADO\tDURACIÓN\tDETALLE")
	failed := 0
	for _, r := range results {
		status := "OK"
		detail := r.Desc
		if !r.OK {
			status = "FALLO"
			detail = r.Error
			failed++
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", r.Code, status, r.Duration, strings.ReplaceAll(detail, "\n", " "))
	}
	_ = tw.Flush()

	reportJSON, _ := json.MarshalIndent(map[string]any{
		"run_id":  runID,
		"image":   *image,
		"failed":  failed,
		"total":   len(results),
		"logs":    outLogs,
		"results": results,
	}, "", "  ")
	reportPath := filepath.Join(outLogs, "report.json")
	_ = os.WriteFile(reportPath, reportJSON, 0o644)

	fmt.Println("\n--- JSON ---")
	fmt.Println(string(reportJSON))

	if failed > 0 {
		fmt.Fprintf(os.Stderr, "\n%d escenario(s) fallaron. Logs en: %s\n", failed, outLogs)
		return 1
	}
	return 0
}
