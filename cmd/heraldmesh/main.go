// Command heraldmesh arranca un nodo, comprueba su salud o imprime la versión (contratos.md 5).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/app"
	"github.com/dylanvillacorta/heraldmesh/web"
)

// version la fija la compilación con -ldflags "-X main.version=…".
var version = "dev"

const (
	usage         = "uso: heraldmesh [serve|health|version]"
	healthTimeout = 5 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// Tras la primera señal se restaura el comportamiento normal: una segunda termina el proceso sin
	// esperar al apagado ordenado.
	context.AfterFunc(ctx, stop)

	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	switch {
	case errors.Is(err, flag.ErrHelp):
	case err != nil:
		newLogger(os.Stdout).Error("error fatal", "error", err.Error())
		os.Exit(1)
	}
}

// newLogger crea el registro de G1: JSON por la salida estándar.
func newLogger(w io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, nil))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	command := "serve"
	if len(args) > 0 && len(args[0]) > 0 && args[0][0] != '-' {
		command, args = args[0], args[1:]
	}
	switch command {
	case "serve":
		return runServe(ctx, args, stdout, stderr)
	case "health":
		return runHealth(ctx, args, stderr)
	case "version":
		_, err := fmt.Fprintln(stdout, version)
		return err
	default:
		return fmt.Errorf("subcomando desconocido: %s (%s)", command, usage)
	}
}

func parseFlags(flags *flag.FlagSet, args []string, stderr io.Writer) error {
	flags.SetOutput(stderr)
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("argumentos inválidos para %s: %w", flags.Name(), err)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("argumento inesperado para %s: %s", flags.Name(), flags.Arg(0))
	}
	return nil
}

func runServe(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	public := flags.String("public", ":8080", "dirección del servidor público")
	admin := flags.String("admin", "127.0.0.1:8081", "dirección del servidor privado") // P9
	data := flags.String("data", "./data", "carpeta de datos")
	if err := parseFlags(flags, args, stderr); err != nil {
		return err
	}

	limitMemory()
	logger := newLogger(stdout)
	logger.Info("heraldmesh", "version", version, "data", *data)
	node, err := app.New(app.Options{
		DataDir:    *data,
		PublicAddr: *public,
		AdminAddr:  *admin,
		Panel:      web.DistFS(),
		Logger:     logger,
	})
	if err != nil {
		return err
	}
	return node.Run(ctx)
}

// softMemoryLimit es la memoria de Go a partir de la que recolecta con más frecuencia en vez de crecer
// (S9). Está por encima de lo que ocupan de verdad las colas llenas, así que no cuesta nada en el uso
// normal, y por debajo del mem_limit de compose.yaml, que también cuenta los búferes de red.
const softMemoryLimit = 240 << 20

// limitMemory pone el límite, salvo que el operador lo decida con GOMEMLIMIT.
func limitMemory() {
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(softMemoryLimit)
	}
}

func runHealth(ctx context.Context, args []string, stderr io.Writer) error {
	flags := flag.NewFlagSet("health", flag.ContinueOnError)
	url := flags.String("url", "http://127.0.0.1:8080/health", "URL de comprobación de salud")
	if err := parseFlags(flags, args, stderr); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, healthTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, *url, nil)
	if err != nil {
		return fmt.Errorf("crear petición de salud: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("consultar la salud: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("la salud respondió %d", resp.StatusCode)
	}
	return nil
}
