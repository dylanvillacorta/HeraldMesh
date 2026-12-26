package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path"
	"strings"
	"syscall"
	"time"

	"github.com/dylanvillacorta/heraldmesh/web"
)

var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr, logger); err != nil {
		logger.Error("error fatal", "error", err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, logger *slog.Logger) error {
	if len(args) == 0 {
		return runServe(ctx, nil, stderr, logger)
	}

	switch args[0] {
	case "serve":
		return runServe(ctx, args[1:], stderr, logger)
	case "health":
		return runHealth(ctx, args[1:], stderr)
	case "version":
		_, err := fmt.Fprintln(stdout, version)
		return err
	default:
		return fmt.Errorf("subcomando desconocido: %s (uso: heraldmesh [serve|health|version])", args[0])
	}
}

func runServe(ctx context.Context, args []string, stderr io.Writer, logger *slog.Logger) error {
	fsFlags := flag.NewFlagSet("serve", flag.ContinueOnError)
	fsFlags.SetOutput(stderr)
	publicAddr := fsFlags.String("public", ":8080", "dirección del servidor público")
	adminAddr := fsFlags.String("admin", "127.0.0.1:8081", "dirección del servidor privado")
	dataDir := fsFlags.String("data", "./data", "directorio de datos")
	if err := fsFlags.Parse(args); err != nil {
		return fmt.Errorf("argumentos inválidos para serve: %w", err)
	}

	publicSrv := &http.Server{
		Addr:              *publicAddr,
		Handler:           newPublicHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	adminSrv := &http.Server{
		Addr:              *adminAddr,
		Handler:           newAdminHandler(web.DistFS()),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 2)
	go func() {
		logger.Info("servidor público iniciado", "addr", *publicAddr, "data", *dataDir)
		if err := publicSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("servidor público: %w", err)
		}
	}()
	go func() {
		logger.Info("servidor privado iniciado", "addr", *adminAddr)
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("servidor privado: %w", err)
		}
	}()

	var serveErr error
	select {
	case <-ctx.Done():
		logger.Info("apagado ordenado iniciado")
	case err := <-errCh:
		serveErr = err
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var shutdownErrs []error
	if err := publicSrv.Shutdown(shutdownCtx); err != nil {
		shutdownErrs = append(shutdownErrs, fmt.Errorf("cerrar servidor público: %w", err))
	}
	if err := adminSrv.Shutdown(shutdownCtx); err != nil {
		shutdownErrs = append(shutdownErrs, fmt.Errorf("cerrar servidor privado: %w", err))
	}

	if serveErr != nil {
		return serveErr
	}
	if len(shutdownErrs) > 0 {
		return errors.Join(shutdownErrs...)
	}
	logger.Info("apagado completado")
	return nil
}

func runHealth(ctx context.Context, args []string, stderr io.Writer) error {
	fsFlags := flag.NewFlagSet("health", flag.ContinueOnError)
	fsFlags.SetOutput(stderr)
	url := fsFlags.String("url", "http://127.0.0.1:8080/health", "URL de comprobación de salud")
	if err := fsFlags.Parse(args); err != nil {
		return fmt.Errorf("argumentos inválidos para health: %w", err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, *url, nil)
	if err != nil {
		return fmt.Errorf("crear petición de salud: %w", err)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("consultar salud en %s: %w", *url, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("salud devolvió estado HTTP %d", resp.StatusCode)
	}
	return nil
}

func newPublicHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	})
	// Cualquier otra ruta del puerto público responde 404 sin cuerpo.
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	return mux
}

func newAdminHandler(dist fs.FS) http.Handler {
	fileServer := http.FileServer(http.FS(dist))
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if _, err := fs.Stat(dist, "index.html"); err != nil {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "El panel no está compilado.")
			return
		}

		cleanPath := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if cleanPath != "" {
			if info, err := fs.Stat(dist, cleanPath); err == nil && !info.IsDir() {
				fileServer.ServeHTTP(w, r)
				return
			}
		}

		indexBytes, err := fs.ReadFile(dist, "index.html")
		if err != nil {
			http.Error(w, "No se pudo leer index.html del panel", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(indexBytes)
	})
	return mux
}
