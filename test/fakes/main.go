package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	telegramAddr := flag.String("telegram-addr", ":443", "dirección HTTPS para Telegram falso")
	smtpTLSAddr := flag.String("smtp-tls-addr", ":465", "dirección SMTP TLS implícito")
	smtpStartTLSAddr := flag.String("smtp-starttls-addr", ":587", "dirección SMTP STARTTLS")
	controlAddr := flag.String("control-addr", ":8090", "dirección HTTP de control y consulta")
	certDir := flag.String("cert-dir", "/certs", "carpeta donde escribir ca.crt")
	hosts := flag.String("hosts", "api.telegram.org,smtp.lab,localhost,127.0.0.1", "SAN adicionales separados por coma")
	hangDuration := flag.Duration("hang-duration", 60*time.Second, "duración máxima del modo hang")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	var hostList []string
	for _, h := range strings.Split(*hosts, ",") {
		if trimmed := strings.TrimSpace(h); trimmed != "" {
			hostList = append(hostList, trimmed)
		}
	}

	tlsCfg, _, err := generateCerts(hostList, *certDir)
	if err != nil {
		logger.Error("no se pudieron generar los certificados", "err", err)
		os.Exit(1)
	}

	state := newFakeState(*hangDuration)

	tgLn, err := tls.Listen("tcp", *telegramAddr, tlsCfg)
	if err != nil {
		logger.Error("no se pudo abrir puerto Telegram", "addr", *telegramAddr, "err", err)
		os.Exit(1)
	}
	smtpTLSLn, err := net.Listen("tcp", *smtpTLSAddr)
	if err != nil {
		logger.Error("no se pudo abrir puerto SMTP TLS", "addr", *smtpTLSAddr, "err", err)
		os.Exit(1)
	}
	smtpStartTLSLn, err := net.Listen("tcp", *smtpStartTLSAddr)
	if err != nil {
		logger.Error("no se pudo abrir puerto SMTP STARTTLS", "addr", *smtpStartTLSAddr, "err", err)
		os.Exit(1)
	}
	ctrlLn, err := net.Listen("tcp", *controlAddr)
	if err != nil {
		logger.Error("no se pudo abrir puerto de control", "addr", *controlAddr, "err", err)
		os.Exit(1)
	}

	tgSrv := &http.Server{Handler: &telegramHandler{state: state}}
	ctrlSrv := &http.Server{Handler: newControlMux(state)}

	errCh := make(chan error, 4)
	go func() {
		if err := tgSrv.Serve(tgLn); err != nil && err != http.ErrServerClosed {
			errCh <- fmt.Errorf("telegram: %w", err)
		}
	}()
	go func() {
		if err := (&smtpServer{state: state, tlsConfig: tlsCfg, implicit: true}).serve(smtpTLSLn); err != nil {
			errCh <- fmt.Errorf("smtp tls: %w", err)
		}
	}()
	go func() {
		if err := (&smtpServer{state: state, tlsConfig: tlsCfg, implicit: false}).serve(smtpStartTLSLn); err != nil {
			errCh <- fmt.Errorf("smtp starttls: %w", err)
		}
	}()
	go func() {
		if err := ctrlSrv.Serve(ctrlLn); err != nil && err != http.ErrServerClosed {
			errCh <- fmt.Errorf("control: %w", err)
		}
	}()

	logger.Info("canales falsos listos",
		"telegram", tgLn.Addr().String(),
		"smtp_tls", smtpTLSLn.Addr().String(),
		"smtp_starttls", smtpStartTLSLn.Addr().String(),
		"control", ctrlLn.Addr().String(),
		"cert_dir", *certDir,
	)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		logger.Info("apagando canales falsos", "signal", sig.String())
	case err := <-errCh:
		logger.Error("error en servidor de canales falsos", "err", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	state.close()
	_ = tgSrv.Shutdown(ctx)
	_ = ctrlSrv.Shutdown(ctx)
	_ = smtpTLSLn.Close()
	_ = smtpStartTLSLn.Close()
}
