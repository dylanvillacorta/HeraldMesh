package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// generateCerts genera una CA autofirmada y un certificado de hoja con los SAN indicados.
func generateCerts(hosts []string, certDir string) (*tls.Config, []byte, error) {
	now := time.Now().UTC()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generar clave CA: %w", err)
	}
	caSerial, err := randSerial()
	if err != nil {
		return nil, nil, fmt.Errorf("generar serial CA: %w", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          caSerial,
		Subject:               pkix.Name{CommonName: "HeraldMesh Lab Root CA", Organization: []string{"HeraldMesh Lab"}},
		NotBefore:             now.Add(-1 * time.Hour),
		NotAfter:              now.Add(10 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, nil, fmt.Errorf("crear certificado CA: %w", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return nil, nil, fmt.Errorf("parsear certificado CA: %w", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generar clave hoja: %w", err)
	}
	leafSerial, err := randSerial()
	if err != nil {
		return nil, nil, fmt.Errorf("generar serial hoja: %w", err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: leafSerial,
		Subject:      pkix.Name{CommonName: "api.telegram.org", Organization: []string{"HeraldMesh Lab"}},
		NotBefore:    now.Add(-1 * time.Hour),
		NotAfter:     now.Add(365 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	seenDNS := map[string]bool{}
	seenIP := map[string]bool{}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			key := ip.String()
			if !seenIP[key] {
				leafTmpl.IPAddresses = append(leafTmpl.IPAddresses, ip)
				seenIP[key] = true
			}
			continue
		}
		if h != "" && !seenDNS[h] {
			leafTmpl.DNSNames = append(leafTmpl.DNSNames, h)
			seenDNS[h] = true
		}
	}

	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		return nil, nil, fmt.Errorf("crear certificado hoja: %w", err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		return nil, nil, fmt.Errorf("serializar clave hoja: %w", err)
	}
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	leafKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER})

	if certDir != "" {
		if err := os.MkdirAll(certDir, 0o755); err != nil {
			return nil, nil, fmt.Errorf("crear carpeta de certificados: %w", err)
		}
		caPath := filepath.Join(certDir, "ca.crt")
		tmpFile, err := os.CreateTemp(certDir, ".ca-*.crt.tmp")
		if err != nil {
			return nil, nil, fmt.Errorf("crear temporal ca.crt: %w", err)
		}
		tmpPath := tmpFile.Name()
		if _, err := tmpFile.Write(caPEM); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return nil, nil, fmt.Errorf("escribir temporal ca.crt: %w", err)
		}
		if err := tmpFile.Chmod(0o644); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return nil, nil, fmt.Errorf("permisos ca.crt: %w", err)
		}
		if err := tmpFile.Close(); err != nil {
			_ = os.Remove(tmpPath)
			return nil, nil, fmt.Errorf("cerrar temporal ca.crt: %w", err)
		}
		if err := os.Rename(tmpPath, caPath); err != nil {
			_ = os.Remove(tmpPath)
			return nil, nil, fmt.Errorf("renombrar ca.crt: %w", err)
		}
	}

	tlsCert, err := tls.X509KeyPair(leafPEM, leafKeyPEM)
	if err != nil {
		return nil, nil, fmt.Errorf("cargar par TLS: %w", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	}, caPEM, nil
}

func randSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	return rand.Int(rand.Reader, limit)
}
