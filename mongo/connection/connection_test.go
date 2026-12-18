package connection

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Trendyol/go-mongo-cdc/config"
)

func TestNormalizeURI(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{in: "localhost:27017", want: "mongodb://localhost:27017"},
		{in: "  host1:27017,host2:27017/?replicaSet=rs0 ", want: "mongodb://host1:27017,host2:27017/?replicaSet=rs0"},
		{in: "mongodb://localhost:27017", want: "mongodb://localhost:27017"},
		{in: "MONGODB://localhost:27017", want: "MONGODB://localhost:27017"},
		{in: "mongodb+srv://cluster.example.net/mydb", want: "mongodb+srv://cluster.example.net/mydb"},
	}

	for _, tc := range tests {
		if got := NormalizeURI(tc.in); got != tc.want {
			t.Errorf("NormalizeURI(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func generateSelfSignedPEM(t *testing.T) (certPEM, combinedPEM []byte) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}

	certBlock := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyBlock := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	combined := append(append([]byte{}, certBlock...), keyBlock...)
	return certBlock, combined
}

func TestBuildTLSConfig(t *testing.T) {
	// Disabled returns nil config, nil error.
	cfg, err := buildTLSConfig(config.TLSConfig{})
	if err != nil || cfg != nil {
		t.Fatalf("disabled TLS = (%v, %v), want (nil, nil)", cfg, err)
	}

	// Enabled without files returns TLS 1.2+ config.
	cfg, err = buildTLSConfig(config.TLSConfig{Enabled: true, InsecureSkipVerify: true})
	if err != nil || cfg == nil {
		t.Fatalf("enabled TLS failed: %v", err)
	}
	if cfg.MinVersion != tls.VersionTLS12 || !cfg.InsecureSkipVerify {
		t.Errorf("unexpected TLS config: minVersion=%x insecure=%v", cfg.MinVersion, cfg.InsecureSkipVerify)
	}

	dir := t.TempDir()
	certPEM, combinedPEM := generateSelfSignedPEM(t)

	caFile := filepath.Join(dir, "ca.pem")
	certKeyFile := filepath.Join(dir, "client.pem")
	badFile := filepath.Join(dir, "bad.pem")
	if err := os.WriteFile(caFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certKeyFile, combinedPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(badFile, []byte("not pem data"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err = buildTLSConfig(config.TLSConfig{
		Enabled:     true,
		CAFile:      caFile,
		CertKeyFile: certKeyFile,
	})
	if err != nil || cfg == nil {
		t.Fatalf("valid CA+CertKey failed: %v", err)
	}
	if cfg.RootCAs == nil || len(cfg.Certificates) != 1 {
		t.Errorf("expected RootCAs and 1 client cert, got rootCAs=%v certs=%d", cfg.RootCAs != nil, len(cfg.Certificates))
	}

	// Enabled: false must strictly disable TLS even when CAFile/CertKeyFile are populated.
	cfg, err = buildTLSConfig(config.TLSConfig{
		Enabled:     false,
		CAFile:      filepath.Join(dir, "missing.pem"),
		CertKeyFile: filepath.Join(dir, "missing.pem"),
	})
	if err != nil || cfg != nil {
		t.Fatalf("TLS with Enabled=false should return (nil, nil), got (%v, %v)", cfg, err)
	}

	// Error paths when Enabled=true.
	if _, err := buildTLSConfig(config.TLSConfig{Enabled: true, CAFile: filepath.Join(dir, "missing.pem")}); err == nil {
		t.Error("expected error for missing CA file")
	}
	if _, err := buildTLSConfig(config.TLSConfig{Enabled: true, CAFile: badFile}); err == nil {
		t.Error("expected error for invalid CA PEM")
	}
	if _, err := buildTLSConfig(config.TLSConfig{Enabled: true, CertKeyFile: filepath.Join(dir, "missing.pem")}); err == nil {
		t.Error("expected error for missing cert/key file")
	}
	if _, err := buildTLSConfig(config.TLSConfig{Enabled: true, CertKeyFile: badFile}); err == nil {
		t.Error("expected error for invalid cert/key PEM")
	}
}
