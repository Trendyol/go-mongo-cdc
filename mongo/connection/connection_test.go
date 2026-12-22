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
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-mongo-cdc/config"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

func TestNormalizeURI(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{in: "localhost:27017", want: "mongodb://localhost:27017"},
		{in: "  host1:27017,host2:27017/?replicaSet=rs0 ", want: "mongodb://host1:27017,host2:27017/?replicaSet=rs0"},
		{in: "mongodb://localhost:27017", want: "mongodb://localhost:27017"},
		{in: "MONGODB://localhost:27017", want: "mongodb://localhost:27017"},
		{in: "mongodb+srv://cluster.example.net/mydb", want: "mongodb+srv://cluster.example.net/mydb"},
		{in: "MONGODB+SRV://User:Pass@Cluster.Example.Net/MyDB", want: "mongodb+srv://User:Pass@Cluster.Example.Net/MyDB"},
	}

	for _, tc := range tests {
		if got := NormalizeURI(tc.in); got != tc.want {
			t.Errorf("NormalizeURI(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestBuildClientOptions_SRVAndCredentialMerging(t *testing.T) {
	// Preserves URI authSource when separate Username/Password are provided without config AuthSource.
	opts, err := buildClientOptions(config.MongoDB{
		Connection: config.Connection{
			URI:      "mongodb://localhost:27017/mydb?authSource=customAuth",
			Username: "alice",
			Password: "secret",
		},
	})
	if err != nil {
		t.Fatalf("buildClientOptions failed: %v", err)
	}
	if err := opts.Validate(); err != nil {
		t.Fatalf("opts.Validate failed: %v", err)
	}
	if opts.Auth == nil || opts.Auth.Username != "alice" || opts.Auth.Password != "secret" || opts.Auth.AuthSource != "customAuth" {
		t.Fatalf("unexpected merged auth options: %+v", opts.Auth)
	}

	// Preserves URI authMechanism when embedded credentials are overridden via config.
	optsMech, err := buildClientOptions(config.MongoDB{
		Connection: config.Connection{
			URI:      "mongodb://orig:origpass@localhost:27017/mydb?authMechanism=SCRAM-SHA-256&authSource=customAuth",
			Username: "alice",
			Password: "secret",
		},
	})
	if err != nil {
		t.Fatalf("buildClientOptions(mech) failed: %v", err)
	}
	if err := optsMech.Validate(); err != nil {
		t.Fatalf("optsMech.Validate failed: %v", err)
	}
	if optsMech.Auth == nil || optsMech.Auth.AuthMechanism != "SCRAM-SHA-256" || optsMech.Auth.AuthSource != "customAuth" {
		t.Fatalf("expected authMechanism and authSource preserved, got %+v", optsMech.Auth)
	}

	// Explicit config.AuthSource overrides URI authSource.
	optsOverride, err := buildClientOptions(config.MongoDB{
		Connection: config.Connection{
			URI:        "mongodb://localhost:27017/mydb?authSource=fromURI",
			Username:   "alice",
			Password:   "secret",
			AuthSource: "fromConfig",
		},
	})
	if err != nil {
		t.Fatalf("buildClientOptions override failed: %v", err)
	}
	if optsOverride.Auth == nil || optsOverride.Auth.AuthSource != "fromConfig" {
		t.Fatalf("expected explicit AuthSource=fromConfig, got %+v", optsOverride.Auth)
	}

	// SRV URI must be passed directly as mongodb+srv:// (triggering SRV lookup, not mangled with mongodb://).
	srvOpts, err := buildClientOptions(config.MongoDB{
		Connection: config.Connection{
			URI: "MONGODB+SRV://user:pass@nonexistent.invalid/mydb",
		},
	})
	if err != nil {
		t.Fatalf("buildClientOptions(SRV) returned unexpected error: %v", err)
	}
	valErr := srvOpts.Validate()
	if valErr == nil || !strings.Contains(valErr.Error(), "SRV lookup") {
		t.Fatalf("expected SRV lookup attempt for mongodb+srv:// URI, got: %v", valErr)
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

func TestResolveReadPreferenceAndClientOptions(t *testing.T) {
	tests := []struct {
		name     string
		conn     config.Connection
		wantMode readpref.Mode
		wantErr  bool
	}{
		{
			name:     "default primary when unset",
			conn:     config.Connection{URI: "mongodb://localhost:27017/?replicaSet=rs0"},
			wantMode: readpref.PrimaryMode,
		},
		{
			name:     "honors URI readPreference when config unset",
			conn:     config.Connection{URI: "mongodb://localhost:27017/?replicaSet=rs0&readPreference=secondaryPreferred"},
			wantMode: readpref.SecondaryPreferredMode,
		},
		{
			name: "explicit config overrides URI readPreference",
			conn: config.Connection{
				URI:            "mongodb://localhost:27017/?replicaSet=rs0&readPreference=secondary",
				ReadPreference: config.ReadPreferenceNearest,
			},
			wantMode: readpref.NearestMode,
		},
		{
			name: "case-insensitive explicit config",
			conn: config.Connection{
				URI:            "mongodb://localhost:27017/?replicaSet=rs0",
				ReadPreference: "PRIMARYPREFERRED",
			},
			wantMode: readpref.PrimaryPreferredMode,
		},
		{
			name: "invalid config readPreference errors",
			conn: config.Connection{
				URI:            "mongodb://localhost:27017/?replicaSet=rs0",
				ReadPreference: "bogus",
			},
			wantErr: true,
		},
		{
			name:    "invalid URI readPreference errors",
			conn:    config.Connection{URI: "mongodb://localhost:27017/?readPreference=bogus"},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rp, err := ResolveReadPreference(tc.conn)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %v", rp)
				}
				return
			}
			if err != nil {
				t.Fatalf("ResolveReadPreference unexpected error: %v", err)
			}
			if rp.Mode() != tc.wantMode {
				t.Errorf("mode = %v, want %v", rp.Mode(), tc.wantMode)
			}
		})
	}

	// Verify buildClientOptions applies explicit ReadPreference over URI readPreference.
	opts, err := buildClientOptions(config.MongoDB{
		Connection: config.Connection{
			URI:            "mongodb://localhost:27017/mydb?readPreference=secondary",
			ReadPreference: config.ReadPreferenceSecondaryPreferred,
		},
	})
	if err != nil {
		t.Fatalf("buildClientOptions failed: %v", err)
	}
	if opts.ReadPreference == nil || opts.ReadPreference.Mode() != readpref.SecondaryPreferredMode {
		t.Fatalf("client ReadPreference = %v, want SecondaryPreferred", opts.ReadPreference)
	}
}
