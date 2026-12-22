package config

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-mongo-cdc/logger"
)

func validBaseConfig() Config {
	cfg := Config{
		MongoDB: MongoDB{
			Connection: Connection{
				URI:        "mongodb://localhost:27017/?replicaSet=rs0",
				Database:   "testdb",
				Collection: "testcoll",
			},
		},
		Partition: PartitionConfig{
			ConsumerGroup: "test-group",
		},
	}
	cfg.SetDefault()
	return cfg
}

func TestConfig_SetDefaultAndValidate(t *testing.T) {
	cfg := validBaseConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid default config failed validation: %v", err)
	}

	if cfg.Metric.Port != 8080 {
		t.Errorf("default Metric.Port = %d, want 8080", cfg.Metric.Port)
	}
	if cfg.Metric.Path != "/metrics" {
		t.Errorf("default Metric.Path = %q, want /metrics", cfg.Metric.Path)
	}
	if cfg.Checkpoint.Type != CheckpointTypeAuto {
		t.Errorf("default Checkpoint.Type = %q, want %q", cfg.Checkpoint.Type, CheckpointTypeAuto)
	}
	if cfg.Partition.TotalPartition != 15 {
		t.Errorf("default TotalPartition = %d, want 15", cfg.Partition.TotalPartition)
	}
	if cfg.Partition.StartupDelay != 0 {
		t.Errorf("default StartupDelay = %v, want 0", cfg.Partition.StartupDelay)
	}
	if cfg.MongoDB.Timeouts.PingTimeoutMS != 10000 {
		t.Errorf("default PingTimeoutMS = %d, want 10000", cfg.MongoDB.Timeouts.PingTimeoutMS)
	}
	if cfg.MongoDB.Connection.ReadPreference != "" {
		t.Errorf("default ReadPreference = %q, want empty (defer to URI/primary)", cfg.MongoDB.Connection.ReadPreference)
	}
	if cfg.Bootstrap.Strategy != BootstrapStrategyRange {
		t.Errorf("default Bootstrap.Strategy = %q, want %q", cfg.Bootstrap.Strategy, BootstrapStrategyRange)
	}
	if cfg.Bootstrap.BatchDelay != 0 || cfg.Bootstrap.MaxConcurrency != 0 || cfg.Bootstrap.SampleSize != 0 {
		t.Errorf("unexpected Bootstrap defaults: %+v", cfg.Bootstrap)
	}
	if cfg.ChangeStream.FullDocument != FullDocumentUpdateLookup {
		t.Errorf("default ChangeStream.FullDocument = %q, want %q", cfg.ChangeStream.FullDocument, FullDocumentUpdateLookup)
	}
	if cfg.ChangeStream.MaxAwaitTime != DefaultChangeStreamMaxAwaitTime {
		t.Errorf("default ChangeStream.MaxAwaitTime = %v, want %v", cfg.ChangeStream.MaxAwaitTime, DefaultChangeStreamMaxAwaitTime)
	}

	// Case-insensitive normalization of ReadPreference, Bootstrap.Strategy, and ChangeStream.FullDocument.
	cfgNorm := validBaseConfig()
	cfgNorm.MongoDB.Connection.ReadPreference = "  secondarypreferred "
	cfgNorm.Bootstrap.Strategy = " HASH "
	cfgNorm.ChangeStream.FullDocument = " WHENAVAILABLE "
	cfgNorm.SetDefault()
	if err := cfgNorm.Validate(); err != nil {
		t.Fatalf("normalized config failed validation: %v", err)
	}
	if cfgNorm.MongoDB.Connection.ReadPreference != ReadPreferenceSecondaryPreferred {
		t.Errorf("ReadPreference = %q, want %q", cfgNorm.MongoDB.Connection.ReadPreference, ReadPreferenceSecondaryPreferred)
	}
	if cfgNorm.Bootstrap.Strategy != BootstrapStrategyHash {
		t.Errorf("Bootstrap.Strategy = %q, want %q", cfgNorm.Bootstrap.Strategy, BootstrapStrategyHash)
	}
	if cfgNorm.ChangeStream.FullDocument != FullDocumentWhenAvailable {
		t.Errorf("ChangeStream.FullDocument = %q, want %q", cfgNorm.ChangeStream.FullDocument, FullDocumentWhenAvailable)
	}

	// AuthSource defaults to "admin" when Username is provided on a plain URI,
	// but is left unset for SRV URIs or URIs with an explicit authSource query parameter.
	cfgWithAuth := validBaseConfig()
	cfgWithAuth.MongoDB.Connection.Username = "alice"
	cfgWithAuth.MongoDB.Connection.Password = "secret"
	cfgWithAuth.MongoDB.Connection.AuthSource = ""
	cfgWithAuth.SetDefault()
	if cfgWithAuth.MongoDB.Connection.AuthSource != "admin" {
		t.Errorf("default AuthSource = %q, want admin", cfgWithAuth.MongoDB.Connection.AuthSource)
	}

	cfgSRV := validBaseConfig()
	cfgSRV.MongoDB.Connection.URI = "mongodb+srv://cluster0.example.net/testdb"
	cfgSRV.MongoDB.Connection.Username = "alice"
	cfgSRV.MongoDB.Connection.Password = "secret"
	cfgSRV.MongoDB.Connection.AuthSource = ""
	cfgSRV.SetDefault()
	if cfgSRV.MongoDB.Connection.AuthSource != "" {
		t.Errorf("SRV URI should defer AuthSource to TXT/URI resolution, got %q", cfgSRV.MongoDB.Connection.AuthSource)
	}
	// Small MaxPoolSize (< 5) and large HeartbeatInterval (>= 90s) must still validate after SetDefault().
	cfgSmall := validBaseConfig()
	cfgSmall.MongoDB.ConnectionPool.MaxPoolSize = 2
	cfgSmall.MongoDB.ConnectionPool.MinPoolSize = 0
	cfgSmall.Partition.HeartbeatInterval = 120 * time.Second
	cfgSmall.Partition.WorkerTimeout = 0
	cfgSmall.SetDefault()
	if err := cfgSmall.Validate(); err != nil {
		t.Fatalf("small pool / large heartbeat config failed validation: %v", err)
	}
	if cfgSmall.MongoDB.ConnectionPool.MinPoolSize != 2 {
		t.Errorf("MinPoolSize = %d, want 2", cfgSmall.MongoDB.ConnectionPool.MinPoolSize)
	}
	if cfgSmall.Partition.WorkerTimeout <= cfgSmall.Partition.HeartbeatInterval {
		t.Errorf("WorkerTimeout (%v) must exceed HeartbeatInterval (%v)", cfgSmall.Partition.WorkerTimeout, cfgSmall.Partition.HeartbeatInterval)
	}
}

func TestConfig_ValidateErrors(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
		substr string
	}{
		{
			name:   "missing URI",
			mutate: func(c *Config) { c.MongoDB.Connection.URI = "  " },
			substr: "uri is required",
		},
		{
			name:   "missing database",
			mutate: func(c *Config) { c.MongoDB.Connection.Database = "" },
			substr: "database is required",
		},
		{
			name:   "missing collection",
			mutate: func(c *Config) { c.MongoDB.Connection.Collection = "" },
			substr: "collection is required",
		},
		{
			name:   "username without password",
			mutate: func(c *Config) { c.MongoDB.Connection.Username = "alice" },
			substr: "username and password must be provided together",
		},
		{
			name:   "password without username",
			mutate: func(c *Config) { c.MongoDB.Connection.Password = "secret" },
			substr: "username and password must be provided together",
		},
		{
			name:   "zero maxPoolSize",
			mutate: func(c *Config) { c.MongoDB.ConnectionPool.MaxPoolSize = 0 },
			substr: "maxPoolSize must be greater than 0",
		},
		{
			name:   "minPoolSize greater than maxPoolSize",
			mutate: func(c *Config) { c.MongoDB.ConnectionPool.MinPoolSize = 200; c.MongoDB.ConnectionPool.MaxPoolSize = 10 },
			substr: "minPoolSize",
		},
		{
			name:   "negative maxIdleTimeMS",
			mutate: func(c *Config) { c.MongoDB.ConnectionPool.MaxIdleTimeMS = -1 },
			substr: "maxIdleTimeMS",
		},
		{
			name:   "negative connectTimeoutMS",
			mutate: func(c *Config) { c.MongoDB.Timeouts.ConnectTimeoutMS = -1 },
			substr: "connectTimeoutMS",
		},
		{
			name:   "negative serverSelectionTimeoutMS",
			mutate: func(c *Config) { c.MongoDB.Timeouts.ServerSelectionTimeoutMS = -1 },
			substr: "serverSelectionTimeoutMS",
		},
		{
			name:   "negative pingTimeoutMS",
			mutate: func(c *Config) { c.MongoDB.Timeouts.PingTimeoutMS = -1 },
			substr: "pingTimeoutMS",
		},
		{
			name:   "missing consumerGroup",
			mutate: func(c *Config) { c.Partition.ConsumerGroup = "" },
			substr: "consumerGroup is required",
		},
		{
			name:   "non-positive totalPartition",
			mutate: func(c *Config) { c.Partition.TotalPartition = 0 },
			substr: "totalPartition",
		},
		{
			name:   "workerTimeout <= heartbeatInterval",
			mutate: func(c *Config) { c.Partition.WorkerTimeout = c.Partition.HeartbeatInterval },
			substr: "workerTimeout",
		},
		{
			name:   "negative startupDelay",
			mutate: func(c *Config) { c.Partition.StartupDelay = -time.Second },
			substr: "startupDelay",
		},
		{
			name:   "invalid checkpoint type",
			mutate: func(c *Config) { c.Checkpoint.Type = "invalid" },
			substr: "invalid checkpoint type",
		},
		{
			name:   "non-positive tokenSaveTimeout",
			mutate: func(c *Config) { c.Checkpoint.TokenSaveTimeout = 0 },
			substr: "tokenSaveTimeout",
		},
		{
			name:   "non-positive changeStreamSaveCount",
			mutate: func(c *Config) { c.Checkpoint.ChangeStreamSaveCount = 0 },
			substr: "changeStreamSaveCount",
		},
		{
			name:   "invalid metric port",
			mutate: func(c *Config) { c.Metric.Port = 70000 },
			substr: "port must be between",
		},
		{
			name:   "metric path without leading slash",
			mutate: func(c *Config) { c.Metric.Path = "metrics" },
			substr: "metric path",
		},
		{
			name:   "metric path colliding with /health",
			mutate: func(c *Config) { c.Metric.Path = "/health" },
			substr: "conflicts with reserved endpoint",
		},
		{
			name:   "metric path colliding with /ready",
			mutate: func(c *Config) { c.Metric.Path = "/ready" },
			substr: "conflicts with reserved endpoint",
		},
		{
			name:   "metric path with wildcard brace",
			mutate: func(c *Config) { c.Metric.Path = "/{bad" },
			substr: "wildcard",
		},
		{
			name:   "metric path with whitespace",
			mutate: func(c *Config) { c.Metric.Path = "/metrics " },
			substr: "whitespace",
		},
		{
			name:   "invalid log level",
			mutate: func(c *Config) { c.Logger.LogLevel = "bogus" },
			substr: "logger config validation failed",
		},
		{
			name:   "non-positive gracefulShutdownTimeout",
			mutate: func(c *Config) { c.GracefulShutdownTimeout = 0 },
			substr: "gracefulShutdownTimeout",
		},
		{
			name:   "invalid readPreference",
			mutate: func(c *Config) { c.MongoDB.Connection.ReadPreference = "closest" },
			substr: "invalid readPreference",
		},
		{
			name:   "invalid bootstrap strategy",
			mutate: func(c *Config) { c.Bootstrap.Strategy = "random" },
			substr: "invalid bootstrap strategy",
		},
		{
			name:   "negative bootstrap batchDelay",
			mutate: func(c *Config) { c.Bootstrap.BatchDelay = -time.Millisecond },
			substr: "batchDelay",
		},
		{
			name:   "negative bootstrap maxConcurrency",
			mutate: func(c *Config) { c.Bootstrap.MaxConcurrency = -1 },
			substr: "maxConcurrency",
		},
		{
			name:   "negative bootstrap sampleSize",
			mutate: func(c *Config) { c.Bootstrap.SampleSize = -5 },
			substr: "sampleSize",
		},
		{
			name:   "invalid changeStream fullDocument",
			mutate: func(c *Config) { c.ChangeStream.FullDocument = "always" },
			substr: "invalid fullDocument",
		},
		{
			name:   "non-positive changeStream maxAwaitTime",
			mutate: func(c *Config) { c.ChangeStream.MaxAwaitTime = 0 },
			substr: "maxAwaitTime",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validBaseConfig()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatalf("expected validation error containing %q, got nil", tc.substr)
			}
			if !strings.Contains(err.Error(), tc.substr) {
				t.Errorf("error %q does not contain %q", err.Error(), tc.substr)
			}
		})
	}
}

func TestMetricConfig_DisabledSkipsPortValidation(t *testing.T) {
	cfg := validBaseConfig()
	cfg.Metric.Disabled = true
	cfg.Metric.Port = -1
	cfg.Metric.Path = "ignored"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("disabled metric config should pass validation: %v", err)
	}
}

func TestSanitizeURI(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{in: "", want: ""},
		{in: "localhost:27017", want: "localhost:27017"},
		{in: "mongodb://localhost:27017/mydb", want: "mongodb://localhost:27017/mydb"},
		{in: "mongodb://user:supersecret@localhost:27017/mydb?replicaSet=rs0", want: "mongodb://user:%2A%2A%2A@localhost:27017/mydb?replicaSet=rs0"},
		{in: "mongodb+srv://alice:p4ss@cluster0.example.net/db", want: "mongodb+srv://alice:%2A%2A%2A@cluster0.example.net/db"},
		{in: "alice:secret@host1:27017,host2:27017/db", want: "alice:%2A%2A%2A@host1:27017,host2:27017/db"},
		{in: "mongodb://bad:pass%ZZ@localhost:27017", want: "mongodb://***@localhost:27017"},
		{in: "bad:pass%ZZ@localhost:27017", want: "***@localhost:27017"},
		{
			in:   "alice:supersecret@localhost:27017/db?appName=http://svc",
			want: "alice:%2A%2A%2A@localhost:27017/db?appName=http://svc",
		},
		{
			in:   "mongodb://localhost:27017/db?tlsCertificateKeyFilePassword=keypass&authMechanismProperties=AWS_SESSION_TOKEN:tok123,SERVICE_NAME:mongo",
			want: "mongodb://localhost:27017/db?tlsCertificateKeyFilePassword=***&authMechanismProperties=AWS_SESSION_TOKEN:***,SERVICE_NAME:mongo",
		},
	}

	for _, tc := range tests {
		got := SanitizeURI(tc.in)
		if got != tc.want {
			t.Errorf("SanitizeURI(%q) = %q, want %q", tc.in, got, tc.want)
		}
		for _, secret := range []string{"supersecret", "p4ss", "pass%ZZ", "keypass", "tok123"} {
			if strings.Contains(got, secret) {
				t.Errorf("SanitizeURI(%q) leaked secret %q: %q", tc.in, secret, got)
			}
		}
	}
}

func TestConfig_PrintMasksCredentials(t *testing.T) {
	var buf bytes.Buffer
	t.Cleanup(func() {
		_ = logger.InitDefaultLogger(logger.INFO)
	})
	logger.SetLogger(logger.NewSlogLogger(&buf, slog.LevelInfo))

	cfg := validBaseConfig()
	cfg.MongoDB.Connection.URI = "mongodb://admin:topsecret@mongo:27017/?replicaSet=rs0"
	cfg.MongoDB.Connection.Username = "admin"
	cfg.MongoDB.Connection.Password = "my-secret-password"
	cfg.Print()

	out := buf.String()
	if strings.Contains(out, "topsecret") || strings.Contains(out, "my-secret-password") {
		t.Fatalf("Print() leaked secrets in log output: %s", out)
	}
	if !strings.Contains(out, "Password:***") {
		t.Errorf("Print() did not mask Password field: %s", out)
	}
}

func TestReadConfigFile_YAMLAndJSON(t *testing.T) {
	dir := t.TempDir()

	yamlPath := filepath.Join(dir, "config.yaml")
	yamlContent := `
mongodb:
  connection:
    uri: "mongodb://localhost:27017/?replicaSet=rs0"
    database: "shop"
    collection: "orders"
    authSource: "admin"
    readPreference: "secondaryPreferred"
    tls:
      enabled: true
      insecureSkipVerify: true
  timeouts:
    pingTimeoutMS: 5000
partition:
  consumerGroup: "orders-cg"
  totalPartition: 8
  startupDelay: 2s
bootstrap:
  strategy: range
  batchDelay: 50ms
  maxConcurrency: 2
  sampleSize: 512
changeStream:
  fullDocument: default
  maxAwaitTime: 10s
checkpoint:
  type: manual
  tokenSaveInterval: 5s
metric:
  port: 9091
  path: /custom-metrics
gracefulShutdownTimeout: 15s
`
	if err := os.WriteFile(yamlPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := ReadConfigFile(yamlPath)
	if err != nil {
		t.Fatalf("ReadConfigFile(yaml) failed: %v", err)
	}
	cfg.SetDefault()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("YAML config validation failed: %v", err)
	}
	if cfg.Partition.TotalPartition != 8 || cfg.Partition.StartupDelay != 2*time.Second {
		t.Errorf("unexpected partition config: %+v", cfg.Partition)
	}
	if cfg.Checkpoint.Type != CheckpointTypeManual || cfg.Checkpoint.TokenSaveInterval != 5*time.Second {
		t.Errorf("unexpected checkpoint config: %+v", cfg.Checkpoint)
	}
	if !cfg.MongoDB.Connection.TLS.Enabled || cfg.Metric.Port != 9091 || cfg.Metric.Path != "/custom-metrics" {
		t.Errorf("unexpected TLS/metric config: tls=%+v metric=%+v", cfg.MongoDB.Connection.TLS, cfg.Metric)
	}
	if cfg.MongoDB.Connection.ReadPreference != ReadPreferenceSecondaryPreferred {
		t.Errorf("ReadPreference = %q, want %q", cfg.MongoDB.Connection.ReadPreference, ReadPreferenceSecondaryPreferred)
	}
	if cfg.Bootstrap.Strategy != BootstrapStrategyRange || cfg.Bootstrap.BatchDelay != 50*time.Millisecond ||
		cfg.Bootstrap.MaxConcurrency != 2 || cfg.Bootstrap.SampleSize != 512 {
		t.Errorf("unexpected bootstrap config: %+v", cfg.Bootstrap)
	}
	if cfg.ChangeStream.FullDocument != FullDocumentDefault || cfg.ChangeStream.MaxAwaitTime != 10*time.Second {
		t.Errorf("unexpected changeStream config: %+v", cfg.ChangeStream)
	}

	jsonPath := filepath.Join(dir, "config.json")
	jsonContent := `{
  "mongodb": {
    "connection": {
      "uri": "mongodb://localhost:27017",
      "database": "shop",
      "collection": "orders"
    }
  },
  "partition": {
    "consumerGroup": "json-cg",
    "heartbeatInterval": "5s",
    "workerTimeout": "30s"
  },
  "gracefulShutdownTimeout": "12s"
}`
	if err := os.WriteFile(jsonPath, []byte(jsonContent), 0o600); err != nil {
		t.Fatal(err)
	}

	jcfg, err := ReadConfigFile(jsonPath)
	if err != nil {
		t.Fatalf("ReadConfigFile(json) failed: %v", err)
	}
	jcfg.SetDefault()
	if err := jcfg.Validate(); err != nil {
		t.Fatalf("JSON config validation failed: %v", err)
	}
	if jcfg.Partition.HeartbeatInterval != 5*time.Second || jcfg.GracefulShutdownTimeout != 12*time.Second {
		t.Errorf("JSON duration strings were not parsed properly: %+v", jcfg)
	}

	// JSON with standard encoding/json nanosecond integer durations (including 0) and round-trip.
	intJSONPath := filepath.Join(dir, "int-durations.json")
	roundTripCfg := validBaseConfig()
	roundTripCfg.Partition.StartupDelay = 0
	roundTripCfg.Partition.HeartbeatInterval = 7 * time.Second
	roundTripCfg.Bootstrap.BatchDelay = 25 * time.Millisecond
	roundTripCfg.ChangeStream.MaxAwaitTime = 8 * time.Second
	rawJSON, err := json.Marshal(roundTripCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(intJSONPath, rawJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	parsedRT, err := ReadConfigFile(intJSONPath)
	if err != nil {
		t.Fatalf("ReadConfigFile(round-trip int JSON) failed: %v", err)
	}
	if parsedRT.Partition.HeartbeatInterval != 7*time.Second || parsedRT.Partition.StartupDelay != 0 ||
		parsedRT.Bootstrap.BatchDelay != 25*time.Millisecond || parsedRT.ChangeStream.MaxAwaitTime != 8*time.Second {
		t.Errorf("nanosecond integer durations mismatch: part=%+v boot=%+v cs=%+v",
			parsedRT.Partition, parsedRT.Bootstrap, parsedRT.ChangeStream)
	}

	// Unknown field rejection.
	badYAML := filepath.Join(dir, "unknown.yml")
	if err := os.WriteFile(badYAML, []byte("unknownTopLevel: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadConfigFile(badYAML); err == nil {
		t.Fatal("expected error for unknown YAML field, got nil")
	}

	// Invalid JSON rejection.
	badJSON := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badJSON, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadConfigFile(badJSON); err == nil {
		t.Fatal("expected error for invalid JSON, got nil")
	}

	// Unsupported extension rejection.
	badExt := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(badExt, []byte(""), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadConfigFile(badExt); err == nil {
		t.Fatal("expected error for unsupported extension, got nil")
	}
}
