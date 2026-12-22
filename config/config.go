package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/Trendyol/go-mongo-cdc/logger"
	"go.yaml.in/yaml/v3"
)

const (
	CheckpointTypeAuto   = "auto"
	CheckpointTypeManual = "manual"

	ReadPreferencePrimary            = "primary"
	ReadPreferencePrimaryPreferred   = "primaryPreferred"
	ReadPreferenceSecondary          = "secondary"
	ReadPreferenceSecondaryPreferred = "secondaryPreferred"
	ReadPreferenceNearest            = "nearest"

	BootstrapStrategyRange = "range"
	BootstrapStrategyHash  = "hash"

	FullDocumentDefault       = "default"
	FullDocumentUpdateLookup  = "updateLookup"
	FullDocumentWhenAvailable = "whenAvailable"
	FullDocumentRequired      = "required"

	DefaultChangeStreamMaxAwaitTime = 5 * time.Second

	maxConfigFileBytes = 10 << 20 // 10 MiB
)

type Config struct {
	Partition               PartitionConfig    `json:"partition" yaml:"partition"`
	Logger                  LoggerConfig       `json:"logger" yaml:"logger"`
	MongoDB                 MongoDB            `json:"mongodb" yaml:"mongodb"`
	Checkpoint              CheckpointConfig   `json:"checkpoint" yaml:"checkpoint"`
	Bootstrap               BootstrapConfig    `json:"bootstrap" yaml:"bootstrap"`
	ChangeStream            ChangeStreamConfig `json:"changeStream" yaml:"changeStream"`
	Metric                  MetricConfig       `json:"metric" yaml:"metric"`
	GracefulShutdownTimeout time.Duration      `json:"gracefulShutdownTimeout" yaml:"gracefulShutdownTimeout"`
}

type MongoDB struct {
	Connection     Connection     `json:"connection" yaml:"connection"`
	Timeouts       Timeouts       `json:"timeouts" yaml:"timeouts"`
	ConnectionPool ConnectionPool `json:"connectionPool" yaml:"connectionPool"`
}

type TLSConfig struct {
	CAFile             string `json:"caFile" yaml:"caFile"`
	CertKeyFile        string `json:"certKeyFile" yaml:"certKeyFile"`
	Enabled            bool   `json:"enabled" yaml:"enabled"`
	InsecureSkipVerify bool   `json:"insecureSkipVerify" yaml:"insecureSkipVerify"`
}

type Connection struct {
	URI            string    `json:"uri" yaml:"uri"`
	Username       string    `json:"username" yaml:"username"`
	Password       string    `json:"password" yaml:"password"`
	AuthSource     string    `json:"authSource" yaml:"authSource"`
	Database       string    `json:"database" yaml:"database"`
	Collection     string    `json:"collection" yaml:"collection"`
	ReadPreference string    `json:"readPreference" yaml:"readPreference"`
	TLS            TLSConfig `json:"tls" yaml:"tls"`
}

type ConnectionPool struct {
	MaxPoolSize   uint64 `json:"maxPoolSize" yaml:"maxPoolSize"`
	MinPoolSize   uint64 `json:"minPoolSize" yaml:"minPoolSize"`
	MaxIdleTimeMS int64  `json:"maxIdleTimeMS" yaml:"maxIdleTimeMS"`
}

type Timeouts struct {
	ConnectTimeoutMS         int64 `json:"connectTimeoutMS" yaml:"connectTimeoutMS"`
	ServerSelectionTimeoutMS int64 `json:"serverSelectionTimeoutMS" yaml:"serverSelectionTimeoutMS"`
	PingTimeoutMS            int64 `json:"pingTimeoutMS" yaml:"pingTimeoutMS"`
}

type MetricConfig struct {
	BindAddress string `json:"bindAddress" yaml:"bindAddress"`
	Path        string `json:"path" yaml:"path"`
	Port        int    `json:"port" yaml:"port"`
	Disabled    bool   `json:"disabled" yaml:"disabled"`
}

type LoggerConfig struct {
	LogLevel string `json:"logLevel" yaml:"logLevel"`
}

type CheckpointConfig struct {
	Type                    string        `json:"type" yaml:"type"`
	TokenSaveTimeout        time.Duration `json:"tokenSaveTimeout" yaml:"tokenSaveTimeout"`
	TokenSaveInterval       time.Duration `json:"tokenSaveInterval" yaml:"tokenSaveInterval"`
	ChangeStreamSaveCount   int           `json:"changeStreamSaveCount" yaml:"changeStreamSaveCount"`
	BootstrapSaveCount      int           `json:"bootstrapSaveCount" yaml:"bootstrapSaveCount"`
	BootstrapSaveInterval   time.Duration `json:"bootstrapSaveInterval" yaml:"bootstrapSaveInterval"`
	BootstrapQueryBatchSize int32         `json:"bootstrapQueryBatchSize" yaml:"bootstrapQueryBatchSize"`
	IdleHeartbeatInterval   time.Duration `json:"idleHeartbeatInterval" yaml:"idleHeartbeatInterval"`
	MaxIdleTime             time.Duration `json:"maxIdleTime" yaml:"maxIdleTime"`
}

type BootstrapConfig struct {
	Strategy       string        `json:"strategy" yaml:"strategy"`
	BatchDelay     time.Duration `json:"batchDelay" yaml:"batchDelay"`
	MaxConcurrency int           `json:"maxConcurrency" yaml:"maxConcurrency"`
	SampleSize     int           `json:"sampleSize" yaml:"sampleSize"`
}

type ChangeStreamConfig struct {
	FullDocument string        `json:"fullDocument" yaml:"fullDocument"`
	MaxAwaitTime time.Duration `json:"maxAwaitTime" yaml:"maxAwaitTime"`
}

type PartitionConfig struct {
	WorkersCollection      string        `json:"workersCollection" yaml:"workersCollection"`
	PartitionsCollection   string        `json:"partitionsCollection" yaml:"partitionsCollection"`
	ConsumerGroup          string        `json:"consumerGroup" yaml:"consumerGroup"`
	HeartbeatInterval      time.Duration `json:"heartbeatInterval" yaml:"heartbeatInterval"`
	WorkerTimeout          time.Duration `json:"workerTimeout" yaml:"workerTimeout"`
	RebalanceCheckInterval time.Duration `json:"rebalanceCheckInterval" yaml:"rebalanceCheckInterval"`
	StartupDelay           time.Duration `json:"startupDelay" yaml:"startupDelay"`
	TotalPartition         int           `json:"totalPartition" yaml:"totalPartition"`
}

func (c *Config) SetDefault() {
	c.setDefaultMongo()
	c.setDefaultMetricAndLogger()
	c.setDefaultCheckpoint()
	c.setDefaultBootstrap()
	c.setDefaultChangeStream()
	c.setDefaultPartition()
	c.setDefaultGracefulShutdown()
}

func (c *Config) setDefaultMongo() {
	if normalized, ok := NormalizeReadPreference(c.MongoDB.Connection.ReadPreference); ok {
		c.MongoDB.Connection.ReadPreference = normalized
	}
	lowerURI := strings.ToLower(strings.TrimSpace(c.MongoDB.Connection.URI))
	if c.MongoDB.Connection.AuthSource == "" &&
		c.MongoDB.Connection.Username != "" &&
		!strings.HasPrefix(lowerURI, "mongodb+srv://") &&
		!strings.Contains(lowerURI, "authsource=") {
		c.MongoDB.Connection.AuthSource = "admin"
	}

	if c.MongoDB.ConnectionPool.MaxPoolSize == 0 {
		c.MongoDB.ConnectionPool.MaxPoolSize = 100
	}

	if c.MongoDB.ConnectionPool.MinPoolSize == 0 {
		c.MongoDB.ConnectionPool.MinPoolSize = min(uint64(5), c.MongoDB.ConnectionPool.MaxPoolSize)
	}

	if c.MongoDB.ConnectionPool.MaxIdleTimeMS == 0 {
		c.MongoDB.ConnectionPool.MaxIdleTimeMS = 300000
	}

	if c.MongoDB.Timeouts.ConnectTimeoutMS == 0 {
		c.MongoDB.Timeouts.ConnectTimeoutMS = 30000
	}

	if c.MongoDB.Timeouts.ServerSelectionTimeoutMS == 0 {
		c.MongoDB.Timeouts.ServerSelectionTimeoutMS = 60000
	}

	if c.MongoDB.Timeouts.PingTimeoutMS == 0 {
		c.MongoDB.Timeouts.PingTimeoutMS = 10000
	}
}

func (c *Config) setDefaultMetricAndLogger() {
	if c.Metric.Port == 0 && !c.Metric.Disabled {
		c.Metric.Port = 8080
	}
	if strings.TrimSpace(c.Metric.Path) == "" {
		c.Metric.Path = "/metrics"
	}
	if strings.TrimSpace(c.Logger.LogLevel) == "" {
		c.Logger.LogLevel = logger.INFO
	}
}

func (c *Config) setDefaultCheckpoint() {
	if strings.TrimSpace(c.Checkpoint.Type) == "" {
		c.Checkpoint.Type = CheckpointTypeAuto
	}
	if c.Checkpoint.TokenSaveInterval == 0 {
		c.Checkpoint.TokenSaveInterval = 10 * time.Second
	}
	if c.Checkpoint.BootstrapSaveCount == 0 {
		c.Checkpoint.BootstrapSaveCount = 2500
	}
	if c.Checkpoint.TokenSaveTimeout == 0 {
		c.Checkpoint.TokenSaveTimeout = 10 * time.Second
	}
	if c.Checkpoint.BootstrapSaveInterval == 0 {
		c.Checkpoint.BootstrapSaveInterval = 10 * time.Second
	}
	if c.Checkpoint.BootstrapQueryBatchSize == 0 {
		c.Checkpoint.BootstrapQueryBatchSize = 2500
	}
	if c.Checkpoint.IdleHeartbeatInterval == 0 {
		c.Checkpoint.IdleHeartbeatInterval = 3 * time.Minute
	}
	if c.Checkpoint.MaxIdleTime == 0 {
		c.Checkpoint.MaxIdleTime = 15 * time.Minute
	}
	if c.Checkpoint.ChangeStreamSaveCount == 0 {
		c.Checkpoint.ChangeStreamSaveCount = 500
	}
}

func (c *Config) setDefaultBootstrap() {
	if strings.TrimSpace(c.Bootstrap.Strategy) == "" {
		c.Bootstrap.Strategy = BootstrapStrategyRange
	} else {
		c.Bootstrap.Strategy = strings.ToLower(strings.TrimSpace(c.Bootstrap.Strategy))
	}
}

func (c *Config) setDefaultChangeStream() {
	if strings.TrimSpace(c.ChangeStream.FullDocument) == "" {
		c.ChangeStream.FullDocument = FullDocumentUpdateLookup
	} else if normalized, ok := NormalizeFullDocument(c.ChangeStream.FullDocument); ok {
		c.ChangeStream.FullDocument = normalized
	}
	if c.ChangeStream.MaxAwaitTime == 0 {
		c.ChangeStream.MaxAwaitTime = DefaultChangeStreamMaxAwaitTime
	}
}

func (c *Config) setDefaultPartition() {
	if c.Partition.HeartbeatInterval == 0 {
		c.Partition.HeartbeatInterval = 10 * time.Second
	}
	if c.Partition.WorkerTimeout == 0 {
		c.Partition.WorkerTimeout = max(90*time.Second, 3*c.Partition.HeartbeatInterval)
	}
	if strings.TrimSpace(c.Partition.WorkersCollection) == "" {
		c.Partition.WorkersCollection = "workers"
	}
	if strings.TrimSpace(c.Partition.PartitionsCollection) == "" {
		c.Partition.PartitionsCollection = "partition_assignments"
	}
	if c.Partition.RebalanceCheckInterval == 0 {
		c.Partition.RebalanceCheckInterval = 10 * time.Second
	}
	if c.Partition.TotalPartition == 0 {
		c.Partition.TotalPartition = 15
	}
}

func (c *Config) setDefaultGracefulShutdown() {
	if c.GracefulShutdownTimeout == 0 {
		c.GracefulShutdownTimeout = 10 * time.Second
	}
}

func (c *Config) Validate() error {
	if err := c.MongoDB.Validate(); err != nil {
		return fmt.Errorf("mongodb config validation failed: %w", err)
	}
	if err := c.Partition.Validate(); err != nil {
		return fmt.Errorf("partition config validation failed: %w", err)
	}
	if err := c.Checkpoint.Validate(); err != nil {
		return fmt.Errorf("checkpoint config validation failed: %w", err)
	}
	if err := c.Bootstrap.Validate(); err != nil {
		return fmt.Errorf("bootstrap config validation failed: %w", err)
	}
	if err := c.ChangeStream.Validate(); err != nil {
		return fmt.Errorf("changeStream config validation failed: %w", err)
	}
	if err := c.Metric.Validate(); err != nil {
		return fmt.Errorf("metric config validation failed: %w", err)
	}
	if _, err := logger.ParseLevel(c.Logger.LogLevel); err != nil {
		return fmt.Errorf("logger config validation failed: %w", err)
	}
	if c.GracefulShutdownTimeout <= 0 {
		return fmt.Errorf("gracefulShutdownTimeout must be positive, got %v", c.GracefulShutdownTimeout)
	}
	return nil
}

func (m *MongoDB) Validate() error {
	if err := m.Connection.Validate(); err != nil {
		return fmt.Errorf("connection validation failed: %w", err)
	}
	if err := m.ConnectionPool.Validate(); err != nil {
		return fmt.Errorf("connection pool validation failed: %w", err)
	}
	if err := m.Timeouts.Validate(); err != nil {
		return fmt.Errorf("timeouts validation failed: %w", err)
	}
	return nil
}

func (c *Connection) Validate() error {
	if isEmpty(c.URI) {
		return errors.New("uri is required")
	}
	if isEmpty(c.Database) {
		return errors.New("database is required")
	}
	if isEmpty(c.Collection) {
		return errors.New("collection is required")
	}
	if (!isEmpty(c.Username) && isEmpty(c.Password)) || (isEmpty(c.Username) && !isEmpty(c.Password)) {
		return errors.New("username and password must be provided together")
	}
	if !isEmpty(c.ReadPreference) {
		if _, ok := NormalizeReadPreference(c.ReadPreference); !ok {
			return fmt.Errorf(
				"invalid readPreference %q (must be %q, %q, %q, %q, or %q)",
				c.ReadPreference,
				ReadPreferencePrimary,
				ReadPreferencePrimaryPreferred,
				ReadPreferenceSecondary,
				ReadPreferenceSecondaryPreferred,
				ReadPreferenceNearest,
			)
		}
	}
	return nil
}

// NormalizeReadPreference canonicalizes a MongoDB read preference mode name (case-insensitively).
func NormalizeReadPreference(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "primary":
		return ReadPreferencePrimary, true
	case "primarypreferred":
		return ReadPreferencePrimaryPreferred, true
	case "secondary":
		return ReadPreferenceSecondary, true
	case "secondarypreferred":
		return ReadPreferenceSecondaryPreferred, true
	case "nearest":
		return ReadPreferenceNearest, true
	default:
		return "", false
	}
}

// NormalizeFullDocument canonicalizes a MongoDB change stream fullDocument mode name (case-insensitively).
func NormalizeFullDocument(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "default":
		return FullDocumentDefault, true
	case "updatelookup":
		return FullDocumentUpdateLookup, true
	case "whenavailable":
		return FullDocumentWhenAvailable, true
	case "required":
		return FullDocumentRequired, true
	default:
		return "", false
	}
}

func (cp *ConnectionPool) Validate() error {
	if cp.MaxPoolSize == 0 {
		return errors.New("maxPoolSize must be greater than 0")
	}
	if cp.MinPoolSize > cp.MaxPoolSize {
		return fmt.Errorf("minPoolSize (%d) cannot be greater than maxPoolSize (%d)",
			cp.MinPoolSize, cp.MaxPoolSize)
	}
	if cp.MaxIdleTimeMS < 0 {
		return fmt.Errorf("maxIdleTimeMS cannot be negative (%d)", cp.MaxIdleTimeMS)
	}
	return nil
}

func (t *Timeouts) Validate() error {
	if t.ConnectTimeoutMS < 0 {
		return fmt.Errorf("connectTimeoutMS cannot be negative (%d)", t.ConnectTimeoutMS)
	}
	if t.ServerSelectionTimeoutMS < 0 {
		return fmt.Errorf("serverSelectionTimeoutMS cannot be negative (%d)", t.ServerSelectionTimeoutMS)
	}
	if t.PingTimeoutMS < 0 {
		return fmt.Errorf("pingTimeoutMS cannot be negative (%d)", t.PingTimeoutMS)
	}
	return nil
}

func (mc *MetricConfig) Validate() error {
	if mc.Disabled {
		return nil
	}
	if mc.Port < 0 || mc.Port > 65535 {
		return fmt.Errorf("port must be between 0 and 65535, got %d", mc.Port)
	}
	return ValidateMetricPath(mc.Path)
}

// ValidateMetricPath validates a Prometheus HTTP route path so http.ServeMux registration cannot panic or collide.
func ValidateMetricPath(path string) error {
	if !strings.HasPrefix(path, "/") {
		return fmt.Errorf("metric path must start with '/', got %q", path)
	}
	if path == "/health" || path == "/ready" {
		return fmt.Errorf("metric path %q conflicts with reserved endpoint", path)
	}
	if strings.ContainsAny(path, "?#{}") {
		return fmt.Errorf("metric path %q must not contain query, fragment, or wildcard characters", path)
	}
	for _, r := range path {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("metric path %q must not contain whitespace or control characters", path)
		}
	}
	return nil
}

func (cc *CheckpointConfig) Validate() error {
	switch cc.Type {
	case CheckpointTypeAuto, CheckpointTypeManual:
	default:
		return fmt.Errorf("invalid checkpoint type %q (must be %q or %q)", cc.Type, CheckpointTypeAuto, CheckpointTypeManual)
	}
	if cc.TokenSaveTimeout <= 0 {
		return fmt.Errorf("tokenSaveTimeout must be positive, got %v", cc.TokenSaveTimeout)
	}
	if cc.TokenSaveInterval <= 0 {
		return fmt.Errorf("tokenSaveInterval must be positive, got %v", cc.TokenSaveInterval)
	}
	if cc.ChangeStreamSaveCount <= 0 {
		return fmt.Errorf("changeStreamSaveCount must be positive, got %d", cc.ChangeStreamSaveCount)
	}
	if cc.BootstrapSaveCount <= 0 {
		return fmt.Errorf("bootstrapSaveCount must be positive, got %d", cc.BootstrapSaveCount)
	}
	if cc.BootstrapSaveInterval <= 0 {
		return fmt.Errorf("bootstrapSaveInterval must be positive, got %v", cc.BootstrapSaveInterval)
	}
	if cc.BootstrapQueryBatchSize <= 0 {
		return fmt.Errorf("bootstrapQueryBatchSize must be positive, got %d", cc.BootstrapQueryBatchSize)
	}
	if cc.IdleHeartbeatInterval <= 0 {
		return fmt.Errorf("idleHeartbeatInterval must be positive, got %v", cc.IdleHeartbeatInterval)
	}
	if cc.MaxIdleTime <= 0 {
		return fmt.Errorf("maxIdleTime must be positive, got %v", cc.MaxIdleTime)
	}
	return nil
}

func (bc *BootstrapConfig) Validate() error {
	switch strings.ToLower(strings.TrimSpace(bc.Strategy)) {
	case BootstrapStrategyRange, BootstrapStrategyHash:
	default:
		return fmt.Errorf("invalid bootstrap strategy %q (must be %q or %q)", bc.Strategy, BootstrapStrategyRange, BootstrapStrategyHash)
	}
	if bc.BatchDelay < 0 {
		return fmt.Errorf("batchDelay cannot be negative, got %v", bc.BatchDelay)
	}
	if bc.MaxConcurrency < 0 {
		return fmt.Errorf("maxConcurrency cannot be negative, got %d", bc.MaxConcurrency)
	}
	if bc.SampleSize < 0 {
		return fmt.Errorf("sampleSize cannot be negative, got %d", bc.SampleSize)
	}
	return nil
}

func (cs *ChangeStreamConfig) Validate() error {
	if _, ok := NormalizeFullDocument(cs.FullDocument); !ok {
		return fmt.Errorf(
			"invalid fullDocument %q (must be %q, %q, %q, or %q)",
			cs.FullDocument,
			FullDocumentDefault,
			FullDocumentUpdateLookup,
			FullDocumentWhenAvailable,
			FullDocumentRequired,
		)
	}
	if cs.MaxAwaitTime <= 0 {
		return fmt.Errorf("maxAwaitTime must be positive, got %v", cs.MaxAwaitTime)
	}
	return nil
}

func (p *PartitionConfig) Validate() error {
	if isEmpty(p.ConsumerGroup) {
		return errors.New(
			"consumerGroup is required. Please specify a unique consumer group name for this CDC application " +
				"(e.g., 'elasticsearch', 'kafka', 'myapp')",
		)
	}
	if p.TotalPartition <= 0 {
		return fmt.Errorf("totalPartition must be positive, got %d", p.TotalPartition)
	}
	if isEmpty(p.WorkersCollection) {
		return errors.New("workersCollection is required")
	}
	if isEmpty(p.PartitionsCollection) {
		return errors.New("partitionsCollection is required")
	}
	if p.HeartbeatInterval <= 0 {
		return fmt.Errorf("heartbeatInterval must be positive, got %v", p.HeartbeatInterval)
	}
	if p.WorkerTimeout <= p.HeartbeatInterval {
		return fmt.Errorf("workerTimeout (%v) must be greater than heartbeatInterval (%v)", p.WorkerTimeout, p.HeartbeatInterval)
	}
	if p.RebalanceCheckInterval <= 0 {
		return fmt.Errorf("rebalanceCheckInterval must be positive, got %v", p.RebalanceCheckInterval)
	}
	if p.StartupDelay < 0 {
		return fmt.Errorf("startupDelay cannot be negative, got %v", p.StartupDelay)
	}
	return nil
}

func isEmpty(s string) bool {
	return strings.TrimSpace(s) == ""
}

// SanitizeURI masks any embedded userinfo credentials and sensitive query parameters in a MongoDB connection URI.
func SanitizeURI(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	lower := strings.ToLower(trimmed)
	hasScheme := strings.HasPrefix(lower, "mongodb://") || strings.HasPrefix(lower, "mongodb+srv://")
	candidate := trimmed
	if !hasScheme {
		candidate = "mongodb://" + trimmed
	}
	u, err := url.Parse(candidate)
	if err != nil {
		return sanitizeFallbackURI(trimmed, hasScheme)
	}
	if u.User != nil {
		if _, hasPass := u.User.Password(); hasPass {
			u.User = url.UserPassword(u.User.Username(), "***")
		}
	}
	if u.RawQuery != "" {
		u.RawQuery = sanitizeQueryString(u.RawQuery)
	}
	sanitized := u.String()
	if !hasScheme {
		sanitized = strings.TrimPrefix(sanitized, "mongodb://")
	}
	return sanitized
}

func sanitizeFallbackURI(trimmed string, hasScheme bool) string {
	result := trimmed
	if idx := strings.LastIndex(result, "@"); idx != -1 {
		if hasScheme {
			if schemeIdx := strings.Index(result, "://"); schemeIdx != -1 && schemeIdx < idx {
				result = result[:schemeIdx+3] + "***@" + result[idx+1:]
			}
		} else {
			result = "***@" + result[idx+1:]
		}
	}
	if qIdx := strings.Index(result, "?"); qIdx != -1 {
		result = result[:qIdx+1] + sanitizeQueryString(result[qIdx+1:])
	}
	return result
}

func sanitizeQueryString(rawQuery string) string {
	parts := strings.Split(rawQuery, "&")
	changed := false
	for i, part := range parts {
		eqIdx := strings.Index(part, "=")
		if eqIdx == -1 {
			continue
		}
		key := part[:eqIdx]
		val := part[eqIdx+1:]
		lowerKey := strings.ToLower(key)
		switch lowerKey {
		case "tlscertificatekeyfilepassword", "sslcertificatekeyfilepassword":
			parts[i] = key + "=***"
			changed = true
		case "authmechanismproperties":
			if redacted, ok := redactAuthMechanismProperties(val); ok {
				parts[i] = key + "=" + redacted
				changed = true
			}
		}
	}
	if !changed {
		return rawQuery
	}
	return strings.Join(parts, "&")
}

func redactAuthMechanismProperties(rawVal string) (string, bool) {
	decoded, err := url.QueryUnescape(rawVal)
	if err != nil {
		decoded = rawVal
	}
	props := strings.Split(decoded, ",")
	changed := false
	for i, prop := range props {
		colonIdx := strings.Index(prop, ":")
		if colonIdx == -1 {
			continue
		}
		propKey := prop[:colonIdx]
		if strings.EqualFold(strings.TrimSpace(propKey), "AWS_SESSION_TOKEN") {
			props[i] = propKey + ":***"
			changed = true
		}
	}
	if !changed {
		return rawVal, false
	}
	return strings.Join(props, ","), true
}

// Print logs the loaded configuration with sensitive fields redacted.
func (c *Config) Print() {
	masked := *c
	if masked.MongoDB.Connection.Password != "" {
		masked.MongoDB.Connection.Password = "***"
	}
	masked.MongoDB.Connection.URI = SanitizeURI(masked.MongoDB.Connection.URI)
	logger.Log.Info("MongoDB CDC Configuration loaded: %+v", masked)
}

// ReadConfigFile reads a JSON or YAML configuration file based on its extension.
func ReadConfigFile(filename string) (Config, error) {
	switch strings.ToLower(filepath.Ext(filename)) {
	case ".json":
		return ReadConfigJSON(filename)
	case ".yml", ".yaml":
		return ReadConfigYAML(filename)
	default:
		return Config{}, fmt.Errorf("unsupported config file extension %q (expected .json, .yml, or .yaml)", filepath.Ext(filename))
	}
}

var durationConfigKeys = map[string]struct{}{
	"gracefulShutdownTimeout": {},
	"tokenSaveTimeout":        {},
	"tokenSaveInterval":       {},
	"bootstrapSaveInterval":   {},
	"idleHeartbeatInterval":   {},
	"maxIdleTime":             {},
	"heartbeatInterval":       {},
	"workerTimeout":           {},
	"rebalanceCheckInterval":  {},
	"startupDelay":            {},
	"batchDelay":              {},
	"maxAwaitTime":            {},
}

func normalizeDurationScalars(node *yaml.Node) {
	if node == nil {
		return
	}
	switch node.Kind {
	case yaml.DocumentNode:
		for _, child := range node.Content {
			normalizeDurationScalars(child)
		}
	case yaml.MappingNode:
		for i := 0; i+1 < len(node.Content); i += 2 {
			keyNode := node.Content[i]
			valNode := node.Content[i+1]
			if _, isDuration := durationConfigKeys[keyNode.Value]; isDuration &&
				valNode.Kind == yaml.ScalarNode && valNode.Tag == "!!int" {
				if nanos, err := strconv.ParseInt(valNode.Value, 10, 64); err == nil {
					valNode.Tag = "!!str"
					valNode.Value = time.Duration(nanos).String()
				}
				continue
			}
			normalizeDurationScalars(valNode)
		}
	case yaml.SequenceNode:
		for _, child := range node.Content {
			normalizeDurationScalars(child)
		}
	default:
	}
}

func decodeConfigStrict(data []byte) (Config, error) {
	var cfg Config
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return cfg, err
	}
	if root.Kind == 0 || len(root.Content) == 0 {
		return cfg, nil
	}
	normalizeDurationScalars(&root)

	normalized, err := yaml.Marshal(&root)
	if err != nil {
		return cfg, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(normalized))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return cfg, err
	}
	return cfg, nil
}

// ReadConfigJSON parses a JSON configuration file (supporting Go duration strings such as "10s" and nanosecond integers).
func ReadConfigJSON(filename string) (Config, error) {
	var cfg Config
	data, err := readFile(filename)
	if err != nil {
		return cfg, err
	}
	if !json.Valid(data) {
		return cfg, fmt.Errorf("invalid JSON in config file %q", filename)
	}
	return decodeConfigStrict(data)
}

// ReadConfigYAML parses a YAML configuration file with strict unknown-field checking
// (supporting both Go duration strings and nanosecond integers).
func ReadConfigYAML(filename string) (Config, error) {
	var cfg Config
	data, err := readFile(filename)
	if err != nil {
		return cfg, err
	}
	return decodeConfigStrict(data)
}

func readFile(filename string) ([]byte, error) {
	cleanPath := filepath.Clean(filename)
	file, err := os.Open(cleanPath)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = file.Close()
	}()
	data, err := io.ReadAll(io.LimitReader(file, maxConfigFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxConfigFileBytes {
		return nil, fmt.Errorf("config file %q exceeds maximum size of %d bytes", filename, maxConfigFileBytes)
	}
	return data, nil
}
