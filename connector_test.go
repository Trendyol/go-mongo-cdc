package cdc

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/metric"
	"github.com/Trendyol/go-mongo-cdc/models"
	"github.com/Trendyol/go-mongo-cdc/mongo/connection"
	"github.com/Trendyol/go-mongo-cdc/stream"
	"github.com/prometheus/client_golang/prometheus"
)

type fakeStream struct {
	startFn           func(ctx context.Context) error
	stopCalled        atomic.Int32
	commitCalled      atomic.Int32
	commitBootCalled  atomic.Int32
	setHandlerCalled  atomic.Int32
	lastBootPartition atomic.Int32
}

func (f *fakeStream) Start(ctx context.Context) error {
	if f.startFn != nil {
		return f.startFn(ctx)
	}
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeStream) Stop(_ context.Context) error {
	f.stopCalled.Add(1)
	return nil
}

func (f *fakeStream) Commit() { f.commitCalled.Add(1) }

func (f *fakeStream) CommitBootstrap(partitionID int) {
	f.commitBootCalled.Add(1)
	f.lastBootPartition.Store(int32(partitionID))
}

func (f *fakeStream) SetEventHandler(_ models.EventHandler) { f.setHandlerCalled.Add(1) }

type fakeRegistry struct {
	addr string
}

func (f *fakeRegistry) StartMetricsServer(ctx context.Context, _ config.MetricConfig) error {
	<-ctx.Done()
	return nil
}
func (f *fakeRegistry) Addr() string                             { return f.addr }
func (f *fakeRegistry) PrometheusRegistry() *prometheus.Registry { return prometheus.NewRegistry() }

type fakeMongoClient struct {
	connection.Client
	closed atomic.Int32
}

func (f *fakeMongoClient) Close(_ context.Context) error {
	f.closed.Add(1)
	return nil
}

func TestNewConnector_ValidationErrors(t *testing.T) {
	if _, err := NewConnector(config.Config{}, nil); err == nil {
		t.Fatal("expected error for nil listener")
	}

	noopListener := func(_ *stream.ListenerContext) error { return nil }
	if _, err := NewConnector(config.Config{}, noopListener); err == nil {
		t.Fatal("expected validation error for empty config")
	}

	dir := t.TempDir()
	badExt := filepath.Join(dir, "config.txt")
	if err := os.WriteFile(badExt, []byte(""), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewConnectorWithConfigFile(context.Background(), badExt, noopListener); err == nil {
		t.Fatal("expected error for unsupported config file extension")
	}
}

func TestConnector_LifecycleAndDelegation(t *testing.T) {
	cfg := config.Config{
		Checkpoint: config.CheckpointConfig{Type: config.CheckpointTypeManual},
		Metric:     config.MetricConfig{Disabled: true},
	}

	fs := &fakeStream{}
	fc := &fakeMongoClient{}
	fr := &fakeRegistry{addr: "127.0.0.1:9999"}

	c := &connector{
		stream:             fs,
		prometheusRegistry: fr,
		mongoClient:        fc,
		metricInstance:     metric.NewMetric("db", "coll"),
		workerID:           "test-worker",
		cancelCh:           make(chan os.Signal, 1),
		cfg:                cfg,
	}

	c.Commit()
	c.CommitBootstrap(3)
	c.SetEventHandler(&models.EmptyEventHandler{})

	if fs.commitCalled.Load() != 1 || fs.commitBootCalled.Load() != 1 || fs.lastBootPartition.Load() != 3 || fs.setHandlerCalled.Load() != 1 {
		t.Errorf("delegation mismatch: commit=%d boot=%d part=%d handler=%d",
			fs.commitCalled.Load(), fs.commitBootCalled.Load(), fs.lastBootPartition.Load(), fs.setHandlerCalled.Load())
	}
	if c.MetricsAddr() != "127.0.0.1:9999" {
		t.Errorf("MetricsAddr() = %q, want 127.0.0.1:9999", c.MetricsAddr())
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- c.Start(ctx)
	}()

	time.Sleep(20 * time.Millisecond)
	// Starting concurrently while running returns an error.
	if err := c.Start(context.Background()); err == nil {
		t.Fatal("expected error when starting already-running connector")
	}

	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("graceful context cancel returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Start did not return after context cancellation")
	}

	// Close is idempotent.
	c.Close()
	c.Close()
	if fs.stopCalled.Load() != 1 || fc.closed.Load() != 1 {
		t.Errorf("expected Stop and Close called once each, got stop=%d close=%d",
			fs.stopCalled.Load(), fc.closed.Load())
	}

	// Starting after Close returns an error.
	if err := c.Start(context.Background()); err == nil {
		t.Fatal("expected error when starting closed connector")
	}
}

func TestConnector_StartPropagatesStreamError(t *testing.T) {
	boom := errors.New("standalone mongodb unsupported")
	cfg := config.Config{
		Checkpoint: config.CheckpointConfig{Type: config.CheckpointTypeAuto},
		Metric:     config.MetricConfig{Disabled: true},
	}

	fs := &fakeStream{
		startFn: func(_ context.Context) error { return boom },
	}
	fc := &fakeMongoClient{}
	c := &connector{
		stream:             fs,
		prometheusRegistry: &fakeRegistry{},
		mongoClient:        fc,
		metricInstance:     metric.NewMetric("db", "coll"),
		workerID:           "test-worker",
		cancelCh:           make(chan os.Signal, 1),
		cfg:                cfg,
	}

	err := c.Start(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("Start() error = %v, want %v", err, boom)
	}
	if fs.stopCalled.Load() != 1 || fc.closed.Load() != 1 {
		t.Errorf("auto mode must close connector on stream error, got stop=%d close=%d",
			fs.stopCalled.Load(), fc.closed.Load())
	}
}
