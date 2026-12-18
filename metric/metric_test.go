package metric

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetric_AtomicOperationsAndBootstrapRefCount(t *testing.T) {
	m := NewMetric("shop", "orders")
	if m.Database() != "shop" || m.Collection() != "orders" {
		t.Fatalf("unexpected labels: db=%q coll=%q", m.Database(), m.Collection())
	}

	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.IncInsertTotal()
			m.IncUpdateTotal()
			m.IncDeleteTotal()
			m.IncReplaceTotal()
			m.IncCheckpointSaveTotal()
			m.IncCheckpointSaveErrorTotal()
			m.IncBootstrapDocumentTotal()
			m.IncPartitionAcquireTotal()
			m.IncPartitionReleaseTotal()
			m.IncResumeTokenExpiredTotal()
			m.IncChangeStreamErrorTotal()
			m.IncChangeStreamRestartTotal()
			m.IncListenerErrorTotal()
			m.IncPartitionRebalanceTotal()
		}()
	}
	wg.Wait()

	if m.GetInsertTotal() != 10 || m.GetUpdateTotal() != 10 || m.GetDeleteTotal() != 10 || m.GetReplaceTotal() != 10 {
		t.Errorf("unexpected op totals: ins=%d upd=%d del=%d rep=%d",
			m.GetInsertTotal(), m.GetUpdateTotal(), m.GetDeleteTotal(), m.GetReplaceTotal())
	}
	if m.GetCheckpointSaveTotal() != 10 || m.GetCheckpointSaveErrorTotal() != 10 || m.GetBootstrapDocumentTotal() != 10 {
		t.Errorf("unexpected checkpoint/bootstrap totals")
	}

	// Multi-partition bootstrap refcount must remain active until last partition finishes and never underflow.
	m.IncBootstrapActive()
	m.IncBootstrapActive()
	if !m.GetBootstrapStatus() {
		t.Fatal("expected bootstrap status true with 2 active partitions")
	}
	m.DecBootstrapActive()
	if !m.GetBootstrapStatus() {
		t.Fatal("expected bootstrap status still true with 1 active partition")
	}
	m.DecBootstrapActive()
	if m.GetBootstrapStatus() {
		t.Fatal("expected bootstrap status false when all partitions done")
	}
	m.DecBootstrapActive()
	m.IncBootstrapActive()
	if !m.GetBootstrapStatus() {
		t.Fatal("DecBootstrapActive underflowed below 0")
	}
	m.SetBootstrapStatus(false)
	if m.GetBootstrapStatus() {
		t.Fatal("SetBootstrapStatus(false) did not clear status")
	}

	now := time.Now()
	m.SetCDCLatency(125)
	m.SetCheckpointSaveLatency(40)
	m.SetActivePartitionCount(4)
	m.SetLastEventTime(now)
	m.SetListenerLatency(2_500_000)
	m.SetLastCheckpointTime(now)
	m.SetReady(true)

	if m.GetCDCLatency() != 125 || m.GetCheckpointSaveLatency() != 40 || m.GetActivePartitionCount() != 4 {
		t.Errorf("gauge mismatch")
	}
	if m.GetLastEventTime() != now.Unix() || m.GetLastCheckpointTime() != now.Unix() || m.GetListenerLatency() != 2_500_000 {
		t.Errorf("timestamp/latency gauge mismatch")
	}
	if !m.IsReady() {
		t.Error("expected IsReady() == true")
	}
}

func TestRegistry_MultipleInstancesAndPrometheusLint(t *testing.T) {
	m1 := NewMetric("db1", "coll1")
	m2 := NewMetric("db2", "coll2")

	// Creating multiple registries in the same process must not panic.
	r1 := NewRegistry(m1)
	r2 := NewRegistry(m2)

	m1.IncInsertTotal()
	m1.SetLastEventTime(time.Now().Add(-2 * time.Second))
	m1.SetLastCheckpointTime(time.Now().Add(-1 * time.Second))

	problems, err := testutil.GatherAndLint(r1.PrometheusRegistry())
	if err != nil {
		t.Fatalf("GatherAndLint failed: %v", err)
	}
	for _, p := range problems {
		// Ignore standard Go/process runtime metrics if any; all go_mongo_cdc_* metrics must be lint-clean.
		if strings.HasPrefix(p.Metric, "go_mongo_cdc_") {
			t.Errorf("Prometheus lint issue on %s: %s", p.Metric, p.Text)
		}
	}

	count, err := testutil.GatherAndCount(r2.PrometheusRegistry(),
		"go_mongo_cdc_insert_total",
		"go_mongo_cdc_event_lag_seconds",
		"go_mongo_cdc_build_info",
	)
	if err != nil {
		t.Fatalf("GatherAndCount failed: %v", err)
	}
	if count != 3 {
		t.Errorf("expected 3 collected metric series, got %d", count)
	}
}

func TestRegistry_HTTPServerEndpointsAndGracefulShutdown(t *testing.T) {
	m := NewMetric("shop", "orders")
	m.IncInsertTotal()
	reg := NewRegistry(m)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- reg.StartMetricsServer(ctx, config.MetricConfig{
			BindAddress: "127.0.0.1",
			Port:        0,
			Path:        "/metrics",
		})
	}()

	var addr string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		addr = reg.Addr()
		if addr != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if addr == "" {
		cancel()
		t.Fatal("metrics server did not bind within timeout")
	}

	baseURL := "http://" + addr
	httpClient := &http.Client{Timeout: 2 * time.Second}
	defer httpClient.CloseIdleConnections()

	// /health -> 200 OK
	resp, err := httpClient.Get(baseURL + "/health")
	if err != nil {
		t.Fatalf("GET /health failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("/health status = %d, want 200", resp.StatusCode)
	}

	// /ready -> 503 before ready
	resp, err = httpClient.Get(baseURL + "/ready")
	if err != nil {
		t.Fatalf("GET /ready failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("/ready before ready = %d, want 503", resp.StatusCode)
	}

	// /ready -> 200 after SetReady(true)
	m.SetReady(true)
	resp, err = httpClient.Get(baseURL + "/ready")
	if err != nil {
		t.Fatalf("GET /ready after ready failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("/ready after ready = %d, want 200", resp.StatusCode)
	}

	// /metrics -> contains labeled go_mongo_cdc_insert_total
	resp, err = httpClient.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", resp.StatusCode)
	}
	if !strings.Contains(string(body), `go_mongo_cdc_insert_total{collection="orders",database="shop"} 1`) {
		t.Errorf("/metrics missing expected labeled insert counter:\n%s", string(body))
	}

	httpClient.CloseIdleConnections()
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Errorf("StartMetricsServer returned unexpected error on shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("metrics server did not shut down cleanly")
	}
	if reg.Addr() != "" {
		t.Errorf("expected Addr() cleared after shutdown, got %q", reg.Addr())
	}

	// Reserved / invalid metric path must return an error instead of panicking.
	if err := reg.StartMetricsServer(context.Background(), config.MetricConfig{
		BindAddress: "127.0.0.1",
		Port:        0,
		Path:        "/health",
	}); err == nil {
		t.Error("expected error for reserved metric path /health")
	}
}

func TestRegistry_DisabledServerExitsOnCancel(t *testing.T) {
	reg := NewRegistry(NewMetric("db", "coll"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := reg.StartMetricsServer(ctx, config.MetricConfig{Disabled: true}); err != nil {
		t.Fatalf("disabled metrics server returned error: %v", err)
	}
	if reg.Addr() != "" {
		t.Errorf("expected empty Addr when disabled, got %q", reg.Addr())
	}
}
