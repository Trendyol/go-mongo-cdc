package metric

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Registry interface {
	StartMetricsServer(ctx context.Context, cfg config.MetricConfig) error
	Addr() string
	PrometheusRegistry() *prometheus.Registry
}

type registry struct {
	metric    Metric
	collector *Collector
	promReg   *prometheus.Registry
	mu        sync.RWMutex
	server    *http.Server
	addr      string
}

func NewRegistry(m Metric) Registry {
	promReg := prometheus.NewRegistry()
	collector := NewCollector(m)
	promReg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		collector,
	)

	return &registry{
		metric:    m,
		collector: collector,
		promReg:   promReg,
	}
}

func (r *registry) PrometheusRegistry() *prometheus.Registry {
	return r.promReg
}

func (r *registry) Addr() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.addr
}

func (r *registry) StartMetricsServer(ctx context.Context, cfg config.MetricConfig) error {
	if cfg.Disabled {
		<-ctx.Done()
		return nil
	}

	metricPath := cfg.Path
	if metricPath == "" {
		metricPath = "/metrics"
	}
	if err := config.ValidateMetricPath(metricPath); err != nil {
		return fmt.Errorf("invalid metric path: %w", err)
	}

	bindAddr := net.JoinHostPort(cfg.BindAddress, strconv.Itoa(cfg.Port))
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", bindAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", bindAddr, err)
	}

	mux := http.NewServeMux()
	mux.Handle(metricPath, promhttp.HandlerFor(r.promReg, promhttp.HandlerOpts{}))

	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})

	mux.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) {
		if r.metric.IsReady() {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("Ready"))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("Not Ready"))
	})

	srv := &http.Server{
		Handler:           mux,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       120 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
	}

	r.mu.Lock()
	r.server = srv
	r.addr = listener.Addr().String()
	r.mu.Unlock()

	logger.Log.Info("Metrics server listening on %s (path=%s)", listener.Addr().String(), metricPath)

	serveErrCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErrCh <- err
		}
		close(serveErrCh)
	}()

	clearServer := func() {
		r.mu.Lock()
		r.server = nil
		r.addr = ""
		r.mu.Unlock()
	}

	select {
	case err := <-serveErrCh:
		clearServer()
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Log.Warn("Error shutting down metrics server: %v", err)
			_ = srv.Close()
		}
		if serveErr := <-serveErrCh; serveErr != nil {
			logger.Log.Debug("Metrics server stopped with error during shutdown: %v", serveErr)
		}
		clearServer()
		return nil
	}
}
