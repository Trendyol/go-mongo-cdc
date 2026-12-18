package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	cdc "github.com/Trendyol/go-mongo-cdc"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/Trendyol/go-mongo-cdc/stream"
)

const (
	defaultConfigPath  = "/app/config.yml"
	defaultControlPort = 8081
	defaultSinkPort    = 8080
	defaultMetricsPort = 8080
	sinkPostAttempts   = 15
	sinkPostBackoff    = 150 * time.Millisecond
)

type sinkEvent struct {
	DocID         string `json:"docId"`
	Operation     string `json:"operation"`
	Value         string `json:"value,omitempty"`
	Pod           string `json:"pod"`
	DeploymentRev string `json:"deploymentRev"`
	PartitionID   int    `json:"partitionId"`
	IsBootstrap   bool   `json:"isBootstrap"`
}

type sinkKeyRecord struct {
	LastOp        string   `json:"lastOp"`
	LastValue     string   `json:"lastValue,omitempty"`
	LastPod       string   `json:"lastPod"`
	DeploymentRev string   `json:"deploymentRev"`
	Ops           []string `json:"ops"`
	PartitionID   int      `json:"partitionId"`
	Count         int      `json:"count"`
	SawBootstrap  bool     `json:"sawBootstrap"`
}

type sinkSnapshot struct {
	Keys        map[string]sinkKeyRecord `json:"keys"`
	TotalEvents int64                    `json:"totalEvents"`
}

type nodeState struct {
	PodName         string `json:"podName"`
	DeploymentRev   string `json:"deploymentRev"`
	OwnedPartitions []int  `json:"ownedPartitions"`
	OwnedCount      int    `json:"ownedCount"`
	ReceivedTotal   int64  `json:"receivedTotal"`
	MetricsReady    bool   `json:"metricsReady"`
	MetricsHealth   bool   `json:"metricsHealth"`
}

func envInt(name string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	mode := strings.ToLower(strings.TrimSpace(os.Getenv("MODE")))
	if mode == "sink" {
		return runSinkServer(envInt("SINK_PORT", defaultSinkPort))
	}
	return runConsumer()
}

func runSinkServer(port int) error {
	var (
		mu          sync.RWMutex
		totalEvents int64
		keys        = make(map[string]sinkKeyRecord)
	)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/event", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var ev sinkEvent
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&ev); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		totalEvents++
		rec := keys[ev.DocID]
		rec.LastOp = ev.Operation
		if ev.Value != "" {
			rec.LastValue = ev.Value
		}
		rec.LastPod = ev.Pod
		rec.DeploymentRev = ev.DeploymentRev
		rec.PartitionID = ev.PartitionID
		rec.Count++
		rec.Ops = append(rec.Ops, ev.Operation)
		if ev.IsBootstrap {
			rec.SawBootstrap = true
		}
		keys[ev.DocID] = rec
		mu.Unlock()

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/events", func(w http.ResponseWriter, _ *http.Request) {
		mu.RLock()
		copied := make(map[string]sinkKeyRecord, len(keys))
		for k, v := range keys {
			v.Ops = slices.Clone(v.Ops)
			copied[k] = v
		}
		snap := sinkSnapshot{
			TotalEvents: totalEvents,
			Keys:        copied,
		}
		mu.RUnlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(snap)
	})

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigCh)

	select {
	case err := <-errCh:
		return err
	case <-sigCh:
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		return srv.Shutdown(shutCtx)
	}
}

type consumerRuntime struct {
	httpClient    *http.Client
	podName       string
	deploymentRev string
	sinkURL       string
	metricsPort   int
	receivedTotal atomic.Int64

	mu    sync.RWMutex
	owned map[int]struct{}
}

func (c *consumerRuntime) BeforePartitionStart(_ int) {}

func (c *consumerRuntime) AfterPartitionStart(partitionID int) {
	c.mu.Lock()
	c.owned[partitionID] = struct{}{}
	c.mu.Unlock()
}

func (c *consumerRuntime) BeforePartitionStop(_ int) {}

func (c *consumerRuntime) AfterPartitionStop(partitionID int) {
	c.mu.Lock()
	delete(c.owned, partitionID)
	c.mu.Unlock()
}

func (c *consumerRuntime) ownedPartitions() []int {
	c.mu.RLock()
	out := make([]int, 0, len(c.owned))
	for pid := range c.owned {
		out = append(out, pid)
	}
	c.mu.RUnlock()
	slices.Sort(out)
	return out
}

func (c *consumerRuntime) postToSink(ctx context.Context, ev sinkEvent) error {
	if c.sinkURL == "" {
		return nil
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}

	var lastErr error
	for attempt := range sinkPostAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		req, reqErr := http.NewRequestWithContext(reqCtx, http.MethodPost, c.sinkURL, bytes.NewReader(payload))
		if reqErr != nil {
			cancel()
			return reqErr
		}
		req.Header.Set("Content-Type", "application/json")
		resp, doErr := c.httpClient.Do(req)
		if doErr == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			cancel()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			lastErr = fmt.Errorf("event sink returned HTTP %d", resp.StatusCode)
		} else {
			cancel()
			lastErr = doErr
		}

		if attempt+1 < sinkPostAttempts {
			timer := time.NewTimer(sinkPostBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return fmt.Errorf("post event %s to sink: %w", ev.DocID, lastErr)
}

func (c *consumerRuntime) onMessage(lc *stream.ListenerContext) error {
	if err := lc.Context.Err(); err != nil {
		return err
	}

	val := ""
	if lc.Message.FullDocument != nil {
		if v, ok := lc.Message.FullDocument["val"]; ok {
			val = fmt.Sprint(v)
		}
	}

	ev := sinkEvent{
		DocID:         fmt.Sprint(lc.Message.DocumentID),
		Operation:     string(lc.Message.OperationType),
		Value:         val,
		Pod:           c.podName,
		DeploymentRev: c.deploymentRev,
		PartitionID:   lc.PartitionID,
		IsBootstrap:   lc.IsBootstrap,
	}
	if err := c.postToSink(lc.Context, ev); err != nil {
		return err
	}

	c.receivedTotal.Add(1)
	lc.Ack()
	return nil
}

func (c *consumerRuntime) probeLocalEndpoint(ctx context.Context, path string) bool {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	url := fmt.Sprintf("http://127.0.0.1:%d%s", c.metricsPort, path)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func runConsumer() error {
	sigCtx, stopSig := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stopSig()

	configPath := strings.TrimSpace(os.Getenv("CONFIG_PATH"))
	if configPath == "" {
		configPath = defaultConfigPath
	}
	podName := strings.TrimSpace(os.Getenv("POD_NAME"))
	if podName == "" {
		podName, _ = os.Hostname()
	}
	deploymentRev := strings.TrimSpace(os.Getenv("DEPLOYMENT_REV"))
	sinkHost := strings.TrimSpace(os.Getenv("EVENT_SINK_HOST"))
	sinkURL := ""
	if sinkHost != "" {
		sinkURL = "http://" + sinkHost + "/event"
	}

	rt := &consumerRuntime{
		httpClient:    &http.Client{Timeout: 5 * time.Second},
		podName:       podName,
		deploymentRev: deploymentRev,
		sinkURL:       sinkURL,
		metricsPort:   envInt("METRICS_PORT", defaultMetricsPort),
		owned:         make(map[int]struct{}),
	}

	controlPort := envInt("CONTROL_PORT", defaultControlPort)
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/state", func(w http.ResponseWriter, r *http.Request) {
		owned := rt.ownedPartitions()
		st := nodeState{
			PodName:         rt.podName,
			DeploymentRev:   rt.deploymentRev,
			OwnedPartitions: owned,
			OwnedCount:      len(owned),
			ReceivedTotal:   rt.receivedTotal.Load(),
			MetricsReady:    rt.probeLocalEndpoint(r.Context(), "/ready"),
			MetricsHealth:   rt.probeLocalEndpoint(r.Context(), "/health"),
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st)
	})

	var lc net.ListenConfig
	ctrlLn, err := lc.Listen(sigCtx, "tcp", fmt.Sprintf(":%d", controlPort))
	if err != nil {
		return fmt.Errorf("listen control server on :%d: %w", controlPort, err)
	}

	ctrlSrv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	ctrlDone := make(chan struct{})
	go func() {
		defer close(ctrlDone)
		if serveErr := ctrlSrv.Serve(ctrlLn); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Log.Error("control http server error: %v", serveErr)
		}
	}()
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		if shutErr := ctrlSrv.Shutdown(shutCtx); shutErr != nil {
			_ = ctrlSrv.Close()
		}
		<-ctrlDone
	}()

	connCtx, connCancel := context.WithTimeout(sigCtx, 30*time.Second)
	connector, err := cdc.NewConnectorWithConfigFile(connCtx, configPath, rt.onMessage)
	connCancel()
	if err != nil {
		return fmt.Errorf("create connector: %w", err)
	}
	defer connector.Close()

	connector.SetEventHandler(rt)
	return connector.Start(sigCtx)
}
