package cdc

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/Trendyol/go-mongo-cdc/metric"
	"github.com/Trendyol/go-mongo-cdc/models"
	"github.com/Trendyol/go-mongo-cdc/mongo/connection"
	"github.com/Trendyol/go-mongo-cdc/stream"
	"golang.org/x/sync/errgroup"
)

type Connector interface {
	Start(ctx context.Context) error
	Close()
	Commit()
	CommitBootstrap(partitionID int)
	SetEventHandler(handler models.EventHandler)
	MetricsAddr() string
}

type connector struct {
	stream             stream.PartitionStream
	prometheusRegistry metric.Registry
	mongoClient        connection.Client
	metricInstance     metric.Metric
	cancelCh           chan os.Signal
	startDone          chan struct{}
	workerID           string
	cfg                config.Config

	startCancel context.CancelFunc
	once        sync.Once
	mu          sync.Mutex
	started     bool
	closed      bool
}

func NewConnectorWithConfigFile(
	ctx context.Context,
	configFilePath string,
	listenerFunc stream.ListenerFunc,
) (Connector, error) {
	cfg, err := config.ReadConfigFile(configFilePath)
	if err != nil {
		return nil, err
	}

	return NewConnectorWithContext(ctx, cfg, listenerFunc)
}

func NewConnector(cfg config.Config, listenerFunc stream.ListenerFunc) (Connector, error) {
	return NewConnectorWithContext(context.Background(), cfg, listenerFunc)
}

func NewConnectorWithContext(
	ctx context.Context,
	cfg config.Config,
	listenerFunc stream.ListenerFunc,
) (Connector, error) {
	if listenerFunc == nil {
		return nil, errors.New("listener function is required")
	}

	cfg.SetDefault()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config validation: %w", err)
	}

	if err := logger.InitDefaultLoggerIfUnset(cfg.Logger.LogLevel); err != nil {
		return nil, fmt.Errorf("initialize logger: %w", err)
	}
	cfg.Print()

	mongoClient, err := connection.NewMongoClient(ctx, cfg.MongoDB)
	if err != nil {
		return nil, err
	}

	m := metric.NewMetric(cfg.MongoDB.Connection.Database, cfg.MongoDB.Connection.Collection)
	workerID := generateWorkerID()
	partitionStream := stream.NewPartitionStream(mongoClient, cfg, m, listenerFunc, workerID)
	prometheusRegistry := metric.NewRegistry(m)

	return &connector{
		mongoClient:        mongoClient,
		stream:             partitionStream,
		prometheusRegistry: prometheusRegistry,
		metricInstance:     m,
		workerID:           workerID,
		cancelCh:           make(chan os.Signal, 1),
		cfg:                cfg,
	}, nil
}

func (c *connector) Start(ctx context.Context) error {
	logger.Log.Info("Starting MongoDB change stream connector - workerId: %s", c.workerID)

	runCtx, cancel := context.WithCancel(ctx)
	startDone := make(chan struct{})

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		cancel()
		return errors.New("connector is already closed")
	}
	if c.started {
		c.mu.Unlock()
		cancel()
		return errors.New("connector has already been started")
	}
	c.started = true
	c.startCancel = cancel
	c.startDone = startDone
	c.mu.Unlock()

	defer close(startDone)
	defer cancel()

	if c.cfg.Checkpoint.Type == config.CheckpointTypeAuto {
		signal.Notify(c.cancelCh, syscall.SIGTERM, syscall.SIGINT)
		defer signal.Stop(c.cancelCh)
	}

	g, gCtx := errgroup.WithContext(runCtx)

	g.Go(func() error {
		if err := c.stream.Start(gCtx); err != nil {
			if !errors.Is(err, context.Canceled) {
				logger.Log.Error("Partition stream exited with error: %v", err)
			}
			return err
		}
		return nil
	})

	g.Go(func() error {
		if err := c.prometheusRegistry.StartMetricsServer(gCtx, c.cfg.Metric); err != nil {
			logger.Log.Warn("Metrics server stopped (port %d): %v - continuing without metrics", c.cfg.Metric.Port, err)
			<-gCtx.Done()
		}
		return nil
	})

	if c.cfg.Checkpoint.Type == config.CheckpointTypeAuto {
		g.Go(func() error {
			select {
			case sig := <-c.cancelCh:
				logger.Log.Debug("Shutdown signal received: %v, cancelling context...", sig)
				cancel()
				return context.Canceled
			case <-gCtx.Done():
				return gCtx.Err()
			}
		})
	}

	waitErr := g.Wait()
	if waitErr != nil && !errors.Is(waitErr, context.Canceled) {
		logger.Log.Error("Connector shutting down due to an error: %v", waitErr)
	} else {
		logger.Log.Info("Connector shutting down gracefully")
		waitErr = nil
	}

	if c.cfg.Checkpoint.Type == config.CheckpointTypeAuto {
		c.closeOnce()
	}
	return waitErr
}

func (c *connector) Close() {
	c.mu.Lock()
	c.closed = true
	cancel := c.startCancel
	startDone := c.startDone
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	if startDone != nil {
		waitBudget := max(10*time.Second, c.cfg.GracefulShutdownTimeout+10*time.Second)
		timer := time.NewTimer(waitBudget)
		select {
		case <-startDone:
			timer.Stop()
		case <-timer.C:
			logger.Log.Warn("Timed out waiting for Start() to exit during Close()")
		}
	}

	c.closeOnce()
}

func (c *connector) closeOnce() {
	c.once.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()

		logger.Log.Info("Closing connections")

		if c.cfg.Checkpoint.Type == config.CheckpointTypeAuto {
			signal.Stop(c.cancelCh)
		}

		streamTimeout := max(30*time.Second, c.cfg.GracefulShutdownTimeout+20*time.Second)
		stopCtx, stopCancel := context.WithTimeout(context.Background(), streamTimeout)
		defer stopCancel()

		if err := c.stream.Stop(stopCtx); err != nil {
			logger.Log.Error("Failed to stop stream: %v", err)
		}

		logger.Log.Info("Closing mongo client")
		discCtx, discCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer discCancel()
		if err := c.mongoClient.Close(discCtx); err != nil {
			logger.Log.Error("Failed to close mongo client: %v", err)
		}

		logger.Log.Info("Closed connections")
	})
}

func generateWorkerID() string {
	hostname, _ := os.Hostname()
	return fmt.Sprintf("%s-%d-%d", hostname, os.Getpid(), time.Now().UnixNano())
}

func (c *connector) Commit() {
	c.stream.Commit()
}

func (c *connector) CommitBootstrap(partitionID int) {
	c.stream.CommitBootstrap(partitionID)
}

func (c *connector) SetEventHandler(handler models.EventHandler) {
	c.stream.SetEventHandler(handler)
}

func (c *connector) MetricsAddr() string {
	return c.prometheusRegistry.Addr()
}
