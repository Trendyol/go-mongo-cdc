package stream

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Trendyol/go-mongo-cdc/checkpoint"
	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/internal/backoff"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/Trendyol/go-mongo-cdc/metric"
	"github.com/Trendyol/go-mongo-cdc/models"
	"github.com/Trendyol/go-mongo-cdc/mongo/connection"
	"github.com/Trendyol/go-mongo-cdc/mongo/message"
	"github.com/Trendyol/go-mongo-cdc/partition"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

// ErrOplogHistoryLost indicates that a change stream resume token is no longer valid in the oplog
// and a full partition re-snapshot is required.
var ErrOplogHistoryLost = errors.New("oplog history lost, re-snapshot required")

const (
	mongoErrCodeInvalidResumeToken      = 260
	mongoErrCodeChangeStreamFatalError  = 280
	mongoErrCodeChangeStreamHistoryLost = 286
)

type PartitionStream interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Commit()
	CommitBootstrap(partitionID int)
	SetEventHandler(handler models.EventHandler)
}

type ListenerFunc func(ctx *ListenerContext) error

type ListenerContext struct {
	Context     context.Context
	Ack         func()
	Message     message.Message
	PartitionID int
	IsBootstrap bool
}

type partitionStream struct {
	checkpointManager      checkpoint.Manager
	database               connection.Database
	metric                 metric.Metric
	ctx                    context.Context
	collection             connection.Collection
	changeStreamCollection connection.Collection
	client                 connection.Client
	partitionManager       partition.Manager
	streamReadPref         *readpref.ReadPref
	bootstrapPlan          *checkpoint.BootstrapPlan
	bootstrapSem           chan struct{}
	rangeBarrierCh         chan struct{}
	activeStreams          map[int]*streamWorker
	listener               ListenerFunc
	eventHandler           models.EventHandler
	cancel                 context.CancelFunc
	workerID               string
	cfg                    config.Config
	wg                     sync.WaitGroup
	reconcileMu            sync.Mutex
	ctxMu                  sync.Mutex
	streamsMutex           sync.RWMutex
	eventHandlerMutex      sync.RWMutex
	bootstrapPlanMu        sync.Mutex
	rangeBarrierMu         sync.Mutex
	rangeBarrierDone       bool
	stopped                bool
}

type streamWorker struct {
	lastEventTime                   time.Time
	pendingBootstrapCheckpointID    any
	ctx                             context.Context
	cancel                          context.CancelFunc
	doneCh                          chan struct{}
	bootstrapState                  *bootstrapProcessState
	pendingCommitToken              []byte
	lastAckedToken                  []byte
	inFlightEvents                  sync.WaitGroup
	lastClusterTime                 bson.Timestamp
	pendingCommitClusterTime        bson.Timestamp
	nextEventSeq                    uint64
	lastAckedSeq                    uint64
	pendingCommitSeq                uint64
	nextBootstrapSeq                uint64
	lastBootstrapAckedSeq           uint64
	ackedEventCount                 int
	partitionID                     int
	pendingBootstrapCheckpointCount int
	stoppingMutex                   sync.RWMutex
	tokenMutex                      sync.RWMutex
	bootstrapStateMutex             sync.RWMutex
	commitMutex                     sync.Mutex
	saveMutex                       sync.Mutex
	pendingBootstrapMutex           sync.Mutex
	hasLastClusterTime              bool
	hasPendingCommitClusterTime     bool
	stopping                        bool
}

type streamStartInfo struct {
	startAtOperationTime *bson.Timestamp
	bootstrapLastID      any
	resumeToken          []byte
	shouldBootstrap      bool
}

func NewPartitionStream(
	client connection.Client,
	cfg config.Config,
	m metric.Metric,
	listener ListenerFunc,
	workerID string,
) PartitionStream {
	database := client.Database(cfg.MongoDB.Connection.Database)
	streamReadPref, err := connection.ResolveReadPreference(cfg.MongoDB.Connection)
	if err != nil {
		logger.Log.Warn("Invalid readPreference %q, falling back to primary: %v", cfg.MongoDB.Connection.ReadPreference, err)
		streamReadPref = readpref.Primary()
	}

	var collection connection.Collection
	if streamReadPref.Mode() != readpref.PrimaryMode {
		// Use majority read concern alongside causal afterClusterTime sessions on non-primary reads
		// so bootstrap snapshots never lag behind the pre-scan clusterTime.
		collection = database.CollectionWithOptions(
			cfg.MongoDB.Connection.Collection,
			options.Collection().SetReadPreference(streamReadPref).SetReadConcern(readconcern.Majority()),
		)
	} else {
		collection = database.CollectionWithReadPref(cfg.MongoDB.Connection.Collection, readpref.Primary())
	}
	changeStreamCollection := database.CollectionWithReadPref(cfg.MongoDB.Connection.Collection, streamReadPref)

	var bootstrapSem chan struct{}
	if cfg.Bootstrap.MaxConcurrency > 0 {
		bootstrapSem = make(chan struct{}, cfg.Bootstrap.MaxConcurrency)
	}

	partitionManager := partition.NewManager(workerID, client, cfg.MongoDB.Connection.Database, cfg.Partition)
	checkpointManager := checkpoint.NewManager(
		client,
		cfg.MongoDB.Connection.Database,
		cfg.MongoDB.Connection.Collection,
		cfg.Partition.ConsumerGroup,
	)

	return &partitionStream{
		client:                 client,
		cfg:                    cfg,
		metric:                 m,
		listener:               listener,
		eventHandler:           models.DefaultEventHandler,
		collection:             collection,
		changeStreamCollection: changeStreamCollection,
		streamReadPref:         streamReadPref,
		bootstrapSem:           bootstrapSem,
		rangeBarrierCh:         make(chan struct{}),
		database:               database,
		workerID:               workerID,
		partitionManager:       partitionManager,
		checkpointManager:      checkpointManager,
		activeStreams:          make(map[int]*streamWorker),
	}
}

func (ps *partitionStream) Start(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	ps.ctxMu.Lock()
	ps.ctx = runCtx
	ps.cancel = cancel
	ps.ctxMu.Unlock()

	if err := ps.ensureReplicaSetOrSharded(runCtx); err != nil {
		return err
	}

	if err := ps.partitionManager.Initialize(runCtx); err != nil {
		return fmt.Errorf("failed to initialize partition manager: %w", err)
	}

	if ps.cfg.Partition.StartupDelay > 0 {
		logger.Log.Debug("Waiting startupDelay=%v before acquiring initial partitions", ps.cfg.Partition.StartupDelay)
		timer := time.NewTimer(ps.cfg.Partition.StartupDelay)
		select {
		case <-runCtx.Done():
			timer.Stop()
			logger.Log.Debug("Event processing cancelled during startup delay")
			return runCtx.Err()
		case <-timer.C:
		}
	}

	ps.partitionManager.SetBeforeReleaseCallback(ps.stopAndFlushPartitions)
	ps.partitionManager.SetPartitionsChangedCallback(ps.reconcilePartitionAssignments)
	ps.partitionManager.SetHealthCallback(ps.metric.SetReady)

	if err := ps.acquireAndStartInitialPartitions(runCtx); err != nil {
		logger.Log.Error("Failed to acquire initial partitions: %v", err)
		return err
	}

	// Start background rebalance monitoring only after StartupDelay, callbacks, and initial acquisition finish.
	ps.partitionManager.StartMonitor()
	ps.metric.SetReady(true)

	<-runCtx.Done()
	ps.metric.SetReady(false)
	logger.Log.Debug("Partition stream Start() context cancelled")
	return runCtx.Err()
}

func (ps *partitionStream) ensureReplicaSetOrSharded(ctx context.Context) error {
	var resp bson.M
	primaryOpts := options.RunCmd().SetReadPreference(readpref.Primary())
	if err := ps.database.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}, primaryOpts).Decode(&resp); err != nil {
		if fallbackErr := ps.database.RunCommand(ctx, bson.D{{Key: "isMaster", Value: 1}}, primaryOpts).Decode(&resp); fallbackErr != nil {
			return err
		}
	}

	if _, ok := resp["setName"]; ok {
		logger.Log.Info("Connected to MongoDB replica set")
		return nil
	}

	if msg, ok := resp["msg"]; ok && msg == "isdbgrid" {
		logger.Log.Info("Connected to MongoDB sharded cluster")
		return nil
	}

	return errors.New(
		"MongoDB is not running as a replica set or sharded cluster; " +
			"change streams require a replica set or sharded cluster",
	)
}

func (ps *partitionStream) acquireAndStartInitialPartitions(ctx context.Context) error {
	partitions, err := ps.partitionManager.AcquirePartitions(ctx)
	if err != nil {
		return err
	}

	ps.reconcilePartitionAssignments(partitions)
	return nil
}

// stopAndFlushPartitions stops workers for partitions about to be surrendered in MongoDB,
// waits for in-flight events and worker goroutines to exit, and flushes final checkpoints (auto mode).
func (ps *partitionStream) stopAndFlushPartitions(partitionsToStop []int) {
	if len(partitionsToStop) == 0 {
		return
	}

	ps.reconcileMu.Lock()
	defer ps.reconcileMu.Unlock()

	eventHandler := ps.getEventHandler()
	for _, partitionID := range partitionsToStop {
		eventHandler.BeforePartitionStop(partitionID)
	}

	workersToStop := ps.stopPartitionWorkers(partitionsToStop)
	ps.drainAndFlushWorkers(workersToStop, eventHandler)
	ps.removeWorkersFromMap(workersToStop)

	if len(workersToStop) > 0 {
		ps.metric.IncPartitionRebalanceTotal()
	}

	ps.streamsMutex.RLock()
	activeCount := len(ps.activeStreams)
	ps.streamsMutex.RUnlock()
	ps.metric.SetActivePartitionCount(activeCount)
}

func (ps *partitionStream) reconcilePartitionAssignments(newPartitions []int) {
	ps.reconcileMu.Lock()
	defer ps.reconcileMu.Unlock()

	eventHandler := ps.getEventHandler()
	partitionsToStop, partitionsToStart := ps.computePartitionDiff(newPartitions)

	for _, partitionID := range partitionsToStop {
		eventHandler.BeforePartitionStop(partitionID)
	}

	workersToStop := ps.stopPartitionWorkers(partitionsToStop)
	ps.drainAndFlushWorkers(workersToStop, eventHandler)
	ps.removeWorkersFromMap(workersToStop)

	for _, partitionID := range partitionsToStart {
		eventHandler.BeforePartitionStart(partitionID)
	}

	startedAny := ps.startNewPartitionWorkers(partitionsToStart)

	for _, partitionID := range partitionsToStart {
		eventHandler.AfterPartitionStart(partitionID)
	}

	if startedAny || len(workersToStop) > 0 {
		ps.metric.IncPartitionRebalanceTotal()
	}

	ps.streamsMutex.RLock()
	activeCount := len(ps.activeStreams)
	ps.streamsMutex.RUnlock()

	ps.metric.SetActivePartitionCount(activeCount)
	logger.Log.Debug("Active partitions updated - count: %d, partitions: %v", activeCount, newPartitions)
}

func (ps *partitionStream) drainAndFlushWorkers(workers []*streamWorker, eventHandler models.EventHandler) {
	if len(workers) == 0 {
		return
	}

	// Drain all surrendered workers concurrently under a single bounded GracefulShutdownTimeout.
	var drainWG sync.WaitGroup
	for _, worker := range workers {
		drainWG.Add(1)
		go func(w *streamWorker) {
			defer drainWG.Done()
			ps.drainSingleWorker(w)
		}(worker)
	}
	drainWG.Wait()

	for _, worker := range workers {
		if eventHandler != nil {
			eventHandler.AfterPartitionStop(worker.partitionID)
		}
		if ps.cfg.Checkpoint.Type == config.CheckpointTypeAuto {
			ps.commitPendingBootstrapFromWorker(worker)
			ps.commitWorkerChangeStream(worker)
		}
	}
}

func (ps *partitionStream) drainSingleWorker(worker *streamWorker) {
	timeout := ps.cfg.GracefulShutdownTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	inFlightDone := make(chan struct{})
	go func() {
		worker.inFlightEvents.Wait()
		close(inFlightDone)
	}()

	timer := time.NewTimer(timeout)
	select {
	case <-inFlightDone:
		timer.Stop()
	case <-timer.C:
		logger.Log.Warn("Timed out (%v) waiting for in-flight events for partition %d", timeout, worker.partitionID)
	}

	if worker.doneCh == nil {
		return
	}

	doneTimer := time.NewTimer(timeout)
	select {
	case <-worker.doneCh:
		doneTimer.Stop()
	case <-doneTimer.C:
		logger.Log.Warn("Timed out (%v) waiting for partition %d worker goroutine to exit", timeout, worker.partitionID)
	}
}

func (ps *partitionStream) computePartitionDiff(newPartitions []int) (partitionsToStop, partitionsToStart []int) {
	ps.streamsMutex.RLock()
	defer ps.streamsMutex.RUnlock()

	for partitionID := range ps.activeStreams {
		if !slices.Contains(newPartitions, partitionID) {
			partitionsToStop = append(partitionsToStop, partitionID)
		}
	}

	for _, partitionID := range newPartitions {
		if _, exists := ps.activeStreams[partitionID]; !exists {
			partitionsToStart = append(partitionsToStart, partitionID)
		}
	}

	return partitionsToStop, partitionsToStart
}

func (ps *partitionStream) stopPartitionWorkers(partitionsToStop []int) []*streamWorker {
	workersToStop := make([]*streamWorker, 0, len(partitionsToStop))
	if len(partitionsToStop) == 0 {
		return workersToStop
	}

	ps.streamsMutex.Lock()
	defer ps.streamsMutex.Unlock()

	for _, partitionID := range partitionsToStop {
		worker, exists := ps.activeStreams[partitionID]
		if !exists {
			continue
		}
		logger.Log.Debug("Stopping stream for partition %d", partitionID)
		worker.stoppingMutex.Lock()
		worker.stopping = true
		worker.stoppingMutex.Unlock()
		worker.cancel()
		workersToStop = append(workersToStop, worker)
		ps.metric.IncPartitionReleaseTotal()
	}

	return workersToStop
}

func (ps *partitionStream) removeWorkersFromMap(workersToStop []*streamWorker) {
	if len(workersToStop) == 0 {
		return
	}

	ps.streamsMutex.Lock()
	defer ps.streamsMutex.Unlock()

	for _, worker := range workersToStop {
		if cur, ok := ps.activeStreams[worker.partitionID]; ok && cur == worker {
			delete(ps.activeStreams, worker.partitionID)
		}
	}
}

func (ps *partitionStream) newStreamWorker(parentCtx context.Context, partitionID int) *streamWorker {
	workerCtx, workerCancel := context.WithCancel(parentCtx)
	return &streamWorker{
		partitionID:   partitionID,
		lastEventTime: time.Now(),
		ctx:           workerCtx,
		cancel:        workerCancel,
		doneCh:        make(chan struct{}),
	}
}

func (ps *partitionStream) startNewPartitionWorkers(partitionsToStart []int) bool {
	if len(partitionsToStart) == 0 {
		return false
	}

	ps.ctxMu.Lock()
	parentCtx := ps.ctx
	ps.ctxMu.Unlock()
	if parentCtx == nil {
		parentCtx = context.Background()
	}

	ps.streamsMutex.Lock()
	defer ps.streamsMutex.Unlock()

	if ps.stopped {
		return false
	}

	startedAny := false
	for _, partitionID := range partitionsToStart {
		if _, exists := ps.activeStreams[partitionID]; exists {
			continue
		}
		logger.Log.Debug("Starting stream for partition %d", partitionID)

		worker := ps.newStreamWorker(parentCtx, partitionID)

		ps.activeStreams[partitionID] = worker
		ps.metric.IncPartitionAcquireTotal()
		startedAny = true

		ps.wg.Add(1)
		go ps.managePartitionWorkerLifecycle(worker)
	}

	return startedAny
}

func (ps *partitionStream) resetWorkerInMemoryState(worker *streamWorker) {
	worker.saveMutex.Lock()
	defer worker.saveMutex.Unlock()

	worker.tokenMutex.Lock()
	worker.lastAckedToken = nil
	worker.lastClusterTime = bson.Timestamp{}
	worker.hasLastClusterTime = false
	worker.ackedEventCount = 0
	worker.nextEventSeq = 0
	worker.lastAckedSeq = 0
	worker.tokenMutex.Unlock()

	worker.commitMutex.Lock()
	worker.pendingCommitToken = nil
	worker.pendingCommitClusterTime = bson.Timestamp{}
	worker.hasPendingCommitClusterTime = false
	worker.pendingCommitSeq = 0
	worker.commitMutex.Unlock()

	worker.pendingBootstrapMutex.Lock()
	worker.pendingBootstrapCheckpointID = nil
	worker.pendingBootstrapCheckpointCount = 0
	worker.nextBootstrapSeq = 0
	worker.lastBootstrapAckedSeq = 0
	worker.pendingBootstrapMutex.Unlock()
}

func (ps *partitionStream) managePartitionWorkerLifecycle(worker *streamWorker) {
	defer ps.wg.Done()
	defer close(worker.doneCh)

	b := backoff.New(backoff.StreamRetryConfig)

	for {
		select {
		case <-worker.ctx.Done():
			return
		default:
		}

		err := ps.startOrResumePartitionStream(worker, b.Reset)
		if err == nil {
			logger.Log.Debug("Partition stream completed normally - partitionId: %d", worker.partitionID)
			return
		}

		if errors.Is(err, context.Canceled) || worker.ctx.Err() != nil {
			logger.Log.Debug("Partition stream cancelled - partitionId: %d", worker.partitionID)
			return
		}

		if errors.Is(err, ErrOplogHistoryLost) {
			logger.Log.Warn("Oplog history lost detected, triggering automatic re-snapshot - partitionId: %d", worker.partitionID)
			ps.metric.IncResumeTokenExpiredTotal()

			// Clear stale in-memory tokens first so concurrent/shutdown flushes cannot resurrect them.
			ps.resetWorkerInMemoryState(worker)

			clearCtx, clearCancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
			clearTokErr := ps.checkpointManager.ClearResumeToken(clearCtx, worker.partitionID)
			clearCancel()
			if clearTokErr != nil {
				logger.Log.Error("Failed to clear resume token during oplog recovery - partitionId: %d, error: %v",
					worker.partitionID, clearTokErr)
			}

			clearCtx2, clearCancel2 := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
			clearBootErr := ps.checkpointManager.ClearBootstrapProgress(clearCtx2, worker.partitionID)
			clearCancel2()
			if clearBootErr != nil {
				logger.Log.Error("Failed to clear bootstrap progress during oplog recovery - partitionId: %d, error: %v",
					worker.partitionID, clearBootErr)
			}

			// Single-partition oplog recovery must re-bootstrap only this worker's hash partition
			// rather than re-entering an initial cluster-wide range bootstrap barrier.
			planCtx, planCancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
			planErr := ps.checkpointManager.EnsureBootstrapPlanCompleted(planCtx)
			planCancel()
			if planErr != nil {
				logger.Log.Error("Failed to mark bootstrap plan completed during oplog recovery - partitionId: %d, error: %v",
					worker.partitionID, planErr)
			} else {
				ps.markLocalRangeBarrierCompleted()
			}

			if clearTokErr != nil || clearBootErr != nil || planErr != nil {
				if sleepErr := b.Sleep(worker.ctx); sleepErr != nil {
					return
				}
				continue
			}

			timer := time.NewTimer(2 * time.Second)
			select {
			case <-timer.C:
			case <-worker.ctx.Done():
				timer.Stop()
				return
			}
			b.Reset()
			continue
		}

		logger.Log.Error("Partition stream error, retrying - partitionId: %d, error: %v", worker.partitionID, err)
		ps.metric.IncChangeStreamErrorTotal()
		ps.metric.IncChangeStreamRestartTotal()

		if sleepErr := b.Sleep(worker.ctx); sleepErr != nil {
			return
		}
	}
}

func (ps *partitionStream) startOrResumePartitionStream(worker *streamWorker, onProgress func()) error {
	if !ps.partitionManager.VerifyPartitionOwnership(worker.ctx, worker.partitionID) {
		logger.Log.Warn("Partition ownership verification failed at start - partitionId: %d", worker.partitionID)
		return fmt.Errorf("partition %d not owned by this worker", worker.partitionID)
	}

	startInfo, err := ps.determineStreamStartState(worker.ctx, worker.partitionID)
	if err != nil {
		return fmt.Errorf("failed to prepare stream start: %w", err)
	}

	if startInfo.shouldBootstrap {
		logger.Log.Info("Starting bootstrap flow for partition %d", worker.partitionID)
		return ps.executeFullBootstrapFlow(worker, startInfo.startAtOperationTime, startInfo.bootstrapLastID, onProgress)
	}

	logger.Log.Info("Starting change stream for partition %d", worker.partitionID)
	return ps.startAndManageChangeStream(worker, startInfo.resumeToken, startInfo.startAtOperationTime, onProgress)
}

func (ps *partitionStream) determineStreamStartState(ctx context.Context, partitionID int) (*streamStartInfo, error) {
	opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	cp, err := ps.checkpointManager.GetCheckpoint(opCtx, partitionID)
	if err != nil {
		logger.Log.Error("Failed to get checkpoint state - partitionId: %d, error: %v", partitionID, err)
		return nil, err
	}

	if cp == nil {
		return &streamStartInfo{shouldBootstrap: true}, nil
	}

	var clusterTime *bson.Timestamp
	if cp.LastClusterTime != (bson.Timestamp{}) {
		ct := cp.LastClusterTime
		clusterTime = &ct
	}

	shouldBootstrap := cp.IsBootstrapping || (len(cp.ResumeToken) == 0 && clusterTime == nil)
	var bootstrapLastID any
	if cp.IsBootstrapping {
		bootstrapLastID = cp.BootstrapLastID
		logger.Log.Info("Found incomplete bootstrap, will continue - partitionId: %d, lastId: %v", partitionID, cp.BootstrapLastID)
	}

	return &streamStartInfo{
		resumeToken:          cp.ResumeToken,
		startAtOperationTime: clusterTime,
		bootstrapLastID:      bootstrapLastID,
		shouldBootstrap:      shouldBootstrap,
	}, nil
}

func (ps *partitionStream) fetchCurrentDbOperationTime(ctx context.Context) (*bson.Timestamp, error) {
	var resp struct {
		OperationTime bson.Timestamp `bson:"operationTime"`
		ClusterTime   struct {
			ClusterTime bson.Timestamp `bson:"clusterTime"`
		} `bson:"$clusterTime"`
	}

	primaryOpts := options.RunCmd().SetReadPreference(readpref.Primary())
	if err := ps.database.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}, primaryOpts).Decode(&resp); err != nil {
		if fallbackErr := ps.database.RunCommand(ctx, bson.D{{Key: "isMaster", Value: 1}}, primaryOpts).Decode(&resp); fallbackErr != nil {
			return nil, err
		}
	}

	if resp.OperationTime != (bson.Timestamp{}) {
		opTime := resp.OperationTime
		return &opTime, nil
	}
	if resp.ClusterTime.ClusterTime != (bson.Timestamp{}) {
		ct := resp.ClusterTime.ClusterTime
		return &ct, nil
	}
	return nil, nil
}

func (ps *partitionStream) fetchCurrentDbOperationTimeWithRetry(ctx context.Context, maxRetries int) (*bson.Timestamp, error) {
	cfg := backoff.DefaultConfig
	cfg.MaxRetries = maxRetries
	b := backoff.New(cfg)

	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		opTime, err := ps.fetchCurrentDbOperationTime(ctx)
		if err == nil && opTime != nil {
			return opTime, nil
		}

		lastErr = err
		if sleepErr := b.Sleep(ctx); sleepErr != nil {
			if errors.Is(sleepErr, backoff.ErrMaxRetriesExceeded) {
				break
			}
			return nil, sleepErr
		}
	}

	logger.Log.Warn(
		"Failed to get operation time from database after %d attempts, using current time fallback: %v",
		b.Attempts(), lastErr,
	)

	fallbackOpTime := currentTimestampFallback()
	return &fallbackOpTime, nil
}

func currentTimestampFallback() bson.Timestamp {
	return timestampFromTime(time.Now())
}

func timestampFromTime(t time.Time) bson.Timestamp {
	sec := t.Unix()
	var ts uint32
	switch {
	case sec < 0:
		ts = 0
	case sec > int64(math.MaxUint32):
		ts = math.MaxUint32
	default:
		ts = uint32(sec)
	}
	return bson.Timestamp{T: ts, I: 1}
}

func (ps *partitionStream) startAndManageChangeStream(
	worker *streamWorker,
	resumeToken []byte,
	startAtOperationTime *bson.Timestamp,
	onProgress func(),
) error {
	if len(resumeToken) == 0 {
		if err := ps.waitForRangeBootstrapBarrierIfNeeded(worker.ctx, worker.partitionID); err != nil {
			return err
		}
	}

	if !ps.partitionManager.VerifyPartitionOwnership(worker.ctx, worker.partitionID) {
		logger.Log.Warn("Partition ownership verification failed before change stream - partitionId: %d", worker.partitionID)
		return fmt.Errorf("partition %d not owned by this worker before change stream", worker.partitionID)
	}

	pipeline := ps.buildPartitionedChangeStreamPipeline(worker.partitionID)
	opts := ps.buildChangeStreamOptions(worker.partitionID, resumeToken, startAtOperationTime)

	changeStream, err := ps.changeStreamCollection.Watch(worker.ctx, pipeline, opts)
	if err != nil {
		if isUnrecoverableResumeError(err) && (len(resumeToken) > 0 || startAtOperationTime != nil) {
			logger.Log.Warn("Oplog history lost - resume position no longer valid - partitionId: %d, error: %v", worker.partitionID, err)
			return ErrOplogHistoryLost
		}
		return err
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = changeStream.Close(closeCtx)
		closeCancel()
	}()

	if onProgress != nil {
		onProgress()
	}

	// Register interruption flush BEFORE helper shutdown so LIFO defer stops periodic commit first.
	if ps.cfg.Checkpoint.Type == config.CheckpointTypeAuto {
		defer ps.saveLatestResumeTokenOnInterruption(worker)

		helpersCtx, helpersCancel := context.WithCancel(worker.ctx)
		commitTicker := time.NewTicker(ps.cfg.Checkpoint.TokenSaveInterval)
		var helpersWG sync.WaitGroup
		helpersWG.Add(1)
		go func() {
			defer helpersWG.Done()
			ps.startPeriodicCommit(helpersCtx, worker, commitTicker)
		}()
		defer func() {
			helpersCancel()
			commitTicker.Stop()
			helpersWG.Wait()
		}()
	}

	logger.Log.Debug("Change stream is now listening for partition %d", worker.partitionID)
	return ps.consumeChangeStreamEvents(worker, changeStream)
}

func (ps *partitionStream) consumeChangeStreamEvents(worker *streamWorker, changeStream connection.ChangeStream) error {
	lastHeartbeatCheck := time.Now()

	for {
		if err := worker.ctx.Err(); err != nil {
			return err
		}

		if changeStream.TryNext(worker.ctx) {
			var event message.ChangeEvent
			if err := changeStream.Decode(&event); err != nil {
				logger.Log.Error("Error decoding change event - partitionId: %d, error: %v", worker.partitionID, err)
				return fmt.Errorf("decode change event: %w", err)
			}

			currentToken := changeStream.ResumeToken()
			if err := ps.processEvent(worker, event, currentToken); err != nil {
				if errors.Is(err, context.Canceled) || worker.ctx.Err() != nil {
					return worker.ctx.Err()
				}
				logger.Log.Error("Error processing event - partitionId: %d, op: %s, error: %v",
					worker.partitionID, event.OperationType, err)
				return err
			}
			continue
		}

		if err := changeStream.Err(); err != nil {
			if isUnrecoverableResumeError(err) {
				return ErrOplogHistoryLost
			}
			return err
		}
		if err := worker.ctx.Err(); err != nil {
			return err
		}
		if changeStream.ID() == 0 {
			return errors.New("change stream closed unexpectedly")
		}

		ps.maybeAdvanceIdleHighwatermark(worker, changeStream, &lastHeartbeatCheck)
	}
}

func (ps *partitionStream) buildChangeStreamOptions(
	partitionID int,
	resumeToken []byte,
	startAtOperationTime *bson.Timestamp,
) *options.ChangeStreamOptionsBuilder {
	maxAwait := ps.cfg.ChangeStream.MaxAwaitTime
	if maxAwait <= 0 {
		maxAwait = config.DefaultChangeStreamMaxAwaitTime
	}
	if ps.cfg.Checkpoint.IdleHeartbeatInterval > 0 && ps.cfg.Checkpoint.IdleHeartbeatInterval < maxAwait {
		maxAwait = ps.cfg.Checkpoint.IdleHeartbeatInterval
	}
	opts := options.ChangeStream().
		SetFullDocument(resolveFullDocumentOption(ps.cfg.ChangeStream.FullDocument)).
		SetMaxAwaitTime(maxAwait)

	if len(resumeToken) > 0 {
		opts.SetResumeAfter(bson.Raw(resumeToken))
		logger.Log.Info("Resuming from token - partitionId: %d", partitionID)
	} else if startAtOperationTime != nil {
		opts.SetStartAtOperationTime(startAtOperationTime)
		logger.Log.Debug("Starting from operation time - partitionId: %d, operationTime: %v", partitionID, startAtOperationTime)
	}

	return opts
}

func resolveFullDocumentOption(mode string) options.FullDocument {
	normalized, ok := config.NormalizeFullDocument(mode)
	if !ok {
		return options.UpdateLookup
	}
	switch normalized {
	case config.FullDocumentDefault:
		return options.Default
	case config.FullDocumentWhenAvailable:
		return options.WhenAvailable
	case config.FullDocumentRequired:
		return options.Required
	default:
		return options.UpdateLookup
	}
}

func (ps *partitionStream) buildPartitionedChangeStreamPipeline(partitionID int) mongo.Pipeline {
	opMatch := bson.D{
		{Key: "$match", Value: bson.D{
			{Key: "operationType", Value: bson.D{
				{Key: "$in", Value: bson.A{"insert", "update", "delete", "replace"}},
			}},
		}},
	}
	if ps.cfg.Partition.TotalPartition <= 1 {
		return mongo.Pipeline{opMatch}
	}
	return mongo.Pipeline{
		opMatch,
		{
			{Key: "$match", Value: bson.D{
				{Key: "$expr", Value: bson.D{
					{Key: "$eq", Value: bson.A{
						bson.D{{Key: "$mod", Value: bson.A{
							ps.buildPartitioningHashExpression("$documentKey._id"),
							ps.cfg.Partition.TotalPartition,
						}}},
						partitionID,
					}},
				}},
			}},
		},
	}
}

func (ps *partitionStream) buildBootstrapPartitionFilter(partitionID int) bson.D {
	if ps.cfg.Partition.TotalPartition <= 1 {
		return bson.D{}
	}
	return bson.D{
		{Key: "$expr", Value: bson.D{
			{Key: "$eq", Value: bson.A{
				bson.D{{Key: "$mod", Value: bson.A{
					ps.buildPartitioningHashExpression("$_id"),
					ps.cfg.Partition.TotalPartition,
				}}},
				partitionID,
			}},
		}},
	}
}

func (ps *partitionStream) buildPartitioningHashExpression(idField string) bson.D {
	return bson.D{
		{Key: "$abs", Value: bson.D{
			{Key: "$toHashedIndexKey", Value: idField},
		}},
	}
}

func isUnrecoverableResumeError(err error) bool {
	if err == nil {
		return false
	}

	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) {
		switch cmdErr.Code {
		case mongoErrCodeInvalidResumeToken, mongoErrCodeChangeStreamFatalError, mongoErrCodeChangeStreamHistoryLost:
			return true
		}
		if cmdErr.HasErrorLabel("NonResumableChangeStreamError") {
			return true
		}
	}

	errorStr := err.Error()
	return strings.Contains(errorStr, "resume token was not found") ||
		strings.Contains(errorStr, "ChangeStreamFatalError") ||
		strings.Contains(errorStr, "ChangeStreamHistoryLost") ||
		strings.Contains(errorStr, "cannot resume stream") ||
		(strings.Contains(errorStr, "resume token") && strings.Contains(errorStr, "invalid"))
}

func (ps *partitionStream) processEvent(worker *streamWorker, event message.ChangeEvent, resumeToken []byte) error {
	if err := ps.ensureWorkerActive(worker); err != nil {
		return err
	}
	defer worker.inFlightEvents.Done()

	msg, err := message.NewMessage(event)
	if err != nil {
		return err
	}

	now := time.Now()
	ps.updateMetrics(msg.OperationType)
	ps.metric.SetLastEventTime(now)

	cdcLatency := max(0, now.Sub(msg.EventTime).Milliseconds())
	ps.metric.SetCDCLatency(cdcLatency)

	worker.tokenMutex.Lock()
	worker.lastEventTime = now
	worker.nextEventSeq++
	seq := worker.nextEventSeq
	worker.tokenMutex.Unlock()

	listenerCtx := &ListenerContext{
		Context:     worker.ctx,
		Message:     msg,
		PartitionID: worker.partitionID,
		IsBootstrap: false,
		Ack:         ps.createChangeStreamAck(worker, seq, event, resumeToken),
	}

	return ps.executeListener(listenerCtx)
}

func (ps *partitionStream) ensureWorkerActive(worker *streamWorker) error {
	worker.stoppingMutex.RLock()
	if worker.stopping {
		worker.stoppingMutex.RUnlock()
		return errors.New("worker is stopping, skipping event")
	}
	worker.inFlightEvents.Add(1)
	worker.stoppingMutex.RUnlock()
	return nil
}

func (ps *partitionStream) executeListener(listenerCtx *ListenerContext) error {
	listenerStart := time.Now()
	listenerErr := ps.listener(listenerCtx)
	listenerDuration := time.Since(listenerStart)

	ps.metric.SetListenerLatency(listenerDuration.Nanoseconds())

	if listenerErr != nil {
		ps.metric.IncListenerErrorTotal()
	}

	return listenerErr
}

func (ps *partitionStream) updateMetrics(opType message.OperationType) {
	switch opType {
	case message.OperationInsert:
		ps.metric.IncInsertTotal()
	case message.OperationUpdate:
		ps.metric.IncUpdateTotal()
	case message.OperationDelete:
		ps.metric.IncDeleteTotal()
	case message.OperationReplace:
		ps.metric.IncReplaceTotal()
	}
}

func (ps *partitionStream) Stop(ctx context.Context) error {
	logger.Log.Info("Stopping partition stream")
	ps.metric.SetReady(false)

	ps.partitionManager.SetBeforeReleaseCallback(nil)
	ps.partitionManager.SetPartitionsChangedCallback(nil)
	ps.partitionManager.SetHealthCallback(nil)

	// Mark stopped and halt rebalance monitor BEFORE waiting on ps.wg so no new worker can call ps.wg.Add(1).
	ps.streamsMutex.Lock()
	ps.stopped = true
	ps.streamsMutex.Unlock()

	ps.partitionManager.StopMonitor()

	ps.ctxMu.Lock()
	cancel := ps.cancel
	ps.ctxMu.Unlock()
	if cancel != nil {
		cancel()
	}

	ps.streamsMutex.Lock()
	workers := make([]*streamWorker, 0, len(ps.activeStreams))
	for partitionID, worker := range ps.activeStreams {
		logger.Log.Debug("Stopping stream worker %d", partitionID)
		worker.stoppingMutex.Lock()
		worker.stopping = true
		worker.stoppingMutex.Unlock()
		worker.cancel()
		workers = append(workers, worker)
	}
	ps.streamsMutex.Unlock()

	timeout := ps.cfg.GracefulShutdownTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	logger.Log.Info("Waiting for in-flight events to complete (timeout: %v)", timeout)

	inFlightDone := make(chan struct{})
	go func() {
		for _, worker := range workers {
			worker.inFlightEvents.Wait()
		}
		close(inFlightDone)
	}()

	inFlightTimer := time.NewTimer(timeout)
	select {
	case <-inFlightDone:
		inFlightTimer.Stop()
		logger.Log.Info("All in-flight events completed successfully")
	case <-inFlightTimer.C:
		logger.Log.Warn("Timeout (%v) waiting for in-flight events - some events may be reprocessed on restart", timeout)
	case <-ctx.Done():
		inFlightTimer.Stop()
		logger.Log.Warn("Context cancelled while waiting for in-flight events")
	}

	workersDone := make(chan struct{})
	go func() {
		ps.wg.Wait()
		close(workersDone)
	}()

	workersTimer := time.NewTimer(5 * time.Second)
	select {
	case <-workersDone:
		workersTimer.Stop()
		logger.Log.Info("All stream workers stopped")
	case <-workersTimer.C:
		logger.Log.Warn("Timeout waiting for stream workers to stop")
	case <-ctx.Done():
		workersTimer.Stop()
		logger.Log.Warn("Context cancelled while waiting for stream workers to stop")
	}

	if ps.cfg.Checkpoint.Type == config.CheckpointTypeAuto {
		for _, worker := range workers {
			ps.commitPendingBootstrapFromWorker(worker)
			ps.commitWorkerChangeStream(worker)
		}
	}
	ps.removeWorkersFromMap(workers)
	ps.metric.SetActivePartitionCount(0)

	if err := ps.partitionManager.Stop(ctx); err != nil {
		logger.Log.Error("Failed to stop partition manager: %v", err)
		return err
	}

	logger.Log.Info("Partition stream stopped successfully")
	return nil
}

func (ps *partitionStream) SetEventHandler(handler models.EventHandler) {
	if handler == nil {
		handler = models.DefaultEventHandler
	}
	ps.eventHandlerMutex.Lock()
	defer ps.eventHandlerMutex.Unlock()
	ps.eventHandler = handler
}

func (ps *partitionStream) getEventHandler() models.EventHandler {
	ps.eventHandlerMutex.RLock()
	defer ps.eventHandlerMutex.RUnlock()
	return ps.eventHandler
}
