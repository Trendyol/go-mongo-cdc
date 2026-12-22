package stream

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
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

// ErrOplogHistoryLost indicates that a change stream resume position is no longer valid in the oplog
// and a cluster-wide chunked re-snapshot is required.
var ErrOplogHistoryLost = errors.New("oplog history lost, re-snapshot required")

const (
	mongoErrCodeInvalidResumeToken      = 260
	mongoErrCodeChangeStreamFatalError  = 280
	mongoErrCodeChangeStreamHistoryLost = 286

	cmdHello    = "hello"
	cmdIsMaster = "isMaster"

	maxIdleProbeInterval = 5 * time.Second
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
	activeWorker           *streamWorker
	activeBootstrapChunks  map[int]*bootstrapChunkWorker
	listener               ListenerFunc
	eventHandler           models.EventHandler
	cancel                 context.CancelFunc
	reconcileCancel        context.CancelFunc
	reconcileCh            chan struct{}
	workerID               string
	cfg                    config.Config
	desiredTopo            partition.Topology
	bootstrapGen           atomic.Uint64
	stopped                atomic.Bool
	wg                     sync.WaitGroup
	reconcileWG            sync.WaitGroup
	ctxMu                  sync.Mutex
	workerMu               sync.RWMutex
	bootstrapChunksMu      sync.RWMutex
	reconcileStateMu       sync.Mutex
	eventHandlerMutex      sync.RWMutex
	hasDesiredTopo         bool
}

type streamWorker struct {
	lastEventTime               time.Time
	ctx                         context.Context
	cancel                      context.CancelFunc
	doneCh                      chan struct{}
	topology                    partition.Topology
	initialResumeToken          []byte
	initialStartOpTime          *bson.Timestamp
	pendingCommitToken          []byte
	lastAckedToken              []byte
	inFlightEvents              sync.WaitGroup
	lastClusterTime             bson.Timestamp
	lastCommittedClusterTime    bson.Timestamp
	pendingCommitClusterTime    bson.Timestamp
	nextEventSeq                uint64
	lastAckedSeq                uint64
	pendingCommitSeq            uint64
	ackedEventCount             int
	partitionID                 int
	totalPartitions             int
	stoppingMutex               sync.RWMutex
	tokenMutex                  sync.RWMutex
	commitMutex                 sync.Mutex
	saveMutex                   sync.Mutex
	hasLastClusterTime          bool
	hasLastCommittedClusterTime bool
	hasPendingCommitClusterTime bool
	stopping                    bool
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
		collection = database.CollectionWithOptions(
			cfg.MongoDB.Connection.Collection,
			options.Collection().SetReadPreference(streamReadPref).SetReadConcern(readconcern.Majority()),
		)
	} else {
		collection = database.CollectionWithReadPref(cfg.MongoDB.Connection.Collection, readpref.Primary())
	}
	changeStreamCollection := database.CollectionWithReadPref(cfg.MongoDB.Connection.Collection, streamReadPref)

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
		database:               database,
		workerID:               workerID,
		partitionManager:       partitionManager,
		checkpointManager:      checkpointManager,
		activeBootstrapChunks:  make(map[int]*bootstrapChunkWorker),
		reconcileCh:            make(chan struct{}, 1),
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
		return fmt.Errorf("failed to initialize membership manager: %w", err)
	}

	if ps.cfg.Partition.StartupDelay > 0 {
		logger.Log.Debug("Waiting startupDelay=%v before starting", ps.cfg.Partition.StartupDelay)
		if err := sleepWithContext(runCtx, ps.cfg.Partition.StartupDelay); err != nil {
			return err
		}
	}

	ps.partitionManager.SetHealthCallback(ps.metric.SetReady)
	ps.metric.SetReady(true)

	// Run collaborative chunked range bootstrap if the consumer group has not finished initial snapshot.
	if err := ps.runChunkedBootstrap(runCtx); err != nil {
		ps.metric.SetReady(false)
		return err
	}

	ps.partitionManager.SetTopologyChangedCallback(ps.onTopologyChanged)
	ps.partitionManager.SetFenceCallback(ps.onFence)

	ps.reconcileWG.Add(1)
	go ps.reconcileLoop(runCtx)

	initialTopo, err := ps.partitionManager.CurrentTopology(runCtx)
	if err != nil {
		ps.metric.SetReady(false)
		return fmt.Errorf("failed to obtain initial membership topology: %w", err)
	}
	ps.onTopologyChanged(initialTopo)

	ps.partitionManager.StartMonitor()

	<-runCtx.Done()
	ps.metric.SetReady(false)
	logger.Log.Debug("Partition stream Start() context cancelled")
	return runCtx.Err()
}

func (ps *partitionStream) ensureReplicaSetOrSharded(ctx context.Context) error {
	var resp bson.M
	primaryOpts := options.RunCmd().SetReadPreference(readpref.Primary())
	if err := ps.database.RunCommand(ctx, bson.D{{Key: cmdHello, Value: 1}}, primaryOpts).Decode(&resp); err != nil {
		if fallbackErr := ps.database.RunCommand(ctx, bson.D{{Key: cmdIsMaster, Value: 1}}, primaryOpts).Decode(&resp); fallbackErr != nil {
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

func (ps *partitionStream) onTopologyChanged(topo partition.Topology) {
	if !topo.IsValid() {
		return
	}
	ps.reconcileStateMu.Lock()
	if ps.stopped.Load() {
		ps.reconcileStateMu.Unlock()
		return
	}
	ps.desiredTopo = topo
	ps.hasDesiredTopo = true
	if ps.reconcileCancel != nil {
		ps.reconcileCancel()
	}
	ps.reconcileStateMu.Unlock()

	select {
	case ps.reconcileCh <- struct{}{}:
	default:
	}
}

func (ps *partitionStream) onFence() {
	logger.Log.Warn("Membership fence triggered; stopping local Change Stream immediately")
	ps.reconcileStateMu.Lock()
	if ps.reconcileCancel != nil {
		ps.reconcileCancel()
	}
	ps.hasDesiredTopo = false
	ps.desiredTopo = partition.Topology{}
	ps.reconcileStateMu.Unlock()

	_ = ps.stopAndFlushActiveWorker()
}

func (ps *partitionStream) reconcileLoop(runCtx context.Context) {
	defer ps.reconcileWG.Done()

	for {
		select {
		case <-runCtx.Done():
			return
		case <-ps.reconcileCh:
		}

		for {
			if runCtx.Err() != nil {
				return
			}

			ps.reconcileStateMu.Lock()
			if !ps.hasDesiredTopo || ps.stopped.Load() {
				ps.reconcileStateMu.Unlock()
				break
			}
			target := ps.desiredTopo
			stepCtx, stepCancel := context.WithCancel(runCtx)
			ps.reconcileCancel = stepCancel
			ps.reconcileStateMu.Unlock()

			done := ps.reconcileToTopology(stepCtx, target)
			stepCancel()

			ps.reconcileStateMu.Lock()
			ps.reconcileCancel = nil
			superseded := ps.hasDesiredTopo && !ps.desiredTopo.Equal(target)
			if done && !superseded {
				ps.hasDesiredTopo = false
			}
			more := ps.hasDesiredTopo && !ps.stopped.Load()
			ps.reconcileStateMu.Unlock()

			if !more {
				break
			}
			if !done && !superseded {
				if err := sleepWithContext(runCtx, 500*time.Millisecond); err != nil {
					return
				}
			}
		}
	}
}

func (ps *partitionStream) reconcileToTopology(ctx context.Context, target partition.Topology) bool {
	ps.workerMu.RLock()
	cur := ps.activeWorker
	ps.workerMu.RUnlock()
	if cur != nil && cur.topology.Equal(target) {
		return true
	}

	// Phase 1: Stop & drain any prior-epoch stream and capture its latest committed clusterTime.
	mySafeTime := ps.stopAndFlushActiveWorker()

	// Phase 2: Publish release and wait for every peer in target.Epoch to release before starting new streams.
	if err := ps.partitionManager.MarkReleased(ctx, target.Epoch, mySafeTime); err != nil {
		if ctx.Err() == nil {
			logger.Log.Error("Failed to mark released for epoch %d: %v", target.Epoch, err)
		}
		return false
	}

	allReleased, topoChanged, err := ps.partitionManager.WaitAllReleased(ctx, target)
	if err != nil {
		if ctx.Err() == nil {
			logger.Log.Error("Failed waiting for release barrier on epoch %d: %v", target.Epoch, err)
		}
		return false
	}
	if topoChanged || !allReleased {
		logger.Log.Debug("Release barrier preempted by newer topology (old epoch: %d)", target.Epoch)
		if latest, lErr := ps.partitionManager.CurrentTopology(ctx); lErr == nil && latest.IsValid() && !latest.Equal(target) {
			ps.onTopologyChanged(latest)
		}
		return false
	}

	// If a peer triggered a cluster-wide re-snapshot after oplog history loss, finish it before streaming.
	if err := ps.runChunkedBootstrap(ctx); err != nil {
		if ctx.Err() == nil {
			logger.Log.Error("Bootstrap check before epoch %d failed: %v", target.Epoch, err)
		}
		return false
	}

	// Phase 3: Compute safe global handoff clusterTime and atomically advance StreamState to target.Epoch.
	resumeToken, startOpTime, staleEpoch, err := ps.resolveEpochStartPosition(ctx, target)
	if err != nil {
		if ctx.Err() == nil {
			logger.Log.Error("Failed to resolve start position for epoch %d: %v", target.Epoch, err)
		}
		return false
	}
	if staleEpoch {
		return false
	}

	// Phase 4: Start the single Change Stream worker for (target.MemberIndex, target.TotalMembers).
	ps.startActiveWorker(target, resumeToken, startOpTime)
	return true
}

func (ps *partitionStream) resolveEpochStartPosition(
	ctx context.Context,
	target partition.Topology,
) (resumeToken []byte, startOpTime *bson.Timestamp, staleEpoch bool, err error) {
	state, err := ps.checkpointManager.GetStreamState(ctx)
	if err != nil {
		return nil, nil, false, err
	}

	if state == nil {
		handoff, hErr := ps.initialHandoffClusterTime(ctx)
		if hErr != nil {
			return nil, nil, false, hErr
		}
		state, err = ps.checkpointManager.InitStreamState(ctx, handoff)
		if err != nil {
			return nil, nil, false, err
		}
	}

	if state.Epoch == target.Epoch {
		return ps.loadCurrentEpochStart(ctx, state, target)
	}

	var slots []checkpoint.SlotCheckpoint
	if state.Epoch != 0 && state.TotalMembers > 0 {
		slots, err = ps.checkpointManager.ListEpochSlotCheckpoints(ctx, state.Epoch)
		if err != nil {
			return nil, nil, false, err
		}
	}

	handoff := checkpoint.ComputeSafeHandoffTime(state, slots)
	newState, won, err := ps.checkpointManager.AdvanceStreamEpoch(
		ctx, state.Epoch, target.Epoch, target.TotalMembers, handoff,
	)
	if err != nil {
		return nil, nil, false, err
	}
	if !won {
		if newState == nil || newState.Epoch != target.Epoch {
			return nil, nil, true, nil
		}
		return ps.loadCurrentEpochStart(ctx, newState, target)
	}

	ct := newState.HandoffClusterTime
	logger.Log.Info(
		"Advanced stream epoch %d -> %d (members: %d, handoffClusterTime: %v)",
		state.Epoch, target.Epoch, target.TotalMembers, ct,
	)
	return nil, &ct, false, nil
}

func (ps *partitionStream) loadCurrentEpochStart(
	ctx context.Context,
	state *checkpoint.StreamState,
	target partition.Topology,
) (resumeToken []byte, startOpTime *bson.Timestamp, staleEpoch bool, err error) {
	slot, err := ps.checkpointManager.GetSlotCheckpoint(ctx, target.MemberIndex)
	if err != nil {
		return nil, nil, false, err
	}
	if slot != nil && slot.Epoch == target.Epoch {
		var ct *bson.Timestamp
		if slot.LastClusterTime != (bson.Timestamp{}) {
			t := slot.LastClusterTime
			ct = &t
		} else if state.HandoffClusterTime != (bson.Timestamp{}) {
			t := state.HandoffClusterTime
			ct = &t
		}
		if len(slot.ResumeToken) > 0 {
			return slot.ResumeToken, ct, false, nil
		}
		return nil, ct, false, nil
	}

	ct := state.HandoffClusterTime
	return nil, &ct, false, nil
}

func (ps *partitionStream) initialHandoffClusterTime(ctx context.Context) (bson.Timestamp, error) {
	plan, err := ps.checkpointManager.GetBootstrapPlan(ctx)
	if err != nil {
		return bson.Timestamp{}, err
	}
	if plan != nil && plan.StartClusterTime != (bson.Timestamp{}) {
		return plan.StartClusterTime, nil
	}
	opTime, err := ps.fetchMajorityOperationTimeWithRetry(ctx, 3)
	if err != nil {
		return bson.Timestamp{}, err
	}
	if opTime != nil {
		return *opTime, nil
	}
	return currentTimestampFallback(), nil
}

func (ps *partitionStream) startActiveWorker(
	target partition.Topology,
	resumeToken []byte,
	startOpTime *bson.Timestamp,
) {
	ps.ctxMu.Lock()
	parentCtx := ps.ctx
	ps.ctxMu.Unlock()
	if parentCtx == nil {
		parentCtx = context.Background()
	}

	eventHandler := ps.getEventHandler()
	eventHandler.BeforePartitionStart(target.MemberIndex)

	ps.workerMu.Lock()
	if ps.stopped.Load() {
		ps.workerMu.Unlock()
		return
	}
	workerCtx, workerCancel := context.WithCancel(parentCtx)
	worker := &streamWorker{
		topology:           target,
		partitionID:        target.MemberIndex,
		totalPartitions:    target.TotalMembers,
		initialResumeToken: resumeToken,
		initialStartOpTime: startOpTime,
		lastEventTime:      time.Now(),
		ctx:                workerCtx,
		cancel:             workerCancel,
		doneCh:             make(chan struct{}),
	}
	if startOpTime != nil && *startOpTime != (bson.Timestamp{}) {
		worker.lastClusterTime = *startOpTime
		worker.hasLastClusterTime = true
		worker.lastCommittedClusterTime = *startOpTime
		worker.hasLastCommittedClusterTime = true
	}
	ps.activeWorker = worker
	ps.workerMu.Unlock()

	ps.metric.IncPartitionAcquireTotal()
	ps.metric.SetActivePartitionCount(1)
	ps.metric.IncPartitionRebalanceTotal()

	ps.wg.Add(1)
	go ps.manageStreamWorkerLifecycle(worker)

	eventHandler.AfterPartitionStart(target.MemberIndex)
	logger.Log.Info(
		"Started Change Stream slot %d/%d (epoch: %d)",
		target.MemberIndex, target.TotalMembers, target.Epoch,
	)
}

func (ps *partitionStream) stopAndFlushActiveWorker() bson.Timestamp {
	ps.workerMu.Lock()
	worker := ps.activeWorker
	ps.activeWorker = nil
	ps.workerMu.Unlock()

	if worker == nil {
		return bson.Timestamp{}
	}

	eventHandler := ps.getEventHandler()
	eventHandler.BeforePartitionStop(worker.partitionID)

	worker.stoppingMutex.Lock()
	worker.stopping = true
	worker.stoppingMutex.Unlock()
	worker.cancel()

	ps.drainSingleWorker(worker)
	eventHandler.AfterPartitionStop(worker.partitionID)

	if ps.cfg.Checkpoint.Type == config.CheckpointTypeAuto {
		ps.commitWorkerChangeStream(worker)
	}

	ps.metric.IncPartitionReleaseTotal()
	ps.metric.SetActivePartitionCount(0)

	worker.tokenMutex.RLock()
	committed := worker.lastCommittedClusterTime
	worker.tokenMutex.RUnlock()
	return committed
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
		logger.Log.Warn("Timed out (%v) waiting for in-flight events for slot %d", timeout, worker.partitionID)
	}

	if worker.doneCh == nil {
		return
	}

	doneTimer := time.NewTimer(timeout)
	select {
	case <-worker.doneCh:
		doneTimer.Stop()
	case <-doneTimer.C:
		logger.Log.Warn("Timed out (%v) waiting for slot %d worker goroutine to exit", timeout, worker.partitionID)
	}
}

func (ps *partitionStream) resetWorkerInMemoryState(worker *streamWorker) {
	worker.saveMutex.Lock()
	defer worker.saveMutex.Unlock()

	worker.tokenMutex.Lock()
	worker.lastAckedToken = nil
	worker.lastClusterTime = bson.Timestamp{}
	worker.hasLastClusterTime = false
	worker.lastCommittedClusterTime = bson.Timestamp{}
	worker.hasLastCommittedClusterTime = false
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
}

func (ps *partitionStream) manageStreamWorkerLifecycle(worker *streamWorker) {
	defer ps.wg.Done()
	defer close(worker.doneCh)

	b := backoff.New(backoff.StreamRetryConfig)

	resumeToken := worker.initialResumeToken
	startOpTime := worker.initialStartOpTime

	for {
		select {
		case <-worker.ctx.Done():
			return
		default:
		}

		err := ps.startAndManageChangeStream(worker, resumeToken, startOpTime, b.Reset)
		if err == nil {
			return
		}
		if errors.Is(err, context.Canceled) || worker.ctx.Err() != nil {
			logger.Log.Debug("Change stream slot %d cancelled", worker.partitionID)
			return
		}

		if errors.Is(err, ErrOplogHistoryLost) {
			logger.Log.Warn("Oplog history lost detected, triggering cluster re-snapshot - slot: %d", worker.partitionID)
			ps.metric.IncResumeTokenExpiredTotal()
			ps.resetWorkerInMemoryState(worker)

			resnapCtx, resnapCancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
			_, trigErr := ps.checkpointManager.TriggerResnapshot(resnapCtx, ps.bootstrapGen.Load())
			resnapCancel()
			if trigErr != nil {
				logger.Log.Error("Failed to trigger cluster resnapshot: %v", trigErr)
				if sleepErr := b.Sleep(worker.ctx); sleepErr != nil {
					return
				}
				continue
			}

			if bootErr := ps.runChunkedBootstrap(worker.ctx); bootErr != nil {
				if worker.ctx.Err() != nil {
					return
				}
				logger.Log.Error("Re-snapshot bootstrap failed: %v", bootErr)
				if sleepErr := b.Sleep(worker.ctx); sleepErr != nil {
					return
				}
				continue
			}

			tok, opTime, stale, resErr := ps.resolveEpochStartPosition(worker.ctx, worker.topology)
			if resErr != nil {
				if sleepErr := b.Sleep(worker.ctx); sleepErr != nil {
					return
				}
				continue
			}
			if stale {
				return
			}
			resumeToken = tok
			startOpTime = opTime
			b.Reset()
			continue
		}

		logger.Log.Error("Change stream error, retrying - slot: %d, error: %v", worker.partitionID, err)
		ps.metric.IncChangeStreamErrorTotal()
		ps.metric.IncChangeStreamRestartTotal()

		// On retry within the same epoch, resume from the latest acked token/clusterTime in memory.
		worker.tokenMutex.RLock()
		if len(worker.lastAckedToken) > 0 {
			resumeToken = append([]byte(nil), worker.lastAckedToken...)
		}
		if worker.hasLastClusterTime {
			ct := worker.lastClusterTime
			startOpTime = &ct
		}
		worker.tokenMutex.RUnlock()

		if sleepErr := b.Sleep(worker.ctx); sleepErr != nil {
			return
		}
	}
}

func (ps *partitionStream) fetchMajorityOperationTime(ctx context.Context) (*bson.Timestamp, error) {
	var resp struct {
		LastWrite struct {
			MajorityOpTime struct {
				TS bson.Timestamp `bson:"ts"`
			} `bson:"majorityOpTime"`
		} `bson:"lastWrite"`
		OperationTime bson.Timestamp `bson:"operationTime"`
		ClusterTime   struct {
			ClusterTime bson.Timestamp `bson:"clusterTime"`
		} `bson:"$clusterTime"`
	}

	primaryOpts := options.RunCmd().SetReadPreference(readpref.Primary())
	if err := ps.database.RunCommand(ctx, bson.D{{Key: cmdHello, Value: 1}}, primaryOpts).Decode(&resp); err != nil {
		if fallbackErr := ps.database.RunCommand(ctx, bson.D{{Key: cmdIsMaster, Value: 1}}, primaryOpts).Decode(&resp); fallbackErr != nil {
			return nil, err
		}
	}

	if resp.LastWrite.MajorityOpTime.TS != (bson.Timestamp{}) {
		ts := resp.LastWrite.MajorityOpTime.TS
		return &ts, nil
	}
	if resp.OperationTime != (bson.Timestamp{}) {
		ts := resp.OperationTime
		return &ts, nil
	}
	if resp.ClusterTime.ClusterTime != (bson.Timestamp{}) {
		ts := resp.ClusterTime.ClusterTime
		return &ts, nil
	}
	return nil, nil
}

func (ps *partitionStream) fetchMajorityOperationTimeWithRetry(ctx context.Context, maxRetries int) (*bson.Timestamp, error) {
	cfg := backoff.DefaultConfig
	cfg.MaxRetries = maxRetries
	b := backoff.New(cfg)

	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		opTime, err := ps.fetchMajorityOperationTime(ctx)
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
		"Failed to get majority operation time after %d attempts, using local time fallback: %v",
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
	pipeline := buildPartitionedChangeStreamPipeline(worker.partitionID, worker.totalPartitions)
	opts := ps.buildChangeStreamOptions(worker.partitionID, resumeToken, startAtOperationTime)

	changeStream, err := ps.changeStreamCollection.Watch(worker.ctx, pipeline, opts)
	if err != nil {
		if isUnrecoverableResumeError(err) && (len(resumeToken) > 0 || startAtOperationTime != nil) {
			logger.Log.Warn("Oplog history lost - resume position no longer valid - slot: %d, error: %v", worker.partitionID, err)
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

	logger.Log.Debug("Change stream listening for slot %d/%d", worker.partitionID, worker.totalPartitions)
	return ps.consumeChangeStreamEvents(worker, changeStream)
}

func (ps *partitionStream) consumeChangeStreamEvents(worker *streamWorker, changeStream connection.ChangeStream) error {
	lastHeartbeatCheck := time.Now()
	lastProbeCheck := time.Now()
	probeInterval := min(ps.cfg.Checkpoint.TokenSaveInterval, maxIdleProbeInterval)
	if probeInterval <= 0 {
		probeInterval = maxIdleProbeInterval
	}
	var pendingProbeTime bson.Timestamp

	for {
		if err := worker.ctx.Err(); err != nil {
			return err
		}

		if changeStream.TryNext(worker.ctx) {
			pendingProbeTime = bson.Timestamp{}
			var event message.ChangeEvent
			if err := changeStream.Decode(&event); err != nil {
				logger.Log.Error("Error decoding change event - slot: %d, error: %v", worker.partitionID, err)
				return fmt.Errorf("decode change event: %w", err)
			}

			currentToken := changeStream.ResumeToken()
			if err := ps.processEvent(worker, event, currentToken); err != nil {
				if errors.Is(err, context.Canceled) || worker.ctx.Err() != nil {
					return worker.ctx.Err()
				}
				logger.Log.Error("Error processing event - slot: %d, op: %s, error: %v",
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

		ps.advanceIdleProbeWatermark(worker, &pendingProbeTime, &lastProbeCheck, probeInterval)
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
		logger.Log.Info("Resuming from token - slot: %d", partitionID)
	} else if startAtOperationTime != nil {
		opts.SetStartAtOperationTime(startAtOperationTime)
		logger.Log.Debug("Starting from operation time - slot: %d, operationTime: %v", partitionID, startAtOperationTime)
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

func buildPartitionedChangeStreamPipeline(memberIndex, totalMembers int) mongo.Pipeline {
	opMatch := bson.D{
		{Key: "$match", Value: bson.D{
			{Key: "operationType", Value: bson.D{
				{Key: "$in", Value: bson.A{"insert", "update", "delete", "replace"}},
			}},
		}},
	}
	if totalMembers <= 1 {
		return mongo.Pipeline{opMatch}
	}
	return mongo.Pipeline{
		opMatch,
		{
			{Key: "$match", Value: bson.D{
				{Key: "$expr", Value: bson.D{
					{Key: "$eq", Value: bson.A{
						bson.D{{Key: "$mod", Value: bson.A{
							bson.D{{Key: "$abs", Value: bson.D{
								{Key: "$toHashedIndexKey", Value: "$documentKey._id"},
							}}},
							totalMembers,
						}}},
						memberIndex,
					}},
				}},
			}},
		},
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

	ps.partitionManager.SetTopologyChangedCallback(nil)
	ps.partitionManager.SetFenceCallback(nil)
	ps.partitionManager.SetHealthCallback(nil)

	ps.stopped.Store(true)
	ps.reconcileStateMu.Lock()
	if ps.reconcileCancel != nil {
		ps.reconcileCancel()
	}
	ps.reconcileStateMu.Unlock()

	ps.partitionManager.StopMonitor()

	ps.ctxMu.Lock()
	cancel := ps.cancel
	ps.ctxMu.Unlock()
	if cancel != nil {
		cancel()
	}

	ps.reconcileWG.Wait()

	// Stop active Change Stream worker, drain in-flight events, and flush final checkpoint BEFORE deregistering.
	_ = ps.stopAndFlushActiveWorker()

	workersDone := make(chan struct{})
	go func() {
		ps.wg.Wait()
		close(workersDone)
	}()

	workersTimer := time.NewTimer(5 * time.Second)
	select {
	case <-workersDone:
		workersTimer.Stop()
	case <-workersTimer.C:
		logger.Log.Warn("Timeout waiting for stream workers to stop")
	case <-ctx.Done():
		workersTimer.Stop()
	}

	if err := ps.partitionManager.Stop(ctx); err != nil {
		logger.Log.Error("Failed to stop membership manager: %v", err)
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
