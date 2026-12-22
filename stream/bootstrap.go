package stream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Trendyol/go-mongo-cdc/checkpoint"
	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/internal/backoff"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/Trendyol/go-mongo-cdc/mongo/connection"
	"github.com/Trendyol/go-mongo-cdc/mongo/message"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

const (
	fieldID = "_id"

	defaultMinBootstrapSampleSize = 256
	defaultSampleMultiplier       = 32
	rangeBarrierPollInterval      = 250 * time.Millisecond
)

type bootstrapProcessState struct {
	pendingCheckpointID    any
	pendingCheckpointSeq   uint64
	pendingCheckpointCount int
	totalProcessedCount    int
	pendingCheckpointMutex sync.Mutex
	bootstrapCompleted     bool
}

type bootstrapRange struct {
	lower    bson.RawValue
	upper    bson.RawValue
	hasLower bool
	hasUpper bool
	empty    bool
}

func (ps *partitionStream) executeFullBootstrapFlow(
	worker *streamWorker,
	existingStartOpTime *bson.Timestamp,
	initialBootstrapLastID any,
	onProgress func(),
) error {
	opTime, err := ps.runBootstrapPhase(worker, existingStartOpTime, initialBootstrapLastID)
	if err != nil {
		return err
	}

	logger.Log.Info("Bootstrap completed, transitioning to change stream for partition %d", worker.partitionID)

	return ps.startAndManageChangeStream(worker, nil, opTime, onProgress)
}

// runBootstrapPhase scopes the bootstrap_active gauge strictly to the snapshot phase (never
// leaking into the long-lived change stream) and preserves the initial pre-scan clusterTime
// across bootstrap retries/restarts so concurrent writes are never skipped.
func (ps *partitionStream) runBootstrapPhase(
	worker *streamWorker,
	existingStartOpTime *bson.Timestamp,
	initialBootstrapLastID any,
) (*bson.Timestamp, error) {
	plan, err := ps.ensureRangeBootstrapPlan(worker.ctx, existingStartOpTime, initialBootstrapLastID)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare bootstrap plan for partition %d: %w", worker.partitionID, err)
	}

	opTime, err := ps.resolveBootstrapOpTime(worker.ctx, worker.partitionID, plan, existingStartOpTime)
	if err != nil {
		return nil, err
	}

	if plan != nil {
		return ps.executeRangeBootstrapPartition(worker, plan, initialBootstrapLastID, opTime)
	}

	if err := ps.acquireBootstrapSlot(worker.ctx); err != nil {
		return nil, err
	}
	defer ps.releaseBootstrapSlot()

	ps.metric.IncBootstrapActive()
	defer ps.metric.DecBootstrapActive()

	if err := ps.runBootstrapWithRetries(worker, initialBootstrapLastID, nil, opTime); err != nil {
		return nil, fmt.Errorf("bootstrap failed after retries for partition %d: %w", worker.partitionID, err)
	}

	return opTime, nil
}

func (ps *partitionStream) resolveBootstrapOpTime(
	ctx context.Context,
	partitionID int,
	plan *checkpoint.BootstrapPlan,
	existingStartOpTime *bson.Timestamp,
) (*bson.Timestamp, error) {
	var opTime *bson.Timestamp
	switch {
	case existingStartOpTime != nil:
		opTime = existingStartOpTime
	case plan != nil && plan.StartClusterTime != (bson.Timestamp{}):
		ct := plan.StartClusterTime
		opTime = &ct
	default:
		fetched, err := ps.fetchCurrentDbOperationTimeWithRetry(ctx, 3)
		if err != nil {
			return nil, err
		}
		opTime = fetched
	}

	if opTime != nil && existingStartOpTime == nil {
		saveCtx, cancel := context.WithTimeout(ctx, ps.cfg.Checkpoint.TokenSaveTimeout)
		saveErr := ps.checkpointManager.SaveBootstrapClusterTime(saveCtx, partitionID, *opTime)
		cancel()
		if saveErr != nil {
			return nil, fmt.Errorf("failed to persist initial bootstrap cluster time for partition %d: %w",
				partitionID, saveErr)
		}
	}

	return opTime, nil
}

func (ps *partitionStream) executeRangeBootstrapPartition(
	worker *streamWorker,
	plan *checkpoint.BootstrapPlan,
	initialBootstrapLastID any,
	opTime *bson.Timestamp,
) (*bson.Timestamp, error) {
	r := resolveBootstrapRange(worker.partitionID, plan.Boundaries)
	if r.empty {
		logger.Log.Info("Skipping empty bootstrap range partition %d (boundaries: %d)", worker.partitionID, len(plan.Boundaries))
		if err := ps.finalizeBootstrapAndClearCheckpoint(worker, &bootstrapProcessState{}); err != nil {
			return nil, err
		}
		if err := ps.markRangeBootstrapPartitionCompleted(worker.ctx, worker.partitionID); err != nil {
			return nil, err
		}
		return opTime, nil
	}

	if err := ps.acquireBootstrapSlot(worker.ctx); err != nil {
		return nil, err
	}
	defer ps.releaseBootstrapSlot()

	ps.metric.IncBootstrapActive()
	defer ps.metric.DecBootstrapActive()

	if err := ps.runBootstrapWithRetries(worker, initialBootstrapLastID, &r, opTime); err != nil {
		return nil, fmt.Errorf("range bootstrap failed after retries for partition %d: %w", worker.partitionID, err)
	}

	if err := ps.markRangeBootstrapPartitionCompleted(worker.ctx, worker.partitionID); err != nil {
		return nil, err
	}

	return opTime, nil
}

func (ps *partitionStream) acquireBootstrapSlot(ctx context.Context) error {
	if ps.bootstrapSem == nil {
		return nil
	}
	select {
	case ps.bootstrapSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (ps *partitionStream) releaseBootstrapSlot() {
	if ps.bootstrapSem == nil {
		return
	}
	<-ps.bootstrapSem
}

func (ps *partitionStream) ensureRangeBootstrapPlan(
	ctx context.Context,
	existingStartOpTime *bson.Timestamp,
	initialBootstrapLastID any,
) (*checkpoint.BootstrapPlan, error) {
	if ps.cfg.Bootstrap.Strategy != config.BootstrapStrategyRange || ps.cfg.Partition.TotalPartition <= 1 {
		return nil, nil
	}

	ps.bootstrapPlanMu.Lock()
	defer ps.bootstrapPlanMu.Unlock()

	if ps.bootstrapPlan != nil {
		if ps.bootstrapPlan.Completed || ps.bootstrapPlan.Strategy != config.BootstrapStrategyRange {
			return nil, nil
		}
		return ps.bootstrapPlan, nil
	}

	planCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	existing, err := ps.checkpointManager.GetBootstrapPlan(planCtx)
	cancel()
	if err != nil {
		return nil, err
	}
	if existing != nil {
		ps.bootstrapPlan = existing
		if existing.Completed {
			ps.markLocalRangeBarrierCompletedLocked()
			return nil, nil
		}
		if existing.Strategy != config.BootstrapStrategyRange {
			return nil, nil
		}
		return existing, nil
	}

	// Preserve compatibility with in-progress pre-plan hash bootstraps or upgraded streaming groups.
	if existingStartOpTime != nil || initialBootstrapLastID != nil {
		return nil, nil
	}
	activeCtx, activeCancel := context.WithTimeout(ctx, 30*time.Second)
	hasActive, activeErr := ps.checkpointManager.HasActiveStreamCheckpoints(activeCtx)
	activeCancel()
	if activeErr != nil {
		return nil, activeErr
	}
	if hasActive {
		markCtx, markCancel := context.WithTimeout(ctx, ps.cfg.Checkpoint.TokenSaveTimeout)
		_ = ps.checkpointManager.EnsureBootstrapPlanCompleted(markCtx)
		markCancel()
		ps.markLocalRangeBarrierCompletedLocked()
		return nil, nil
	}

	return ps.createSharedRangeBootstrapPlan(ctx)
}

func (ps *partitionStream) createSharedRangeBootstrapPlan(ctx context.Context) (*checkpoint.BootstrapPlan, error) {
	boundaries, err := ps.sampleBootstrapBoundaries(ctx)
	if err != nil {
		return nil, fmt.Errorf("sample bootstrap boundaries: %w", err)
	}

	opTime, err := ps.fetchCurrentDbOperationTimeWithRetry(ctx, 3)
	if err != nil {
		return nil, fmt.Errorf("fetch global bootstrap operationTime: %w", err)
	}

	plan := checkpoint.BootstrapPlan{
		Strategy:         config.BootstrapStrategyRange,
		StartClusterTime: *opTime,
		Boundaries:       boundaries,
		CreatedAt:        time.Now(),
	}

	createCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	created, err := ps.checkpointManager.CreateBootstrapPlan(createCtx, plan)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("create shared bootstrap plan: %w", err)
	}

	ps.bootstrapPlan = created
	if created.Completed {
		ps.markLocalRangeBarrierCompletedLocked()
		return nil, nil
	}
	if created.Strategy != config.BootstrapStrategyRange {
		return nil, nil
	}

	logger.Log.Info(
		"Initialized range bootstrap plan - partitions: %d, boundaries: %d, startClusterTime: %v",
		ps.cfg.Partition.TotalPartition,
		len(created.Boundaries),
		created.StartClusterTime,
	)
	return created, nil
}

func (ps *partitionStream) sampleBootstrapBoundaries(ctx context.Context) ([]bson.RawValue, error) {
	sampleSize := ps.cfg.Bootstrap.SampleSize
	if sampleSize <= 0 {
		sampleSize = max(ps.cfg.Partition.TotalPartition*defaultSampleMultiplier, defaultMinBootstrapSampleSize)
	}

	pipeline := mongo.Pipeline{
		{{Key: "$sample", Value: bson.D{{Key: "size", Value: sampleSize}}}},
		{{Key: "$project", Value: bson.D{{Key: fieldID, Value: 1}}}},
		{{Key: "$group", Value: bson.D{{Key: fieldID, Value: "$_id"}}}},
		{{Key: "$sort", Value: bson.D{{Key: fieldID, Value: 1}}}},
	}

	cursor, err := ps.collection.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = cursor.Close(closeCtx)
		closeCancel()
	}()

	var sampled []bson.RawValue
	for cursor.Next(ctx) {
		var row struct {
			ID bson.RawValue `bson:"_id"`
		}
		if err := cursor.Decode(&row); err != nil {
			return nil, fmt.Errorf("decode sampled _id: %w", err)
		}
		if row.ID.Type == 0 {
			continue
		}
		valCopy := bson.RawValue{
			Type:  row.ID.Type,
			Value: bytes.Clone(row.ID.Value),
		}
		if n := len(sampled); n > 0 && sampled[n-1].Type == valCopy.Type && bytes.Equal(sampled[n-1].Value, valCopy.Value) {
			continue
		}
		sampled = append(sampled, valCopy)
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}

	return selectRangeBoundaries(sampled, ps.cfg.Partition.TotalPartition), nil
}

func selectRangeBoundaries(sortedUniqueIDs []bson.RawValue, totalPartition int) []bson.RawValue {
	if totalPartition <= 1 || len(sortedUniqueIDs) < 2 {
		return nil
	}
	numSplits := min(totalPartition-1, len(sortedUniqueIDs)-1)
	boundaries := make([]bson.RawValue, 0, numSplits)
	total := len(sortedUniqueIDs)
	for i := 1; i <= numSplits; i++ {
		idx := (i * total) / (numSplits + 1)
		boundaries = append(boundaries, sortedUniqueIDs[idx])
	}
	return boundaries
}

func resolveBootstrapRange(partitionID int, boundaries []bson.RawValue) bootstrapRange {
	n := len(boundaries)
	if n == 0 {
		if partitionID == 0 {
			return bootstrapRange{}
		}
		return bootstrapRange{empty: true}
	}
	switch {
	case partitionID == 0:
		return bootstrapRange{upper: boundaries[0], hasUpper: true}
	case partitionID < n:
		return bootstrapRange{
			lower:    boundaries[partitionID-1],
			upper:    boundaries[partitionID],
			hasLower: true,
			hasUpper: true,
		}
	case partitionID == n:
		return bootstrapRange{lower: boundaries[n-1], hasLower: true}
	default:
		return bootstrapRange{empty: true}
	}
}

func createRangeBootstrapFilter(r bootstrapRange, bootstrapLastID any) bson.D {
	idCond := make(bson.D, 0, 2)
	switch {
	case bootstrapLastID != nil:
		idCond = append(idCond, bson.E{Key: "$gt", Value: bootstrapLastID})
	case r.hasLower:
		idCond = append(idCond, bson.E{Key: "$gte", Value: r.lower})
	}
	if r.hasUpper {
		idCond = append(idCond, bson.E{Key: "$lt", Value: r.upper})
	}
	if len(idCond) == 0 {
		return bson.D{}
	}
	return bson.D{{Key: fieldID, Value: idCond}}
}

func (ps *partitionStream) markRangeBootstrapPartitionCompleted(ctx context.Context, partitionID int) error {
	markCtx, cancel := context.WithTimeout(ctx, ps.cfg.Checkpoint.TokenSaveTimeout)
	allCompleted, err := ps.checkpointManager.MarkBootstrapPartitionCompleted(markCtx, partitionID, ps.cfg.Partition.TotalPartition)
	cancel()
	if err != nil {
		return fmt.Errorf("mark range bootstrap partition %d completed: %w", partitionID, err)
	}
	if allCompleted {
		ps.markLocalRangeBarrierCompleted()
	}
	return nil
}

func (ps *partitionStream) markLocalRangeBarrierCompleted() {
	ps.bootstrapPlanMu.Lock()
	ps.markLocalRangeBarrierCompletedLocked()
	ps.bootstrapPlanMu.Unlock()
}

// markLocalRangeBarrierCompletedLocked requires ps.bootstrapPlanMu to be held by the caller.
func (ps *partitionStream) markLocalRangeBarrierCompletedLocked() {
	if ps.bootstrapPlan != nil {
		ps.bootstrapPlan.Completed = true
	}

	ps.rangeBarrierMu.Lock()
	if !ps.rangeBarrierDone {
		ps.rangeBarrierDone = true
		if ps.rangeBarrierCh != nil {
			close(ps.rangeBarrierCh)
		}
	}
	ps.rangeBarrierMu.Unlock()
}

func (ps *partitionStream) isRangeBarrierCompleted() bool {
	ps.rangeBarrierMu.Lock()
	defer ps.rangeBarrierMu.Unlock()
	return ps.rangeBarrierDone
}

func (ps *partitionStream) rangeBarrierNotifyCh() <-chan struct{} {
	ps.rangeBarrierMu.Lock()
	defer ps.rangeBarrierMu.Unlock()
	if ps.rangeBarrierCh == nil {
		ps.rangeBarrierCh = make(chan struct{})
		if ps.rangeBarrierDone {
			close(ps.rangeBarrierCh)
		}
	}
	return ps.rangeBarrierCh
}

// waitForRangeBootstrapBarrierIfNeeded ensures all range-bootstrapped partitions complete before
// any hash-partitioned change stream begins emitting live events, preventing stale snapshot records
// from arriving after newer change stream events for the same document.
func (ps *partitionStream) waitForRangeBootstrapBarrierIfNeeded(ctx context.Context, partitionID int) error {
	if ps.cfg.Bootstrap.Strategy != config.BootstrapStrategyRange || ps.cfg.Partition.TotalPartition <= 1 {
		return nil
	}
	if ps.isRangeBarrierCompleted() {
		return nil
	}

	plan, err := ps.fetchBootstrapPlanWithTimeout(ctx)
	if err != nil {
		return err
	}
	if plan == nil || plan.Strategy != config.BootstrapStrategyRange {
		return nil
	}
	if plan.Completed {
		ps.markLocalRangeBarrierCompleted()
		return nil
	}

	// Idempotently ensure this partition is recorded (closes crash window after ClearBootstrapProgress).
	allDone, err := ps.checkpointManager.MarkBootstrapPartitionCompleted(ctx, partitionID, ps.cfg.Partition.TotalPartition)
	if err != nil {
		return err
	}
	if allDone {
		ps.markLocalRangeBarrierCompleted()
		return nil
	}

	logger.Log.Info("Partition %d waiting for remaining range bootstrap partitions to complete", partitionID)
	return ps.pollRangeBootstrapBarrier(ctx)
}

func (ps *partitionStream) fetchBootstrapPlanWithTimeout(ctx context.Context) (*checkpoint.BootstrapPlan, error) {
	opCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	return ps.checkpointManager.GetBootstrapPlan(opCtx)
}

func (ps *partitionStream) pollRangeBootstrapBarrier(ctx context.Context) error {
	ticker := time.NewTicker(rangeBarrierPollInterval)
	defer ticker.Stop()

	notifyCh := ps.rangeBarrierNotifyCh()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-notifyCh:
			return nil
		case <-ticker.C:
			if ps.isRangeBarrierCompleted() {
				return nil
			}
			plan, err := ps.fetchBootstrapPlanWithTimeout(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				logger.Log.Warn("Failed to poll range bootstrap barrier state: %v", err)
				continue
			}
			if plan == nil || plan.Completed || len(plan.CompletedPartitions) >= ps.cfg.Partition.TotalPartition {
				if plan != nil && !plan.Completed {
					markCtx, markCancel := context.WithTimeout(ctx, ps.cfg.Checkpoint.TokenSaveTimeout)
					_ = ps.checkpointManager.MarkBootstrapPlanCompleted(markCtx)
					markCancel()
				}
				ps.markLocalRangeBarrierCompleted()
				return nil
			}
		}
	}
}

func (ps *partitionStream) getBootstrapProgressWithRetry(ctx context.Context, partitionID, maxRetries int) (any, error) {
	cfg := backoff.DefaultConfig
	cfg.MaxRetries = maxRetries
	b := backoff.New(cfg)

	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		bootstrapLastID, err := ps.checkpointManager.GetBootstrapProgress(opCtx, partitionID)
		cancel()

		if err == nil {
			return bootstrapLastID, nil
		}

		lastErr = err
		attempts := b.Attempts()
		logger.Log.Warn("Failed to get bootstrap progress, attempt %d/%d - partitionId: %d, error: %v",
			attempts+1, maxRetries, partitionID, err)

		if sleepErr := b.Sleep(ctx); sleepErr != nil {
			if errors.Is(sleepErr, backoff.ErrMaxRetriesExceeded) {
				return nil, fmt.Errorf("failed to get bootstrap progress after %d attempts for partition %d: %w",
					attempts, partitionID, lastErr)
			}
			return nil, sleepErr
		}
	}
}

func (ps *partitionStream) runBootstrapWithRetries(
	worker *streamWorker,
	initialBootstrapLastID any,
	scanRange *bootstrapRange,
	startOpTime *bson.Timestamp,
) error {
	b := backoff.New(backoff.SlowConfig)

	for {
		if err := worker.ctx.Err(); err != nil {
			return err
		}

		attempts := b.Attempts()
		logger.Log.Debug("Bootstrap attempt %d/%d for partition %d", attempts+1, b.Config.MaxRetries, worker.partitionID)

		var err error
		if attempts == 0 {
			err = ps.bootstrapPartitionWithLastID(worker, initialBootstrapLastID, scanRange, startOpTime)
		} else {
			err = ps.bootstrapPartitionWithRange(worker, scanRange, startOpTime)
		}
		if err == nil {
			logger.Log.Info("Bootstrap successful for partition %d after %d attempt(s)", worker.partitionID, attempts+1)
			return nil
		}

		if errors.Is(err, context.Canceled) || worker.ctx.Err() != nil {
			logger.Log.Debug("Bootstrap cancelled for partition %d", worker.partitionID)
			return err
		}

		logger.Log.Warn("Bootstrap attempt %d/%d failed for partition %d: %v",
			attempts+1, b.Config.MaxRetries, worker.partitionID, err)

		if sleepErr := b.Sleep(worker.ctx); sleepErr != nil {
			if errors.Is(sleepErr, backoff.ErrMaxRetriesExceeded) {
				return fmt.Errorf("bootstrap failed after %d attempts for partition %d: %w",
					attempts+1, worker.partitionID, err)
			}
			return sleepErr
		}
	}
}

func (ps *partitionStream) bootstrapPartition(worker *streamWorker) error {
	return ps.bootstrapPartitionWithRange(worker, nil, nil)
}

func (ps *partitionStream) bootstrapPartitionWithRange(
	worker *streamWorker,
	scanRange *bootstrapRange,
	startOpTime *bson.Timestamp,
) error {
	logger.Log.Debug("Starting bootstrap for partition %d", worker.partitionID)

	bootstrapLastID, err := ps.getBootstrapProgressWithRetry(worker.ctx, worker.partitionID, 3)
	if err != nil {
		logger.Log.Error("Bootstrap progress error - partitionId: %d, err: %v", worker.partitionID, err)
		return fmt.Errorf("failed to load bootstrap state for partition %d: %w", worker.partitionID, err)
	}

	return ps.bootstrapPartitionWithLastID(worker, bootstrapLastID, scanRange, startOpTime)
}

func (ps *partitionStream) bootstrapPartitionWithLastID(
	worker *streamWorker,
	bootstrapLastID any,
	scanRange *bootstrapRange,
	startOpTime *bson.Timestamp,
) error {
	logger.Log.Debug("Starting bootstrap for partition %d", worker.partitionID)

	var filter bson.D
	if scanRange != nil {
		filter = createRangeBootstrapFilter(*scanRange, bootstrapLastID)
		if bootstrapLastID == nil {
			logger.Log.Info("Starting fresh range bootstrap - partitionId: %d", worker.partitionID)
		} else {
			logger.Log.Info("Resuming range bootstrap - partitionId: %d, lastId: %v", worker.partitionID, bootstrapLastID)
		}
	} else {
		filter = ps.createBootstrapFilter(worker.partitionID, bootstrapLastID)
	}

	return ps.runBootstrapCursor(worker, filter, startOpTime)
}

func (ps *partitionStream) openCausalBootstrapContext(
	ctx context.Context,
	opTime *bson.Timestamp,
) (context.Context, func(), error) {
	if ps.streamReadPref == nil || ps.streamReadPref.Mode() == readpref.PrimaryMode || opTime == nil {
		return ctx, func() {}, nil
	}
	mc, ok := ps.client.(*connection.MongoClient)
	if !ok || mc == nil || mc.GetClient() == nil {
		return ctx, func() {}, nil
	}

	sess, err := mc.GetClient().StartSession(options.Session().SetCausalConsistency(true))
	if err != nil {
		return nil, nil, fmt.Errorf("start causal bootstrap session: %w", err)
	}
	if err := sess.AdvanceOperationTime(opTime); err != nil {
		sess.EndSession(context.Background())
		return nil, nil, fmt.Errorf("advance causal bootstrap session operation time: %w", err)
	}
	return mongo.NewSessionContext(ctx, sess), func() {
		sess.EndSession(context.Background())
	}, nil
}

func (ps *partitionStream) runBootstrapCursor(
	worker *streamWorker,
	filter bson.D,
	startOpTime *bson.Timestamp,
) error {
	queryCtx, endSession, err := ps.openCausalBootstrapContext(worker.ctx, startOpTime)
	if err != nil {
		return err
	}
	defer endSession()

	cursor, err := ps.queryDocumentsForBootstrap(queryCtx, filter)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = cursor.Close(closeCtx)
		closeCancel()
	}()

	return ps.iterateAndProcessBootstrapCursor(queryCtx, worker, cursor)
}

func (ps *partitionStream) createBootstrapFilter(partitionID int, bootstrapLastID any) bson.D {
	filter := ps.buildBootstrapPartitionFilter(partitionID)
	if bootstrapLastID == nil {
		logger.Log.Info("Starting fresh bootstrap - partitionId: %d", partitionID)
		return filter
	}

	filter = append(filter, bson.E{Key: fieldID, Value: bson.M{"$gt": bootstrapLastID}})
	logger.Log.Info("Resuming bootstrap - partitionId: %d, lastId: %v", partitionID, bootstrapLastID)
	return filter
}

func (ps *partitionStream) queryDocumentsForBootstrap(
	ctx context.Context,
	filter bson.D,
) (connection.Cursor, error) {
	opts := options.Find().
		SetSort(bson.D{{Key: fieldID, Value: 1}}).
		SetHint(bson.D{{Key: fieldID, Value: 1}}).
		SetBatchSize(ps.cfg.Checkpoint.BootstrapQueryBatchSize).
		SetNoCursorTimeout(true)

	return ps.collection.Find(ctx, filter, opts)
}

func (ps *partitionStream) iterateAndProcessBootstrapCursor(
	queryCtx context.Context,
	worker *streamWorker,
	cursor connection.Cursor,
) error {
	processState := &bootstrapProcessState{}

	worker.bootstrapStateMutex.Lock()
	worker.bootstrapState = processState
	worker.bootstrapStateMutex.Unlock()

	defer func() {
		worker.bootstrapStateMutex.Lock()
		worker.bootstrapState = nil
		worker.bootstrapStateMutex.Unlock()
	}()

	if ps.cfg.Checkpoint.Type == config.CheckpointTypeAuto {
		bootstrapCtx, bootstrapCancel := context.WithCancel(worker.ctx)
		bootstrapTicker := time.NewTicker(ps.cfg.Checkpoint.BootstrapSaveInterval)
		var periodicWG sync.WaitGroup
		periodicWG.Add(1)
		go func() {
			defer periodicWG.Done()
			ps.startPeriodicBootstrapCommit(bootstrapCtx, worker, processState, bootstrapTicker)
		}()
		defer func() {
			bootstrapCancel()
			bootstrapTicker.Stop()
			periodicWG.Wait()
			ps.saveFinalBootstrapProgressOnInterruption(worker, processState)
		}()
	}

	batchDelay := ps.cfg.Bootstrap.BatchDelay
	batchSize := max(int(ps.cfg.Checkpoint.BootstrapQueryBatchSize), 1)
	docsInBatch := 0

	for {
		if batchDelay > 0 && docsInBatch >= batchSize {
			docsInBatch = 0
			if err := sleepWithContext(worker.ctx, batchDelay); err != nil {
				return err
			}
		}
		if !cursor.Next(queryCtx) {
			break
		}
		if err := ps.dispatchBootstrapDocumentToListener(worker, cursor, processState); err != nil {
			return err
		}
		if batchDelay > 0 {
			docsInBatch++
		}
	}

	if err := cursor.Err(); err != nil {
		return err
	}

	return ps.finalizeBootstrapAndClearCheckpoint(worker, processState)
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (ps *partitionStream) dispatchBootstrapDocumentToListener(
	worker *streamWorker,
	cursor connection.Cursor,
	state *bootstrapProcessState,
) error {
	var document bson.M
	if err := cursor.Decode(&document); err != nil {
		logger.Log.Error("Error decoding bootstrap document - partitionId: %d, error: %v", worker.partitionID, err)
		return fmt.Errorf("decode bootstrap document: %w", err)
	}

	now := time.Now()
	syntheticEvent := ps.createInsertEventFromDocument(document, now)

	if err := ps.processBootstrapEvent(worker, syntheticEvent, state, now); err != nil {
		if errors.Is(err, context.Canceled) || worker.ctx.Err() != nil {
			logger.Log.Debug("Bootstrap event skipped due to shutdown - documentId: %v", syntheticEvent.DocumentKey.ID)
		} else {
			logger.Log.Error("Error processing bootstrap event - documentId: %v, error: %v", syntheticEvent.DocumentKey.ID, err)
		}
		return err
	}

	return nil
}

func (ps *partitionStream) processBootstrapEvent(
	worker *streamWorker,
	event message.ChangeEvent,
	state *bootstrapProcessState,
	now time.Time,
) error {
	if err := ps.ensureWorkerActive(worker); err != nil {
		return err
	}
	defer worker.inFlightEvents.Done()

	msg, err := message.NewMessage(event)
	if err != nil {
		return err
	}

	ps.updateMetrics(msg.OperationType)
	ps.metric.SetLastEventTime(now)
	msg.IsBootstrap = true

	worker.pendingBootstrapMutex.Lock()
	worker.nextBootstrapSeq++
	seq := worker.nextBootstrapSeq
	worker.pendingBootstrapMutex.Unlock()

	listenerCtx := &ListenerContext{
		Context:     worker.ctx,
		Message:     msg,
		PartitionID: worker.partitionID,
		IsBootstrap: true,
		Ack:         ps.createBootstrapAck(worker, seq, event, state),
	}

	return ps.executeListener(listenerCtx)
}

func (ps *partitionStream) createInsertEventFromDocument(document bson.M, now time.Time) message.ChangeEvent {
	return message.ChangeEvent{
		OperationType: string(message.OperationInsert),
		DocumentKey: message.DocumentKey{
			ID: document[fieldID],
		},
		FullDocument: document,
		Namespace: message.Namespace{
			Database:   ps.cfg.MongoDB.Connection.Database,
			Collection: ps.cfg.MongoDB.Connection.Collection,
		},
		ClusterTime: timestampFromTime(now),
	}
}

func (ps *partitionStream) finalizeBootstrapAndClearCheckpoint(worker *streamWorker, state *bootstrapProcessState) error {
	state.pendingCheckpointMutex.Lock()
	totalProcessed := state.totalProcessedCount
	state.bootstrapCompleted = true
	state.pendingCheckpointID = nil
	state.pendingCheckpointCount = 0
	state.pendingCheckpointMutex.Unlock()

	worker.pendingBootstrapMutex.Lock()
	worker.pendingBootstrapCheckpointID = nil
	worker.pendingBootstrapCheckpointCount = 0
	worker.pendingBootstrapMutex.Unlock()

	logger.Log.Debug("Bootstrap completed - partitionId: %d, totalProcessed: %d", worker.partitionID, totalProcessed)

	worker.saveMutex.Lock()
	defer worker.saveMutex.Unlock()

	clearCtx, cancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
	defer cancel()
	if err := ps.checkpointManager.ClearBootstrapProgress(clearCtx, worker.partitionID); err != nil {
		logger.Log.Error("Failed to clear bootstrap progress - partitionId: %d, error: %v", worker.partitionID, err)
		return err
	}

	logger.Log.Debug("Bootstrap progress cleared successfully - partitionId: %d", worker.partitionID)
	return nil
}
