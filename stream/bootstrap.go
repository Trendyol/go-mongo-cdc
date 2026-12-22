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
	"golang.org/x/sync/errgroup"
)

const (
	fieldID = "_id"

	defaultMinBootstrapSampleSize = 256
	defaultSampleMultiplier       = 32
	chunkWaitPollInterval         = 250 * time.Millisecond
)

type bootstrapRange struct {
	lower    bson.RawValue
	upper    bson.RawValue
	hasLower bool
	hasUpper bool
	empty    bool
}

type bootstrapChunkWorker struct {
	ctx                    context.Context
	leaseOwner             string
	pendingCheckpointID    any
	generation             uint64
	chunkID                int
	nextSeq                uint64
	pendingCheckpointSeq   uint64
	pendingCheckpointCount int
	totalProcessedCount    int
	inFlightEvents         sync.WaitGroup
	stateMutex             sync.Mutex
	saveMutex              sync.Mutex
	completed              bool
}

// runChunkedBootstrap ensures the consumer group's initial (or resnapshot) _id-range snapshot
// completes collaboratively across all active workers before Change Streams begin.
func (ps *partitionStream) runChunkedBootstrap(ctx context.Context) error {
	plan, err := ps.ensureBootstrapPlan(ctx)
	if err != nil {
		return fmt.Errorf("prepare chunked bootstrap plan: %w", err)
	}
	if plan == nil {
		return nil
	}

	ps.bootstrapGen.Store(plan.Generation)
	if plan.Completed {
		if err := ps.ensureInitialStreamState(ctx, plan.StartClusterTime); err != nil {
			return err
		}
		return nil
	}

	if err := ps.checkpointManager.EnsureBootstrapChunks(ctx, plan.Generation, plan.TotalChunks); err != nil {
		return fmt.Errorf("ensure bootstrap chunks: %w", err)
	}

	workerCount := ps.cfg.Bootstrap.MaxConcurrency
	if workerCount <= 0 {
		workerCount = config.DefaultBootstrapMaxConcurrency
	}
	workerCount = min(workerCount, max(plan.TotalChunks, 1))

	logger.Log.Info(
		"Starting chunked range bootstrap - generation: %d, chunks: %d, workers: %d, startClusterTime: %v",
		plan.Generation, plan.TotalChunks, workerCount, plan.StartClusterTime,
	)

	g, gCtx := errgroup.WithContext(ctx)
	for slot := range workerCount {
		leaseOwner := fmt.Sprintf("%s#b%d", ps.workerID, slot)
		g.Go(func() error {
			return ps.runBootstrapChunkLoop(gCtx, plan, leaseOwner)
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}

	if err := ps.checkpointManager.MarkBootstrapPlanCompleted(ctx, plan.Generation); err != nil {
		return fmt.Errorf("mark bootstrap plan completed: %w", err)
	}
	if err := ps.ensureInitialStreamState(ctx, plan.StartClusterTime); err != nil {
		return err
	}

	logger.Log.Info("Chunked range bootstrap completed - generation: %d, chunks: %d", plan.Generation, plan.TotalChunks)
	return nil
}

func (ps *partitionStream) ensureInitialStreamState(ctx context.Context, startClusterTime bson.Timestamp) error {
	state, err := ps.checkpointManager.GetStreamState(ctx)
	if err != nil {
		return err
	}
	if state != nil {
		return nil
	}
	_, err = ps.checkpointManager.InitStreamState(ctx, startClusterTime)
	return err
}

func (ps *partitionStream) ensureBootstrapPlan(ctx context.Context) (*checkpoint.BootstrapPlan, error) {
	b := backoff.New(backoff.DefaultConfig)

	for {
		plan, err := ps.tryResolveBootstrapPlanOnce(ctx)
		if err == nil && plan != nil {
			return plan, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if sleepErr := b.Sleep(ctx); sleepErr != nil {
			if err != nil {
				return nil, err
			}
			return nil, sleepErr
		}
	}
}

func (ps *partitionStream) tryResolveBootstrapPlanOnce(ctx context.Context) (*checkpoint.BootstrapPlan, error) {
	plan, err := ps.checkpointManager.GetBootstrapPlan(ctx)
	if err != nil {
		return nil, fmt.Errorf("get bootstrap plan: %w", err)
	}
	if plan != nil && (plan.Completed || plan.TotalChunks > 0) {
		return plan, nil
	}

	boundaries, err := ps.sampleBootstrapBoundaries(ctx)
	if err != nil {
		return nil, fmt.Errorf("sample bootstrap boundaries: %w", err)
	}
	opTime, err := ps.fetchMajorityOperationTimeWithRetry(ctx, 3)
	if err != nil {
		return nil, err
	}

	totalChunks := len(boundaries) + 1
	if plan == nil {
		return ps.checkpointManager.CreateBootstrapPlan(ctx, checkpoint.BootstrapPlan{
			Generation:       1,
			StartClusterTime: *opTime,
			Boundaries:       boundaries,
			TotalChunks:      totalChunks,
			CreatedAt:        time.Now(),
		})
	}

	populated, err := ps.checkpointManager.PopulateBootstrapPlan(ctx, checkpoint.BootstrapPlan{
		Generation:       plan.Generation,
		StartClusterTime: *opTime,
		Boundaries:       boundaries,
		TotalChunks:      totalChunks,
	})
	if err != nil {
		return nil, err
	}
	if populated != nil && (populated.Completed || populated.TotalChunks > 0) {
		return populated, nil
	}
	return nil, nil
}

func (ps *partitionStream) runBootstrapChunkLoop(
	ctx context.Context,
	plan *checkpoint.BootstrapPlan,
	leaseOwner string,
) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		staleCutoff := ps.chunkStaleCutoff(ctx)
		chunk, err := ps.checkpointManager.ClaimBootstrapChunk(ctx, plan.Generation, leaseOwner, staleCutoff)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			logger.Log.Warn("Failed to claim bootstrap chunk (owner=%s): %v", leaseOwner, err)
			if sleepErr := sleepWithContext(ctx, chunkWaitPollInterval); sleepErr != nil {
				return sleepErr
			}
			continue
		}

		if chunk != nil {
			if err := ps.executeBootstrapChunkWithRetries(ctx, plan, chunk, leaseOwner); err != nil {
				return err
			}
			continue
		}

		// No claimable chunks left right now; check whether all chunks are complete.
		remaining, countErr := ps.checkpointManager.CountIncompleteBootstrapChunks(ctx, plan.Generation)
		if countErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			logger.Log.Warn("Failed to count incomplete bootstrap chunks: %v", countErr)
		} else if remaining == 0 {
			return nil
		}

		// Also check if another peer already marked the plan completed.
		if curPlan, pErr := ps.checkpointManager.GetBootstrapPlan(ctx); pErr == nil && curPlan != nil && curPlan.Completed {
			return nil
		}

		if sleepErr := sleepWithContext(ctx, chunkWaitPollInterval); sleepErr != nil {
			return sleepErr
		}
	}
}

func (ps *partitionStream) chunkStaleCutoff(ctx context.Context) time.Time {
	timeout := ps.cfg.Partition.WorkerTimeout
	if timeout <= 0 {
		timeout = 90 * time.Second
	}
	var resp struct {
		LocalTime time.Time `bson:"localTime"`
	}
	primaryOpts := options.RunCmd().SetReadPreference(readpref.Primary())
	helloCmd := bson.D{{Key: cmdHello, Value: 1}}
	if err := ps.database.RunCommand(ctx, helloCmd, primaryOpts).Decode(&resp); err == nil && !resp.LocalTime.IsZero() {
		return resp.LocalTime.Add(-timeout)
	}
	return time.Now().Add(-timeout)
}

func (ps *partitionStream) executeBootstrapChunkWithRetries(
	ctx context.Context,
	plan *checkpoint.BootstrapPlan,
	chunk *checkpoint.BootstrapChunk,
	leaseOwner string,
) error {
	ps.metric.IncBootstrapActive()
	defer ps.metric.DecBootstrapActive()

	b := backoff.New(backoff.SlowConfig)
	lastID := chunk.LastID

	for {
		if err := ctx.Err(); err != nil {
			ps.releaseBootstrapChunkBestEffort(plan.Generation, chunk.ChunkID, leaseOwner)
			return err
		}

		err := ps.scanBootstrapChunk(ctx, plan, chunk.ChunkID, leaseOwner, lastID)
		if err == nil {
			return nil
		}

		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			ps.releaseBootstrapChunkBestEffort(plan.Generation, chunk.ChunkID, leaseOwner)
			return err
		}

		logger.Log.Warn(
			"Bootstrap chunk %d attempt %d/%d failed: %v",
			chunk.ChunkID, b.Attempts()+1, b.Config.MaxRetries, err,
		)

		if sleepErr := b.Sleep(ctx); sleepErr != nil {
			ps.releaseBootstrapChunkBestEffort(plan.Generation, chunk.ChunkID, leaseOwner)
			if errors.Is(sleepErr, backoff.ErrMaxRetriesExceeded) {
				return fmt.Errorf("bootstrap chunk %d failed after retries: %w", chunk.ChunkID, err)
			}
			return sleepErr
		}
	}
}

func (ps *partitionStream) releaseBootstrapChunkBestEffort(generation uint64, chunkID int, leaseOwner string) {
	relCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = ps.checkpointManager.ReleaseBootstrapChunk(relCtx, generation, chunkID, leaseOwner)
}

func (ps *partitionStream) scanBootstrapChunk(
	ctx context.Context,
	plan *checkpoint.BootstrapPlan,
	chunkID int,
	leaseOwner string,
	resumeLastID any,
) error {
	r := resolveBootstrapRange(chunkID, plan.Boundaries)
	if r.empty {
		return ps.checkpointManager.CompleteBootstrapChunk(ctx, plan.Generation, chunkID, leaseOwner)
	}

	filter := createRangeBootstrapFilter(r, resumeLastID)
	startOpTime := plan.StartClusterTime

	queryCtx, endSession, err := ps.openCausalBootstrapContext(ctx, &startOpTime)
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

	chunkWorker := &bootstrapChunkWorker{
		ctx:        ctx,
		generation: plan.Generation,
		chunkID:    chunkID,
		leaseOwner: leaseOwner,
	}

	ps.bootstrapChunksMu.Lock()
	ps.activeBootstrapChunks[chunkID] = chunkWorker
	ps.bootstrapChunksMu.Unlock()
	defer func() {
		ps.bootstrapChunksMu.Lock()
		if cur, ok := ps.activeBootstrapChunks[chunkID]; ok && cur == chunkWorker {
			delete(ps.activeBootstrapChunks, chunkID)
		}
		ps.bootstrapChunksMu.Unlock()
	}()

	helperCtx, helperCancel := context.WithCancel(ctx)
	var helperWG sync.WaitGroup

	// Keep chunk lease alive for long-running scans.
	hbInterval := ps.cfg.Partition.HeartbeatInterval
	if hbInterval <= 0 {
		hbInterval = 10 * time.Second
	}
	helperWG.Add(1)
	go func() {
		defer helperWG.Done()
		ps.runBootstrapLeaseRenewer(helperCtx, plan.Generation, chunkID, leaseOwner, hbInterval)
	}()

	if ps.cfg.Checkpoint.Type == config.CheckpointTypeAuto {
		saveInterval := ps.cfg.Checkpoint.BootstrapSaveInterval
		if saveInterval <= 0 {
			saveInterval = 10 * time.Second
		}
		helperWG.Add(1)
		go func() {
			defer helperWG.Done()
			ps.runPeriodicBootstrapChunkCommit(helperCtx, chunkWorker, saveInterval)
		}()
	}

	defer func() {
		helperCancel()
		helperWG.Wait()
		if ps.cfg.Checkpoint.Type == config.CheckpointTypeAuto {
			ps.saveBootstrapChunkOnInterruption(chunkWorker)
		}
	}()

	return ps.iterateBootstrapChunkCursor(queryCtx, chunkWorker, cursor)
}

func (ps *partitionStream) iterateBootstrapChunkCursor(
	queryCtx context.Context,
	chunkWorker *bootstrapChunkWorker,
	cursor connection.Cursor,
) error {
	batchDelay := ps.cfg.Bootstrap.BatchDelay
	batchSize := max(int(ps.cfg.Checkpoint.BootstrapQueryBatchSize), 1)
	docsInBatch := 0

	for {
		if batchDelay > 0 && docsInBatch >= batchSize {
			docsInBatch = 0
			if err := sleepWithContext(chunkWorker.ctx, batchDelay); err != nil {
				return err
			}
		}
		if !cursor.Next(queryCtx) {
			break
		}
		if err := ps.dispatchBootstrapChunkDocument(chunkWorker, cursor); err != nil {
			return err
		}
		if batchDelay > 0 {
			docsInBatch++
		}
	}

	if err := cursor.Err(); err != nil {
		return err
	}

	return ps.finalizeBootstrapChunk(chunkWorker)
}

func (ps *partitionStream) dispatchBootstrapChunkDocument(
	chunkWorker *bootstrapChunkWorker,
	cursor connection.Cursor,
) error {
	var document bson.M
	if err := cursor.Decode(&document); err != nil {
		logger.Log.Error("Error decoding bootstrap document - chunkId: %d, error: %v", chunkWorker.chunkID, err)
		return fmt.Errorf("decode bootstrap document: %w", err)
	}

	now := time.Now()
	syntheticEvent := ps.createInsertEventFromDocument(document, now)
	return ps.processBootstrapEvent(chunkWorker, syntheticEvent, now)
}

func (ps *partitionStream) processBootstrapEvent(
	chunkWorker *bootstrapChunkWorker,
	event message.ChangeEvent,
	now time.Time,
) error {
	if err := chunkWorker.ctx.Err(); err != nil {
		return err
	}

	chunkWorker.inFlightEvents.Add(1)
	defer chunkWorker.inFlightEvents.Done()

	msg, err := message.NewMessage(event)
	if err != nil {
		return err
	}

	ps.updateMetrics(msg.OperationType)
	ps.metric.SetLastEventTime(now)
	msg.IsBootstrap = true

	chunkWorker.stateMutex.Lock()
	chunkWorker.nextSeq++
	seq := chunkWorker.nextSeq
	chunkWorker.stateMutex.Unlock()

	listenerCtx := &ListenerContext{
		Context:     chunkWorker.ctx,
		Message:     msg,
		PartitionID: chunkWorker.chunkID,
		IsBootstrap: true,
		Ack:         ps.createBootstrapChunkAck(chunkWorker, seq, event),
	}

	return ps.executeListener(listenerCtx)
}

func (ps *partitionStream) finalizeBootstrapChunk(chunkWorker *bootstrapChunkWorker) error {
	chunkWorker.inFlightEvents.Wait()

	chunkWorker.stateMutex.Lock()
	totalProcessed := chunkWorker.totalProcessedCount
	chunkWorker.completed = true
	chunkWorker.pendingCheckpointID = nil
	chunkWorker.pendingCheckpointCount = 0
	chunkWorker.stateMutex.Unlock()

	chunkWorker.saveMutex.Lock()
	defer chunkWorker.saveMutex.Unlock()

	completeCtx, cancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
	defer cancel()
	if err := ps.checkpointManager.CompleteBootstrapChunk(
		completeCtx, chunkWorker.generation, chunkWorker.chunkID, chunkWorker.leaseOwner,
	); err != nil {
		return fmt.Errorf("complete bootstrap chunk %d: %w", chunkWorker.chunkID, err)
	}

	logger.Log.Debug("Completed bootstrap chunk %d (docs: %d)", chunkWorker.chunkID, totalProcessed)
	return nil
}

func (ps *partitionStream) runBootstrapLeaseRenewer(
	ctx context.Context,
	generation uint64,
	chunkID int,
	leaseOwner string,
	interval time.Duration,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			renewCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = ps.checkpointManager.RenewBootstrapChunkLease(renewCtx, generation, chunkID, leaseOwner)
			cancel()
		}
	}
}

func (ps *partitionStream) sampleBootstrapBoundaries(ctx context.Context) ([]bson.RawValue, error) {
	chunks := ps.cfg.Bootstrap.Chunks
	if chunks <= 1 {
		return nil, nil
	}

	sampleSize := ps.cfg.Bootstrap.SampleSize
	if sampleSize <= 0 {
		sampleSize = max(chunks*defaultSampleMultiplier, defaultMinBootstrapSampleSize)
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

	return selectRangeBoundaries(sampled, chunks), nil
}

func selectRangeBoundaries(sortedUniqueIDs []bson.RawValue, totalChunks int) []bson.RawValue {
	if totalChunks <= 1 || len(sortedUniqueIDs) < 2 {
		return nil
	}
	numSplits := min(totalChunks-1, len(sortedUniqueIDs)-1)
	boundaries := make([]bson.RawValue, 0, numSplits)
	total := len(sortedUniqueIDs)
	for i := 1; i <= numSplits; i++ {
		idx := (i * total) / (numSplits + 1)
		boundaries = append(boundaries, sortedUniqueIDs[idx])
	}
	return boundaries
}

func resolveBootstrapRange(chunkID int, boundaries []bson.RawValue) bootstrapRange {
	n := len(boundaries)
	if n == 0 {
		if chunkID == 0 {
			return bootstrapRange{}
		}
		return bootstrapRange{empty: true}
	}
	switch {
	case chunkID == 0:
		return bootstrapRange{upper: boundaries[0], hasUpper: true}
	case chunkID < n:
		return bootstrapRange{
			lower:    boundaries[chunkID-1],
			upper:    boundaries[chunkID],
			hasLower: true,
			hasUpper: true,
		}
	case chunkID == n:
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

func (ps *partitionStream) openCausalBootstrapContext(
	ctx context.Context,
	opTime *bson.Timestamp,
) (context.Context, func(), error) {
	if ps.streamReadPref == nil || ps.streamReadPref.Mode() == readpref.PrimaryMode || opTime == nil || *opTime == (bson.Timestamp{}) {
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
