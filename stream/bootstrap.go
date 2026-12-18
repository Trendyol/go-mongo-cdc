package stream

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/internal/backoff"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/Trendyol/go-mongo-cdc/mongo/connection"
	"github.com/Trendyol/go-mongo-cdc/mongo/message"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const fieldID = "_id"

type bootstrapProcessState struct {
	pendingCheckpointID    any
	pendingCheckpointSeq   uint64
	pendingCheckpointCount int
	totalProcessedCount    int
	pendingCheckpointMutex sync.Mutex
	bootstrapCompleted     bool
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
	ps.metric.IncBootstrapActive()
	defer ps.metric.DecBootstrapActive()

	opTime := existingStartOpTime
	if opTime == nil {
		fetched, err := ps.fetchCurrentDbOperationTimeWithRetry(worker.ctx, 3)
		if err != nil {
			return nil, err
		}
		opTime = fetched

		if opTime != nil {
			saveCtx, cancel := context.WithTimeout(worker.ctx, ps.cfg.Checkpoint.TokenSaveTimeout)
			saveErr := ps.checkpointManager.SaveBootstrapClusterTime(saveCtx, worker.partitionID, *opTime)
			cancel()
			if saveErr != nil {
				return nil, fmt.Errorf("failed to persist initial bootstrap cluster time for partition %d: %w",
					worker.partitionID, saveErr)
			}
		}
	}

	if err := ps.runBootstrapWithRetries(worker, initialBootstrapLastID); err != nil {
		return nil, fmt.Errorf("bootstrap failed after retries for partition %d: %w", worker.partitionID, err)
	}

	return opTime, nil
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

func (ps *partitionStream) runBootstrapWithRetries(worker *streamWorker, initialBootstrapLastID any) error {
	b := backoff.New(backoff.SlowConfig)

	for {
		if err := worker.ctx.Err(); err != nil {
			return err
		}

		attempts := b.Attempts()
		logger.Log.Debug("Bootstrap attempt %d/%d for partition %d", attempts+1, b.Config.MaxRetries, worker.partitionID)

		var err error
		if attempts == 0 {
			err = ps.bootstrapPartitionWithLastID(worker, initialBootstrapLastID)
		} else {
			err = ps.bootstrapPartition(worker)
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
	logger.Log.Debug("Starting bootstrap for partition %d", worker.partitionID)

	filter, err := ps.loadBootstrapStateAndCreateFilter(worker.ctx, worker.partitionID)
	if err != nil {
		return fmt.Errorf("failed to load bootstrap state for partition %d: %w", worker.partitionID, err)
	}

	return ps.runBootstrapCursor(worker, filter)
}

func (ps *partitionStream) bootstrapPartitionWithLastID(worker *streamWorker, bootstrapLastID any) error {
	logger.Log.Debug("Starting bootstrap for partition %d", worker.partitionID)
	filter := ps.createBootstrapFilter(worker.partitionID, bootstrapLastID)
	return ps.runBootstrapCursor(worker, filter)
}

func (ps *partitionStream) runBootstrapCursor(worker *streamWorker, filter bson.D) error {
	cursor, err := ps.queryDocumentsForBootstrap(worker, filter)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = cursor.Close(closeCtx)
		closeCancel()
	}()

	return ps.iterateAndProcessBootstrapCursor(worker, cursor)
}

func (ps *partitionStream) loadBootstrapStateAndCreateFilter(ctx context.Context, partitionID int) (bson.D, error) {
	bootstrapLastID, err := ps.getBootstrapProgressWithRetry(ctx, partitionID, 3)
	if err != nil {
		logger.Log.Error("Bootstrap progress error - partitionId: %d, err: %v", partitionID, err)
		return nil, err
	}

	return ps.createBootstrapFilter(partitionID, bootstrapLastID), nil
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
	worker *streamWorker,
	filter bson.D,
) (connection.Cursor, error) {
	opts := options.Find().
		SetSort(bson.D{{Key: fieldID, Value: 1}}).
		SetHint(bson.D{{Key: fieldID, Value: 1}}).
		SetBatchSize(ps.cfg.Checkpoint.BootstrapQueryBatchSize).
		SetNoCursorTimeout(true)

	return ps.collection.Find(worker.ctx, filter, opts)
}

func (ps *partitionStream) iterateAndProcessBootstrapCursor(worker *streamWorker, cursor connection.Cursor) error {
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

	for cursor.Next(worker.ctx) {
		if err := ps.dispatchBootstrapDocumentToListener(worker, cursor, processState); err != nil {
			return err
		}
	}

	if err := cursor.Err(); err != nil {
		return err
	}

	return ps.finalizeBootstrapAndClearCheckpoint(worker, processState)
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
