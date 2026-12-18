package stream

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/Trendyol/go-mongo-cdc/mongo/connection"
	"github.com/Trendyol/go-mongo-cdc/mongo/message"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func cloneTimestampPtr(ts *bson.Timestamp) *bson.Timestamp {
	if ts == nil {
		return nil
	}
	cp := *ts
	return &cp
}

func equalTimestampPtr(a, b *bson.Timestamp) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func (ps *partitionStream) createChangeStreamAck(
	worker *streamWorker,
	seq uint64,
	event message.ChangeEvent,
	resumeToken []byte,
) func() {
	tokenCopy := bytes.Clone(resumeToken)
	clusterTime := event.ClusterTime
	var once sync.Once

	return func() {
		once.Do(func() {
			if len(tokenCopy) == 0 {
				return
			}

			worker.tokenMutex.Lock()
			if seq >= worker.lastAckedSeq {
				worker.lastAckedSeq = seq
				worker.lastAckedToken = bytes.Clone(tokenCopy)
				worker.lastClusterTime = cloneTimestampPtr(&clusterTime)
			}
			worker.ackedEventCount++
			ackedCount := worker.ackedEventCount
			worker.tokenMutex.Unlock()

			worker.commitMutex.Lock()
			if seq >= worker.pendingCommitSeq {
				worker.pendingCommitSeq = seq
				worker.pendingCommitToken = bytes.Clone(tokenCopy)
				worker.pendingCommitClusterTime = cloneTimestampPtr(&clusterTime)
			}
			worker.commitMutex.Unlock()

			if ps.cfg.Checkpoint.Type != config.CheckpointTypeAuto || ackedCount < ps.cfg.Checkpoint.ChangeStreamSaveCount {
				return
			}

			worker.tokenMutex.Lock()
			worker.ackedEventCount = 0
			worker.tokenMutex.Unlock()

			ps.commitWorkerChangeStream(worker)
		})
	}
}

// commitWorkerChangeStream snapshots and persists the latest pending resume token for worker.
// Saves are serialized per worker via saveMutex, and pending fields are cleared only if no newer
// Ack overwrote them while the write was in flight.
func (ps *partitionStream) commitWorkerChangeStream(worker *streamWorker) {
	worker.saveMutex.Lock()
	defer worker.saveMutex.Unlock()

	worker.commitMutex.Lock()
	token := bytes.Clone(worker.pendingCommitToken)
	clusterTime := cloneTimestampPtr(worker.pendingCommitClusterTime)
	commitSeq := worker.pendingCommitSeq
	worker.commitMutex.Unlock()

	if len(token) == 0 && clusterTime == nil {
		return
	}

	saveCtx, cancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
	saveStart := time.Now()
	err := ps.checkpointManager.SaveResumeToken(saveCtx, worker.partitionID, token, clusterTime)
	cancel()

	ps.metric.SetCheckpointSaveLatency(time.Since(saveStart).Milliseconds())

	if err != nil {
		logger.Log.Error("Failed to save change stream checkpoint - partitionId: %d, error: %v", worker.partitionID, err)
		ps.metric.IncCheckpointSaveErrorTotal()
		return
	}

	ps.metric.IncCheckpointSaveTotal()
	ps.metric.SetLastCheckpointTime(time.Now())

	worker.commitMutex.Lock()
	if worker.pendingCommitSeq == commitSeq &&
		bytes.Equal(worker.pendingCommitToken, token) &&
		equalTimestampPtr(worker.pendingCommitClusterTime, clusterTime) {
		worker.pendingCommitToken = nil
		worker.pendingCommitClusterTime = nil
	}
	worker.commitMutex.Unlock()
}

func (ps *partitionStream) saveLatestResumeTokenOnInterruption(worker *streamWorker) {
	worker.inFlightEvents.Wait()
	ps.commitWorkerChangeStream(worker)
}

func (ps *partitionStream) createBootstrapAck(
	worker *streamWorker,
	seq uint64,
	event message.ChangeEvent,
	state *bootstrapProcessState,
) func() {
	docID := event.DocumentKey.ID
	var once sync.Once

	return func() {
		once.Do(func() {
			ps.metric.IncBootstrapDocumentTotal()

			state.pendingCheckpointMutex.Lock()
			if seq >= state.pendingCheckpointSeq {
				state.pendingCheckpointSeq = seq
				state.pendingCheckpointID = docID
			}
			state.pendingCheckpointCount++
			state.totalProcessedCount++
			pendingCount := state.pendingCheckpointCount
			state.pendingCheckpointMutex.Unlock()

			worker.pendingBootstrapMutex.Lock()
			if seq >= worker.lastBootstrapAckedSeq {
				worker.lastBootstrapAckedSeq = seq
				worker.pendingBootstrapCheckpointID = docID
			}
			worker.pendingBootstrapCheckpointCount++
			worker.pendingBootstrapMutex.Unlock()

			if ps.cfg.Checkpoint.Type != config.CheckpointTypeAuto || pendingCount < ps.cfg.Checkpoint.BootstrapSaveCount {
				return
			}

			ps.flushBootstrapStateCheckpoint(worker, state)
		})
	}
}

func (ps *partitionStream) flushBootstrapStateCheckpoint(worker *streamWorker, state *bootstrapProcessState) {
	worker.saveMutex.Lock()
	defer worker.saveMutex.Unlock()

	state.pendingCheckpointMutex.Lock()
	if state.bootstrapCompleted || state.pendingCheckpointID == nil {
		state.pendingCheckpointMutex.Unlock()
		return
	}
	checkpointID := state.pendingCheckpointID
	checkpointSeq := state.pendingCheckpointSeq
	state.pendingCheckpointMutex.Unlock()

	saveCtx, cancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
	saveStart := time.Now()
	err := ps.checkpointManager.SaveBootstrapProgress(saveCtx, worker.partitionID, checkpointID)
	cancel()

	ps.metric.SetCheckpointSaveLatency(time.Since(saveStart).Milliseconds())

	if err != nil {
		logger.Log.Error("Failed to save bootstrap checkpoint - partitionId: %d, error: %v", worker.partitionID, err)
		ps.metric.IncCheckpointSaveErrorTotal()
		return
	}

	ps.metric.IncCheckpointSaveTotal()
	ps.metric.SetLastCheckpointTime(time.Now())

	state.pendingCheckpointMutex.Lock()
	if state.pendingCheckpointSeq == checkpointSeq {
		state.pendingCheckpointID = nil
		state.pendingCheckpointCount = 0
	}
	state.pendingCheckpointMutex.Unlock()

	worker.pendingBootstrapMutex.Lock()
	if worker.lastBootstrapAckedSeq == checkpointSeq {
		worker.pendingBootstrapCheckpointID = nil
		worker.pendingBootstrapCheckpointCount = 0
	}
	worker.pendingBootstrapMutex.Unlock()
}

func (ps *partitionStream) saveFinalBootstrapProgressOnInterruption(worker *streamWorker, state *bootstrapProcessState) {
	logger.Log.Debug("Waiting for in-flight bootstrap events before saving final progress - partitionId: %d", worker.partitionID)
	worker.inFlightEvents.Wait()

	state.pendingCheckpointMutex.Lock()
	completed := state.bootstrapCompleted
	state.pendingCheckpointMutex.Unlock()
	if completed {
		return
	}

	ps.flushBootstrapStateCheckpoint(worker, state)
}

func (ps *partitionStream) startPeriodicBootstrapCommit(
	ctx context.Context,
	worker *streamWorker,
	state *bootstrapProcessState,
	ticker *time.Ticker,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ps.flushBootstrapStateCheckpoint(worker, state)
		}
	}
}

func (ps *partitionStream) startPeriodicCommit(ctx context.Context, worker *streamWorker, ticker *time.Ticker) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ps.commitWorkerChangeStream(worker)
		}
	}
}

// maybeAdvanceIdleHighwatermark runs strictly on the single consumeChangeStreamEvents goroutine
// during idle TryNext batches (so changeStream.ResumeToken() is never called concurrently with Next/TryNext).
// It advances only in auto mode when all delivered events have been acknowledged.
func (ps *partitionStream) maybeAdvanceIdleHighwatermark(
	worker *streamWorker,
	changeStream connection.ChangeStream,
	lastCheck *time.Time,
) {
	if ps.cfg.Checkpoint.Type != config.CheckpointTypeAuto {
		return
	}
	if time.Since(*lastCheck) < ps.cfg.Checkpoint.IdleHeartbeatInterval {
		return
	}
	*lastCheck = time.Now()

	worker.tokenMutex.RLock()
	idleDuration := time.Since(worker.lastEventTime)
	allAcked := worker.nextEventSeq == worker.lastAckedSeq
	worker.tokenMutex.RUnlock()

	if !allAcked || idleDuration <= ps.cfg.Checkpoint.MaxIdleTime {
		return
	}

	logger.Log.Debug("Stream is idle, updating highwatermark - partitionId: %d, idleDuration: %v",
		worker.partitionID, idleDuration)
	if err := ps.updateResumeTokenToHighwatermark(worker, changeStream); err != nil {
		logger.Log.Warn("Failed to update highwatermark - partitionId: %d, error: %v", worker.partitionID, err)
	}
}

func (ps *partitionStream) updateResumeTokenToHighwatermark(
	worker *streamWorker,
	changeStream connection.ChangeStream,
) error {
	if changeStream == nil {
		return nil
	}

	worker.saveMutex.Lock()
	defer worker.saveMutex.Unlock()

	worker.tokenMutex.RLock()
	if worker.nextEventSeq != worker.lastAckedSeq {
		worker.tokenMutex.RUnlock()
		return nil
	}
	lastToken := bytes.Clone(worker.lastAckedToken)
	ackedSeq := worker.lastAckedSeq
	worker.tokenMutex.RUnlock()

	highwatermarkToken := changeStream.ResumeToken()

	if len(highwatermarkToken) == 0 || bytes.Equal(lastToken, highwatermarkToken) {
		opTime, err := ps.fetchCurrentDbOperationTimeWithRetry(worker.ctx, 3)
		if err != nil {
			return fmt.Errorf("fallback failed: could not fetch server operation time: %w", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
		saveStart := time.Now()
		saveErr := ps.checkpointManager.SaveResumeToken(ctx, worker.partitionID, nil, opTime)
		cancel()

		ps.metric.SetCheckpointSaveLatency(time.Since(saveStart).Milliseconds())
		if saveErr != nil {
			ps.metric.IncCheckpointSaveErrorTotal()
			return fmt.Errorf("fallback failed: failed to save highwatermark checkpoint with opTime: %w", saveErr)
		}

		ps.metric.IncCheckpointSaveTotal()
		ps.metric.SetLastCheckpointTime(time.Now())

		worker.tokenMutex.Lock()
		worker.lastAckedToken = nil
		worker.lastClusterTime = cloneTimestampPtr(opTime)
		worker.lastEventTime = time.Now()
		worker.tokenMutex.Unlock()

		worker.commitMutex.Lock()
		if worker.pendingCommitSeq <= ackedSeq {
			worker.pendingCommitToken = nil
			worker.pendingCommitClusterTime = nil
		}
		worker.commitMutex.Unlock()
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
	saveStart := time.Now()
	saveErr := ps.checkpointManager.SaveResumeToken(ctx, worker.partitionID, highwatermarkToken, nil)
	cancel()

	ps.metric.SetCheckpointSaveLatency(time.Since(saveStart).Milliseconds())
	if saveErr != nil {
		ps.metric.IncCheckpointSaveErrorTotal()
		return fmt.Errorf("failed to save highwatermark checkpoint with new token: %w", saveErr)
	}

	ps.metric.IncCheckpointSaveTotal()
	ps.metric.SetLastCheckpointTime(time.Now())

	worker.tokenMutex.Lock()
	worker.lastAckedToken = bytes.Clone(highwatermarkToken)
	worker.lastClusterTime = nil
	worker.lastEventTime = time.Now()
	worker.tokenMutex.Unlock()

	worker.commitMutex.Lock()
	if worker.pendingCommitSeq <= ackedSeq {
		worker.pendingCommitToken = nil
		worker.pendingCommitClusterTime = nil
	}
	worker.commitMutex.Unlock()
	return nil
}

func (ps *partitionStream) Commit() {
	ps.streamsMutex.RLock()
	workers := make([]*streamWorker, 0, len(ps.activeStreams))
	for _, w := range ps.activeStreams {
		workers = append(workers, w)
	}
	ps.streamsMutex.RUnlock()

	for _, worker := range workers {
		ps.commitWorkerChangeStream(worker)
	}
}

func (ps *partitionStream) CommitBootstrap(partitionID int) {
	ps.streamsMutex.RLock()
	worker, exists := ps.activeStreams[partitionID]
	ps.streamsMutex.RUnlock()

	if !exists {
		logger.Log.Warn("Cannot commit bootstrap - partition not found: %d", partitionID)
		return
	}

	bootstrapState := ps.getBootstrapState(worker)
	if bootstrapState == nil {
		return
	}
	ps.flushBootstrapStateCheckpoint(worker, bootstrapState)
}

func (ps *partitionStream) getBootstrapState(worker *streamWorker) *bootstrapProcessState {
	worker.bootstrapStateMutex.RLock()
	defer worker.bootstrapStateMutex.RUnlock()
	return worker.bootstrapState
}

func (ps *partitionStream) commitPendingBootstrapFromWorker(worker *streamWorker) {
	worker.saveMutex.Lock()
	defer worker.saveMutex.Unlock()

	worker.pendingBootstrapMutex.Lock()
	pendingID := worker.pendingBootstrapCheckpointID
	pendingCount := worker.pendingBootstrapCheckpointCount
	pendingSeq := worker.lastBootstrapAckedSeq
	worker.pendingBootstrapMutex.Unlock()

	if pendingID == nil || pendingCount == 0 {
		return
	}

	saveCtx, cancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
	defer cancel()

	saveStart := time.Now()
	err := ps.checkpointManager.SaveBootstrapProgress(saveCtx, worker.partitionID, pendingID)
	ps.metric.SetCheckpointSaveLatency(time.Since(saveStart).Milliseconds())

	if err != nil {
		logger.Log.Error("Failed to commit bootstrap checkpoint on rebalance/shutdown - partitionId: %d, error: %v",
			worker.partitionID, err)
		ps.metric.IncCheckpointSaveErrorTotal()
		return
	}

	ps.metric.IncCheckpointSaveTotal()
	ps.metric.SetLastCheckpointTime(time.Now())

	worker.pendingBootstrapMutex.Lock()
	if worker.lastBootstrapAckedSeq == pendingSeq {
		worker.pendingBootstrapCheckpointID = nil
		worker.pendingBootstrapCheckpointCount = 0
	}
	worker.pendingBootstrapMutex.Unlock()
}
