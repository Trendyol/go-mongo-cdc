package stream

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-mongo-cdc/checkpoint"
	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/Trendyol/go-mongo-cdc/mongo/connection"
	"github.com/Trendyol/go-mongo-cdc/mongo/message"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func (ps *partitionStream) createChangeStreamAck(
	worker *streamWorker,
	seq uint64,
	event message.ChangeEvent,
	resumeToken []byte,
) func() {
	tokenCopy := bytes.Clone(resumeToken)
	clusterTime := event.ClusterTime
	var acked atomic.Bool

	return func() {
		if !acked.CompareAndSwap(false, true) {
			return
		}
		if len(tokenCopy) == 0 && clusterTime == (bson.Timestamp{}) {
			return
		}

		worker.tokenMutex.Lock()
		if seq >= worker.lastAckedSeq {
			worker.lastAckedSeq = seq
			worker.lastAckedToken = tokenCopy
			if clusterTime != (bson.Timestamp{}) &&
				(!worker.hasLastClusterTime || checkpoint.CompareTimestamp(clusterTime, worker.lastClusterTime) > 0) {
				worker.lastClusterTime = clusterTime
				worker.hasLastClusterTime = true
			}
		}
		worker.ackedEventCount++
		ackedCount := worker.ackedEventCount
		worker.tokenMutex.Unlock()

		worker.commitMutex.Lock()
		if seq >= worker.pendingCommitSeq {
			worker.pendingCommitSeq = seq
			worker.pendingCommitToken = tokenCopy
			if clusterTime != (bson.Timestamp{}) &&
				(!worker.hasPendingCommitClusterTime || checkpoint.CompareTimestamp(clusterTime, worker.pendingCommitClusterTime) > 0) {
				worker.pendingCommitClusterTime = clusterTime
				worker.hasPendingCommitClusterTime = true
			}
		}
		worker.commitMutex.Unlock()

		if ps.cfg.Checkpoint.Type != config.CheckpointTypeAuto || ackedCount < ps.cfg.Checkpoint.ChangeStreamSaveCount {
			return
		}

		worker.tokenMutex.Lock()
		worker.ackedEventCount = 0
		worker.tokenMutex.Unlock()

		ps.commitWorkerChangeStream(worker)
	}
}

// commitWorkerChangeStream snapshots and persists the latest pending slot checkpoint for worker.
// Saves are serialized per worker via saveMutex, and pending fields are cleared only if no newer
// Ack overwrote them while the write was in flight.
func (ps *partitionStream) commitWorkerChangeStream(worker *streamWorker) {
	worker.saveMutex.Lock()
	defer worker.saveMutex.Unlock()

	worker.commitMutex.Lock()
	token := worker.pendingCommitToken
	clusterTime := worker.pendingCommitClusterTime
	hasClusterTime := worker.hasPendingCommitClusterTime
	commitSeq := worker.pendingCommitSeq
	worker.commitMutex.Unlock()

	if len(token) == 0 && !hasClusterTime {
		return
	}

	var clusterTimePtr *bson.Timestamp
	if hasClusterTime {
		ct := clusterTime
		clusterTimePtr = &ct
	}

	saveCtx, cancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
	saveStart := time.Now()
	err := ps.checkpointManager.SaveSlotCheckpoint(
		saveCtx,
		worker.topology.Epoch,
		worker.partitionID,
		worker.totalPartitions,
		token,
		clusterTimePtr,
	)
	cancel()

	ps.metric.SetCheckpointSaveLatency(time.Since(saveStart).Milliseconds())

	if err != nil {
		logger.Log.Error("Failed to save change stream checkpoint - slot: %d, error: %v", worker.partitionID, err)
		ps.metric.IncCheckpointSaveErrorTotal()
		return
	}

	ps.metric.IncCheckpointSaveTotal()
	ps.metric.SetLastCheckpointTime(time.Now())

	if hasClusterTime {
		worker.tokenMutex.Lock()
		if !worker.hasLastCommittedClusterTime || checkpoint.CompareTimestamp(clusterTime, worker.lastCommittedClusterTime) > 0 {
			worker.lastCommittedClusterTime = clusterTime
			worker.hasLastCommittedClusterTime = true
		}
		worker.tokenMutex.Unlock()
	}

	worker.commitMutex.Lock()
	if worker.pendingCommitSeq == commitSeq &&
		bytes.Equal(worker.pendingCommitToken, token) &&
		worker.hasPendingCommitClusterTime == hasClusterTime &&
		(!hasClusterTime || worker.pendingCommitClusterTime == clusterTime) {
		worker.pendingCommitToken = nil
		worker.pendingCommitClusterTime = bson.Timestamp{}
		worker.hasPendingCommitClusterTime = false
	}
	worker.commitMutex.Unlock()
}

func (ps *partitionStream) saveLatestResumeTokenOnInterruption(worker *streamWorker) {
	worker.inFlightEvents.Wait()
	ps.commitWorkerChangeStream(worker)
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

// advanceIdleProbeWatermark uses a two-iteration empty-TryNext probe against lastWrite.majorityOpTime
// so idle streams keep their safe handoff clusterTime fresh without ever skipping an unread event.
func (ps *partitionStream) advanceIdleProbeWatermark(
	worker *streamWorker,
	pendingProbe *bson.Timestamp,
	lastCheck *time.Time,
	interval time.Duration,
) {
	if ps.cfg.Checkpoint.Type != config.CheckpointTypeAuto {
		return
	}

	worker.tokenMutex.RLock()
	allAcked := worker.nextEventSeq == worker.lastAckedSeq
	worker.tokenMutex.RUnlock()
	if !allAcked {
		*pendingProbe = bson.Timestamp{}
		return
	}

	if *pendingProbe != (bson.Timestamp{}) {
		probe := *pendingProbe
		*pendingProbe = bson.Timestamp{}
		*lastCheck = time.Now()
		ps.recordIdleClusterTimeAdvance(worker, probe)
		return
	}

	if time.Since(*lastCheck) < interval {
		return
	}
	probeTS, err := ps.fetchMajorityOperationTime(worker.ctx)
	if err != nil || probeTS == nil || *probeTS == (bson.Timestamp{}) {
		*lastCheck = time.Now()
		return
	}
	*pendingProbe = *probeTS
}

func (ps *partitionStream) recordIdleClusterTimeAdvance(worker *streamWorker, ts bson.Timestamp) {
	worker.tokenMutex.Lock()
	if worker.nextEventSeq != worker.lastAckedSeq {
		worker.tokenMutex.Unlock()
		return
	}
	if worker.hasLastClusterTime && checkpoint.CompareTimestamp(ts, worker.lastClusterTime) <= 0 {
		worker.tokenMutex.Unlock()
		return
	}
	worker.lastClusterTime = ts
	worker.hasLastClusterTime = true
	ackedSeq := worker.lastAckedSeq
	token := bytes.Clone(worker.lastAckedToken)
	worker.tokenMutex.Unlock()

	worker.commitMutex.Lock()
	if ackedSeq >= worker.pendingCommitSeq {
		worker.pendingCommitSeq = ackedSeq
		if len(token) > 0 && len(worker.pendingCommitToken) == 0 {
			worker.pendingCommitToken = token
		}
		if !worker.hasPendingCommitClusterTime || checkpoint.CompareTimestamp(ts, worker.pendingCommitClusterTime) > 0 {
			worker.pendingCommitClusterTime = ts
			worker.hasPendingCommitClusterTime = true
		}
	}
	worker.commitMutex.Unlock()
}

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

	logger.Log.Debug("Stream is idle, updating highwatermark - slot: %d, idleDuration: %v",
		worker.partitionID, idleDuration)
	if err := ps.updateResumeTokenToHighwatermark(worker, changeStream); err != nil {
		logger.Log.Warn("Failed to update highwatermark - slot: %d, error: %v", worker.partitionID, err)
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
	opTime, err := ps.fetchMajorityOperationTimeWithRetry(worker.ctx, 3)
	if err != nil {
		return fmt.Errorf("could not fetch server operation time: %w", err)
	}

	var saveToken []byte
	if len(highwatermarkToken) > 0 && !bytes.Equal(lastToken, highwatermarkToken) {
		saveToken = highwatermarkToken
	}

	ctx, cancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
	saveStart := time.Now()
	saveErr := ps.checkpointManager.SaveSlotCheckpoint(
		ctx,
		worker.topology.Epoch,
		worker.partitionID,
		worker.totalPartitions,
		saveToken,
		opTime,
	)
	cancel()

	ps.metric.SetCheckpointSaveLatency(time.Since(saveStart).Milliseconds())
	if saveErr != nil {
		ps.metric.IncCheckpointSaveErrorTotal()
		return fmt.Errorf("failed to save highwatermark checkpoint: %w", saveErr)
	}

	ps.metric.IncCheckpointSaveTotal()
	ps.metric.SetLastCheckpointTime(time.Now())
	ps.recordHighwatermarkState(worker, bytes.Clone(saveToken), opTime, ackedSeq)
	return nil
}

func (ps *partitionStream) recordHighwatermarkState(
	worker *streamWorker,
	token []byte,
	opTime *bson.Timestamp,
	ackedSeq uint64,
) {
	worker.tokenMutex.Lock()
	worker.lastAckedToken = token
	if opTime != nil && *opTime != (bson.Timestamp{}) {
		if !worker.hasLastClusterTime || checkpoint.CompareTimestamp(*opTime, worker.lastClusterTime) > 0 {
			worker.lastClusterTime = *opTime
			worker.hasLastClusterTime = true
		}
		if !worker.hasLastCommittedClusterTime || checkpoint.CompareTimestamp(*opTime, worker.lastCommittedClusterTime) > 0 {
			worker.lastCommittedClusterTime = *opTime
			worker.hasLastCommittedClusterTime = true
		}
	}
	worker.lastEventTime = time.Now()
	worker.tokenMutex.Unlock()

	worker.commitMutex.Lock()
	if worker.pendingCommitSeq <= ackedSeq {
		worker.pendingCommitToken = nil
		worker.pendingCommitClusterTime = bson.Timestamp{}
		worker.hasPendingCommitClusterTime = false
	}
	worker.commitMutex.Unlock()
}

func (ps *partitionStream) createBootstrapChunkAck(
	chunkWorker *bootstrapChunkWorker,
	seq uint64,
	event message.ChangeEvent,
) func() {
	docID := event.DocumentKey.ID
	var acked atomic.Bool

	return func() {
		if !acked.CompareAndSwap(false, true) {
			return
		}
		ps.metric.IncBootstrapDocumentTotal()

		chunkWorker.stateMutex.Lock()
		if seq >= chunkWorker.pendingCheckpointSeq {
			chunkWorker.pendingCheckpointSeq = seq
			chunkWorker.pendingCheckpointID = docID
		}
		chunkWorker.pendingCheckpointCount++
		chunkWorker.totalProcessedCount++
		pendingCount := chunkWorker.pendingCheckpointCount
		chunkWorker.stateMutex.Unlock()

		if ps.cfg.Checkpoint.Type != config.CheckpointTypeAuto || pendingCount < ps.cfg.Checkpoint.BootstrapSaveCount {
			return
		}

		ps.flushBootstrapChunkCheckpoint(chunkWorker)
	}
}

func (ps *partitionStream) flushBootstrapChunkCheckpoint(chunkWorker *bootstrapChunkWorker) {
	chunkWorker.saveMutex.Lock()
	defer chunkWorker.saveMutex.Unlock()

	chunkWorker.stateMutex.Lock()
	if chunkWorker.completed || chunkWorker.pendingCheckpointID == nil {
		chunkWorker.stateMutex.Unlock()
		return
	}
	checkpointID := chunkWorker.pendingCheckpointID
	checkpointSeq := chunkWorker.pendingCheckpointSeq
	chunkWorker.stateMutex.Unlock()

	saveCtx, cancel := context.WithTimeout(context.Background(), ps.cfg.Checkpoint.TokenSaveTimeout)
	saveStart := time.Now()
	err := ps.checkpointManager.SaveBootstrapChunkProgress(
		saveCtx,
		chunkWorker.generation,
		chunkWorker.chunkID,
		chunkWorker.leaseOwner,
		checkpointID,
	)
	cancel()

	ps.metric.SetCheckpointSaveLatency(time.Since(saveStart).Milliseconds())
	if err != nil {
		logger.Log.Error("Failed to save bootstrap chunk checkpoint - chunkId: %d, error: %v", chunkWorker.chunkID, err)
		ps.metric.IncCheckpointSaveErrorTotal()
		return
	}

	ps.metric.IncCheckpointSaveTotal()
	ps.metric.SetLastCheckpointTime(time.Now())

	chunkWorker.stateMutex.Lock()
	if chunkWorker.pendingCheckpointSeq == checkpointSeq {
		chunkWorker.pendingCheckpointID = nil
		chunkWorker.pendingCheckpointCount = 0
	}
	chunkWorker.stateMutex.Unlock()
}

func (ps *partitionStream) runPeriodicBootstrapChunkCommit(
	ctx context.Context,
	chunkWorker *bootstrapChunkWorker,
	interval time.Duration,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ps.flushBootstrapChunkCheckpoint(chunkWorker)
		}
	}
}

func (ps *partitionStream) saveBootstrapChunkOnInterruption(chunkWorker *bootstrapChunkWorker) {
	chunkWorker.inFlightEvents.Wait()

	chunkWorker.stateMutex.Lock()
	completed := chunkWorker.completed
	chunkWorker.stateMutex.Unlock()
	if completed {
		return
	}
	ps.flushBootstrapChunkCheckpoint(chunkWorker)
}

func (ps *partitionStream) Commit() {
	ps.workerMu.RLock()
	worker := ps.activeWorker
	ps.workerMu.RUnlock()

	if worker != nil {
		ps.commitWorkerChangeStream(worker)
	}
}

func (ps *partitionStream) CommitBootstrap(partitionID int) {
	ps.bootstrapChunksMu.RLock()
	chunkWorker, exists := ps.activeBootstrapChunks[partitionID]
	ps.bootstrapChunksMu.RUnlock()

	if !exists {
		logger.Log.Warn("Cannot commit bootstrap - chunk not active: %d", partitionID)
		return
	}
	ps.flushBootstrapChunkCheckpoint(chunkWorker)
}
