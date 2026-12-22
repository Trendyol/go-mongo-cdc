package partition

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/internal/backoff"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/Trendyol/go-mongo-cdc/mongo/connection"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

const (
	fieldID            = "_id"
	fieldLastHeartbeat = "lastHeartbeat"
	fieldWorkerID      = "workerId"
	opSet              = "$set"
	opCurrentDate      = "$currentDate"
	opIn               = "$in"
	opLT               = "$lt"
)

type Manager interface {
	Initialize(ctx context.Context) error
	StartMonitor()
	StopMonitor()
	AcquirePartitions(ctx context.Context) ([]int, error)
	ReleasePartitions(ctx context.Context) error
	ResyncPartitions(ctx context.Context) error
	SetBeforeReleaseCallback(callback func(partitionsToRelease []int))
	SetPartitionsChangedCallback(callback func(newPartitions []int))
	SetHealthCallback(callback func(healthy bool))
	VerifyPartitionOwnership(ctx context.Context, partitionID int) bool
	GetAssignedPartitions() []int
	Stop(ctx context.Context) error
}

type WorkerInfo struct {
	LastHeartbeat      time.Time `bson:"lastHeartbeat"`
	ID                 string    `bson:"_id"`
	AssignedPartitions []int     `bson:"assignedPartitions"`
}

type Assignment struct {
	AssignedAt    time.Time `bson:"assignedAt"`
	LastHeartbeat time.Time `bson:"lastHeartbeat"`
	WorkerID      string    `bson:"workerId"`
	PartitionID   int       `bson:"_id"`
}

type manager struct {
	workersCol           connection.Collection
	partitionsCol        connection.Collection
	metadataCol          connection.Collection
	client               connection.Client
	heartbeatCancel      context.CancelFunc
	monitorCancel        context.CancelFunc
	onBeforeRelease      func(partitionsToRelease []int)
	onPartitionsChanged  func(newPartitions []int)
	onHealthChange       func(healthy bool)
	workerID             string
	database             string
	assignedPartitions   []int
	config               config.PartitionConfig
	heartbeatWG          sync.WaitGroup
	monitorWG            sync.WaitGroup
	rebalanceMu          sync.Mutex
	mu                   sync.RWMutex
	lastKnownWorkerCount int
	isRunning            bool
	monitorStarted       bool
	stopped              bool
}

func NewManager(workerID string, client connection.Client, database string, cfg config.PartitionConfig) Manager {
	return &manager{
		workerID:           workerID,
		client:             client,
		database:           database,
		config:             cfg,
		assignedPartitions: make([]int, 0),
	}
}

func (m *manager) Initialize(ctx context.Context) error {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return errors.New("partition manager is already stopped")
	}
	m.mu.Unlock()

	db := m.client.Database(m.database)
	m.workersCol = db.CollectionWithReadPref(m.getCollectionName(m.config.WorkersCollection), readpref.Primary())
	m.partitionsCol = db.CollectionWithReadPref(m.getCollectionName(m.config.PartitionsCollection), readpref.Primary())
	m.metadataCol = db.CollectionWithReadPref(m.getCollectionName("partition_metadata"), readpref.Primary())

	if err := m.validateAndStoreTotalPartition(ctx); err != nil {
		return fmt.Errorf("failed to validate totalPartition: %w", err)
	}

	if err := m.createIndexes(ctx); err != nil {
		return fmt.Errorf("failed to create indexes: %w", err)
	}

	if err := m.registerWorkerWithRetry(ctx); err != nil {
		return fmt.Errorf("failed to register worker: %w", err)
	}

	hbCtx, hbCancel := context.WithCancel(context.WithoutCancel(ctx))

	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		hbCancel()
		return errors.New("partition manager was stopped during initialization")
	}
	m.heartbeatCancel = hbCancel
	m.isRunning = true
	m.mu.Unlock()

	if _, activeWorkers, err := m.determineWorkerPosition(ctx); err == nil {
		m.setLastKnownWorkerCount(activeWorkers)
	}

	m.heartbeatWG.Add(1)
	go m.heartbeatLoop(hbCtx)

	logger.Log.Info(
		"Partition manager initialized - workerId: %s, consumerGroup: %s, totalPartitions: %d",
		m.workerID,
		m.config.ConsumerGroup,
		m.config.TotalPartition,
	)

	return nil
}

// StartMonitor launches the background rebalance monitor loop. Call this only after any
// StartupDelay, callback wiring, and initial partition acquisition have completed.
func (m *manager) StartMonitor() {
	m.mu.Lock()
	if !m.isRunning || m.stopped || m.monitorStarted {
		m.mu.Unlock()
		return
	}
	monCtx, monCancel := context.WithCancel(context.Background())
	m.monitorCancel = monCancel
	m.monitorStarted = true
	m.monitorWG.Add(1)
	m.mu.Unlock()

	go m.runRebalanceMonitor(monCtx)
}

// StopMonitor stops the rebalance monitor and waits for any in-flight rebalance to complete.
func (m *manager) StopMonitor() {
	m.mu.Lock()
	cancel := m.monitorCancel
	m.monitorCancel = nil
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	m.monitorWG.Wait()

	// Ensure any concurrent ResyncPartitions call has exited before stream teardown proceeds.
	m.rebalanceMu.Lock()
	m.rebalanceMu.Unlock() //nolint:staticcheck // Intentional barrier to wait for in-flight rebalance.
}

func (m *manager) getCollectionName(baseName string) string {
	return fmt.Sprintf("%s_%s", baseName, m.config.ConsumerGroup)
}

func (m *manager) validateAndStoreTotalPartition(ctx context.Context) error {
	type metadata struct {
		ID             string `bson:"_id"`
		ConsumerGroup  string `bson:"consumerGroup"`
		TotalPartition int    `bson:"totalPartition"`
	}

	filter := bson.M{fieldID: "totalPartition"}
	var existing metadata
	err := m.metadataCol.FindOne(ctx, filter).Decode(&existing)

	if errors.Is(err, mongo.ErrNoDocuments) {
		doc := metadata{
			ID:             "totalPartition",
			TotalPartition: m.config.TotalPartition,
			ConsumerGroup:  m.config.ConsumerGroup,
		}
		_, insertErr := m.metadataCol.InsertOne(ctx, doc)
		if insertErr != nil {
			if mongo.IsDuplicateKeyError(insertErr) {
				var recheck metadata
				if recheckErr := m.metadataCol.FindOne(ctx, filter).Decode(&recheck); recheckErr != nil {
					return fmt.Errorf("failed to recheck totalPartition after duplicate key: %w", recheckErr)
				}
				if recheck.TotalPartition != m.config.TotalPartition {
					return fmt.Errorf(
						"totalPartition cannot be changed after initial setup - stored: %d, config: %d",
						recheck.TotalPartition,
						m.config.TotalPartition,
					)
				}
				logger.Log.Debug("totalPartition validation passed (concurrent insert) - totalPartition: %d, consumerGroup: %s",
					m.config.TotalPartition, m.config.ConsumerGroup)
				return nil
			}
			return fmt.Errorf("failed to store initial totalPartition: %w", insertErr)
		}
		logger.Log.Debug("Stored initial totalPartition: %d for consumerGroup: %s", m.config.TotalPartition, m.config.ConsumerGroup)
		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to check existing totalPartition: %w", err)
	}

	if existing.TotalPartition != m.config.TotalPartition {
		return fmt.Errorf(
			"totalPartition cannot be changed after initial setup - stored: %d, config: %d",
			existing.TotalPartition,
			m.config.TotalPartition,
		)
	}

	logger.Log.Debug("totalPartition validation passed: %d for consumerGroup: %s", m.config.TotalPartition, m.config.ConsumerGroup)
	return nil
}

func (m *manager) createIndexes(ctx context.Context) error {
	workerIndexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: fieldLastHeartbeat, Value: 1}},
			Options: options.Index().SetName("lastHeartbeat_1"),
		},
	}

	partitionIndexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: fieldWorkerID, Value: 1}},
			Options: options.Index().SetName("workerId_1"),
		},
		{
			Keys:    bson.D{{Key: fieldLastHeartbeat, Value: 1}},
			Options: options.Index().SetName("lastHeartbeat_1"),
		},
	}

	if _, err := m.workersCol.Indexes().CreateMany(ctx, workerIndexes); err != nil {
		return err
	}

	if _, err := m.partitionsCol.Indexes().CreateMany(ctx, partitionIndexes); err != nil {
		return err
	}

	return nil
}

func (m *manager) registerWorkerWithRetry(ctx context.Context) error {
	b := backoff.New(backoff.DefaultConfig)

	for {
		err := m.registerWorker(ctx)
		if err == nil {
			logger.Log.Info("Worker registered successfully - workerId: %s, attempt: %d", m.workerID, b.Attempts()+1)
			return nil
		}

		attempts := b.Attempts()
		if sleepErr := b.Sleep(ctx); sleepErr != nil {
			if errors.Is(sleepErr, backoff.ErrMaxRetriesExceeded) {
				return fmt.Errorf("failed to register worker after %d attempts: %w", attempts, err)
			}
			return sleepErr
		}

		logger.Log.Warn("Worker registration failed, retrying - attempt: %d/%d, error: %v", attempts+1, b.Config.MaxRetries, err)
	}
}

func (m *manager) registerWorker(ctx context.Context) error {
	serverTime, err := m.getServerTime(ctx)
	if err != nil {
		logger.Log.Warn("Failed to get server time, falling back to local time: %v", err)
		serverTime = time.Now()
	}

	worker := WorkerInfo{
		ID:                 m.workerID,
		AssignedPartitions: m.GetAssignedPartitions(),
		LastHeartbeat:      serverTime,
	}

	filter := bson.M{fieldID: m.workerID}
	update := bson.M{opSet: worker}
	opts := options.UpdateOne().SetUpsert(true)

	result, err := m.workersCol.UpdateOne(ctx, filter, update, opts)
	if err != nil {
		return err
	}

	if result != nil {
		logger.Log.Debug(
			"Worker registered - workerId: %s, matched: %d, modified: %d, upserted: %v",
			m.workerID,
			result.MatchedCount(),
			result.ModifiedCount(),
			result.UpsertedID() != nil,
		)
	}

	return nil
}

func (m *manager) heartbeatLoop(runCtx context.Context) {
	defer m.heartbeatWG.Done()

	ticker := time.NewTicker(m.config.HeartbeatInterval)
	defer ticker.Stop()

	lastSuccess := time.Now()

	for {
		select {
		case <-runCtx.Done():
			logger.Log.Debug("Heartbeat loop stopped")
			return
		case <-ticker.C:
			m.runHeartbeatTick(runCtx, &lastSuccess)
		}
	}
}

func (m *manager) runHeartbeatTick(runCtx context.Context, lastSuccess *time.Time) {
	ctx, cancel := context.WithTimeout(runCtx, 5*time.Second)
	defer cancel()

	evicted, err := m.sendHeartbeat(ctx)
	if err != nil {
		if runCtx.Err() != nil {
			return
		}
		logger.Log.Error("Failed to send heartbeat: %v", err)
		m.handleHeartbeatFailure(*lastSuccess)
		return
	}

	*lastSuccess = time.Now()
	if evicted {
		logger.Log.Warn("Worker eviction detected during heartbeat; fencing all local partitions - workerId: %s", m.workerID)
		m.notifyHealth(false)
		m.fencePartitions(m.GetAssignedPartitions())
		if regErr := m.registerWorker(ctx); regErr != nil {
			logger.Log.Error("Failed to re-register evicted worker: %v", regErr)
			return
		}
		m.notifyHealth(true)
		return
	}

	lostPartitions, err := m.updatePartitionHeartbeats(ctx)
	if err != nil {
		if runCtx.Err() != nil {
			return
		}
		logger.Log.Error("Failed to update partition heartbeats: %v", err)
		return
	}
	if len(lostPartitions) > 0 {
		logger.Log.Warn("Lost ownership of partitions %v; fencing local streams - workerId: %s", lostPartitions, m.workerID)
		m.fencePartitions(lostPartitions)
	}

	m.notifyHealth(true)
}

func (m *manager) handleHeartbeatFailure(lastSuccess time.Time) {
	elapsed := time.Since(lastSuccess)
	if elapsed >= m.config.WorkerTimeout/2 {
		m.notifyHealth(false)
	}
	fenceThreshold := m.config.WorkerTimeout - m.config.HeartbeatInterval
	if fenceThreshold > 0 && elapsed >= fenceThreshold {
		if owned := m.GetAssignedPartitions(); len(owned) > 0 {
			logger.Log.Warn(
				"Heartbeat failure approaching workerTimeout (%v >= %v); proactively fencing partitions %v",
				elapsed, fenceThreshold, owned,
			)
			m.fencePartitions(owned)
		}
	}
}

func (m *manager) fencePartitions(partitionsToFence []int) {
	if len(partitionsToFence) == 0 {
		return
	}
	m.rebalanceMu.Lock()
	defer m.rebalanceMu.Unlock()

	if beforeRelease := m.getBeforeReleaseCallback(); beforeRelease != nil {
		beforeRelease(partitionsToFence)
	}

	fenceSet := make(map[int]struct{}, len(partitionsToFence))
	for _, p := range partitionsToFence {
		fenceSet[p] = struct{}{}
	}

	m.mu.Lock()
	remaining := make([]int, 0, len(m.assignedPartitions))
	for _, p := range m.assignedPartitions {
		if _, fenced := fenceSet[p]; !fenced {
			remaining = append(remaining, p)
		}
	}
	m.assignedPartitions = remaining
	m.mu.Unlock()
}

func (m *manager) sendHeartbeat(ctx context.Context) (evicted bool, err error) {
	filter := bson.M{fieldID: m.workerID}
	update := bson.M{
		opCurrentDate: bson.M{
			fieldLastHeartbeat: true,
		},
	}

	result, err := m.workersCol.UpdateOne(ctx, filter, update)
	if err != nil {
		return false, err
	}

	if result != nil && result.MatchedCount() == 0 {
		return true, nil
	}

	return false, nil
}

func (m *manager) updatePartitionHeartbeats(ctx context.Context) ([]int, error) {
	partitions := m.GetAssignedPartitions()
	if len(partitions) == 0 {
		return nil, nil
	}

	filter := bson.M{
		fieldID:       bson.M{opIn: partitions},
		fieldWorkerID: m.workerID,
	}
	update := bson.M{
		opCurrentDate: bson.M{
			fieldLastHeartbeat: true,
		},
	}

	result, err := m.partitionsCol.UpdateMany(ctx, filter, update)
	if err != nil {
		return nil, err
	}
	if result == nil || result.MatchedCount() >= int64(len(partitions)) {
		return nil, nil
	}

	// Some locally tracked partitions are no longer owned by this worker in MongoDB; find which ones.
	var lost []int
	for _, pid := range partitions {
		if !m.VerifyPartitionOwnership(ctx, pid) {
			lost = append(lost, pid)
		}
	}
	return lost, nil
}

func (m *manager) runRebalanceMonitor(runCtx context.Context) {
	defer m.monitorWG.Done()

	logger.Log.Debug("Starting worker changes monitoring")

	ticker := time.NewTicker(m.config.RebalanceCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-runCtx.Done():
			logger.Log.Debug("Stopping worker changes monitoring")
			return
		case <-ticker.C:
			m.triggerRebalanceIfNeeded(runCtx)
		}
	}
}

func (m *manager) triggerRebalanceIfNeeded(runCtx context.Context) {
	ctx, cancel := context.WithTimeout(runCtx, 30*time.Second)
	defer cancel()

	if err := m.cleanupDeadWorkers(ctx); err != nil {
		if runCtx.Err() != nil {
			return
		}
		logger.Log.Warn("Failed to cleanup dead workers during rebalance check: %v", err)
	}

	workerIndex, currentWorkerCount, err := m.determineWorkerPosition(ctx)
	if err != nil {
		if runCtx.Err() != nil {
			return
		}
		logger.Log.Error("Failed to determine worker position: %v", err)
		return
	}

	lastKnownWorkerCount := m.getLastKnownWorkerCount()
	needsRebalance := currentWorkerCount != lastKnownWorkerCount || m.assignmentDiffers(workerIndex, currentWorkerCount)

	if !needsRebalance {
		return
	}

	if currentWorkerCount != lastKnownWorkerCount {
		logger.Log.Debug("Worker count change detected - previousCount: %d, currentCount: %d", lastKnownWorkerCount, currentWorkerCount)
	} else {
		logger.Log.Debug("Retrying partition acquisition - workerCount: %d", currentWorkerCount)
	}

	if err := m.ResyncPartitions(ctx); err != nil {
		if runCtx.Err() == nil {
			logger.Log.Error("Failed to refresh partitions - workerCount: %d, error: %v", currentWorkerCount, err)
		}
	} else {
		logger.Log.Info("Successfully rebalanced partitions - workerCount: %d", currentWorkerCount)
		m.setLastKnownWorkerCount(currentWorkerCount)
	}
}

func (m *manager) assignmentDiffers(workerIndex, activeWorkers int) bool {
	currentPartitions := m.GetAssignedPartitions()
	expectedPartitions := m.calculateExpectedPartitionsForWorker(workerIndex, activeWorkers)

	if len(currentPartitions) != len(expectedPartitions) {
		return true
	}

	expectedSet := make(map[int]struct{}, len(expectedPartitions))
	for _, p := range expectedPartitions {
		expectedSet[p] = struct{}{}
	}
	for _, p := range currentPartitions {
		if _, ok := expectedSet[p]; !ok {
			return true
		}
	}
	return false
}

func (m *manager) AcquirePartitions(ctx context.Context) ([]int, error) {
	m.rebalanceMu.Lock()
	defer m.rebalanceMu.Unlock()

	return m.acquirePartitionsLocked(ctx)
}

func (m *manager) acquirePartitionsLocked(ctx context.Context) ([]int, error) {
	logger.Log.Debug("Starting partition acquisition - workerId: %s", m.workerID)

	if err := m.cleanupDeadWorkers(ctx); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		logger.Log.Error("Failed to cleanup dead workers: %v", err)
	}

	workerIndex, activeWorkers, err := m.determineWorkerPosition(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to determine worker position: %w", err)
	}

	expectedPartitions := m.calculateExpectedPartitionsForWorker(workerIndex, activeWorkers)
	acquiredPartitions := make([]int, 0, len(expectedPartitions))
	failedPartitions := make([]int, 0)

	for _, partitionID := range expectedPartitions {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := m.tryAcquireOrTakeoverPartitionWithRetry(ctx, partitionID); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			logger.Log.Debug("Failed to acquire partition %d after retries: %v", partitionID, err)
			failedPartitions = append(failedPartitions, partitionID)
			continue
		}
		acquiredPartitions = append(acquiredPartitions, partitionID)
		logger.Log.Debug("Successfully acquired partition %d - workerId: %s", partitionID, m.workerID)
	}

	if len(failedPartitions) > 0 {
		logger.Log.Debug("Failed to acquire some partitions - failed: %v, acquired: %v", failedPartitions, acquiredPartitions)
	}

	m.mu.Lock()
	m.assignedPartitions = slices.Clone(acquiredPartitions)
	m.mu.Unlock()

	if err := m.updateWorkerPartitions(ctx, acquiredPartitions); err != nil {
		logger.Log.Error("Failed to update worker partitions: %v", err)
	}

	return acquiredPartitions, nil
}

func (m *manager) calculateExpectedPartitionsForWorker(workerIndex, activeWorkers int) []int {
	if activeWorkers <= 0 {
		activeWorkers = 1
	}
	if workerIndex < 0 {
		return nil
	}

	totalPartitions := m.config.TotalPartition
	partitionsPerWorker := totalPartitions / activeWorkers
	extraPartitions := totalPartitions % activeWorkers

	startPartition := workerIndex * partitionsPerWorker
	endPartition := startPartition + partitionsPerWorker

	if workerIndex < extraPartitions {
		startPartition += workerIndex
		endPartition += workerIndex + 1
	} else {
		startPartition += extraPartitions
		endPartition += extraPartitions
	}

	expectedPartitions := make([]int, 0, max(0, endPartition-startPartition))
	for i := startPartition; i < endPartition && i < totalPartitions; i++ {
		expectedPartitions = append(expectedPartitions, i)
	}
	return expectedPartitions
}

func (m *manager) cleanupDeadWorkers(ctx context.Context) error {
	serverTime, err := m.getServerTime(ctx)
	if err != nil {
		logger.Log.Warn("Failed to get server time for cleanup, falling back to local time: %v", err)
		serverTime = time.Now()
	}

	cutoff := serverTime.Add(-m.config.WorkerTimeout)
	filter := bson.M{fieldLastHeartbeat: bson.M{opLT: cutoff}}
	cursor, err := m.workersCol.Find(ctx, filter)
	if err != nil {
		return err
	}
	defer func() {
		_ = cursor.Close(ctx)
	}()

	var deadWorkerIDs []string
	for cursor.Next(ctx) {
		var worker WorkerInfo
		if err := cursor.Decode(&worker); err != nil {
			continue
		}
		deadWorkerIDs = append(deadWorkerIDs, worker.ID)
	}
	if err := cursor.Err(); err != nil {
		return err
	}

	if len(deadWorkerIDs) > 0 {
		logger.Log.Debug("Found dead workers, cleaning up - workerIds: %v, cutoff: %v", deadWorkerIDs, cutoff)

		// Include lastHeartbeat < cutoff atomically so a recovering worker's fresh locks are never deleted.
		partitionFilter := bson.M{
			fieldWorkerID:      bson.M{opIn: deadWorkerIDs},
			fieldLastHeartbeat: bson.M{opLT: cutoff},
		}
		if partitionResult, err := m.partitionsCol.DeleteMany(ctx, partitionFilter); err != nil {
			logger.Log.Error("Failed to release dead worker partitions: %v", err)
		} else if partitionResult != nil {
			logger.Log.Debug("Released %d partitions from dead workers", partitionResult.DeletedCount())
		}

		workerFilter := bson.M{
			fieldID:            bson.M{opIn: deadWorkerIDs},
			fieldLastHeartbeat: bson.M{opLT: cutoff},
		}
		if workerResult, err := m.workersCol.DeleteMany(ctx, workerFilter); err != nil {
			logger.Log.Error("Failed to delete dead workers: %v", err)
		} else if workerResult != nil {
			logger.Log.Debug("Deleted %d dead workers", workerResult.DeletedCount())
		}
	}

	if err := m.cleanupOrphanPartitions(ctx); err != nil {
		logger.Log.Error("Failed to cleanup orphan partitions: %v", err)
	}

	return nil
}

// cleanupOrphanPartitions reads partitions BEFORE active workers so any worker that registers
// and acquires a partition concurrently is guaranteed to appear in activeWorkerIDs, and deletes
// each orphan conditionally by both (_id, workerId) so live takeovers are never deleted.
func (m *manager) cleanupOrphanPartitions(ctx context.Context) error {
	partitionsCursor, err := m.partitionsCol.Find(ctx, bson.M{})
	if err != nil {
		return err
	}
	defer func() {
		_ = partitionsCursor.Close(ctx)
	}()

	var assignments []Assignment
	for partitionsCursor.Next(ctx) {
		var assignment Assignment
		if err := partitionsCursor.Decode(&assignment); err != nil {
			continue
		}
		assignments = append(assignments, assignment)
	}
	if err := partitionsCursor.Err(); err != nil {
		return err
	}

	if len(assignments) == 0 {
		return nil
	}

	activeWorkersCursor, err := m.workersCol.Find(ctx, bson.M{})
	if err != nil {
		return err
	}
	defer func() {
		_ = activeWorkersCursor.Close(ctx)
	}()

	activeWorkerIDs := make(map[string]struct{})
	for activeWorkersCursor.Next(ctx) {
		var worker WorkerInfo
		if err := activeWorkersCursor.Decode(&worker); err != nil {
			continue
		}
		activeWorkerIDs[worker.ID] = struct{}{}
	}
	if err := activeWorkersCursor.Err(); err != nil {
		return err
	}

	for _, assignment := range assignments {
		if _, ok := activeWorkerIDs[assignment.WorkerID]; ok {
			continue
		}
		orphanFilter := bson.M{
			fieldID:       assignment.PartitionID,
			fieldWorkerID: assignment.WorkerID,
		}
		if _, err := m.partitionsCol.DeleteOne(ctx, orphanFilter); err != nil {
			logger.Log.Error("Failed to delete orphan partition %d: %v", assignment.PartitionID, err)
			return err
		}
	}

	return nil
}

// determineWorkerPosition queries the sorted active workers list once and returns this worker's
// zero-based index along with the total active worker count from the same snapshot.
func (m *manager) determineWorkerPosition(ctx context.Context) (workerIndex, activeWorkers int, err error) {
	b := backoff.New(backoff.DefaultConfig)

	for {
		serverTime, srvErr := m.getServerTime(ctx)
		if srvErr != nil {
			logger.Log.Warn("Failed to get server time for worker position, falling back to local time: %v", srvErr)
			serverTime = time.Now()
		}

		cutoff := serverTime.Add(-m.config.WorkerTimeout)
		filter := bson.M{fieldLastHeartbeat: bson.M{"$gte": cutoff}}
		opts := options.Find().SetSort(bson.D{{Key: fieldID, Value: 1}})

		cursor, findErr := m.workersCol.Find(ctx, filter, opts)
		if findErr != nil {
			return -1, 0, findErr
		}

		var allWorkers []string
		index := -1
		total := 0

		for cursor.Next(ctx) {
			var worker WorkerInfo
			if decErr := cursor.Decode(&worker); decErr != nil {
				_ = cursor.Close(ctx)
				return -1, 0, decErr
			}

			allWorkers = append(allWorkers, worker.ID)
			if worker.ID == m.workerID {
				index = total
			}
			total++
		}
		cursorErr := cursor.Err()
		_ = cursor.Close(ctx)
		if cursorErr != nil {
			return -1, 0, cursorErr
		}

		if index >= 0 {
			return index, total, nil
		}

		attempts := b.Attempts()
		logger.Log.Warn(
			"Worker not found in active workers list, retrying - myWorkerId: %s, allActiveWorkers: %v, attempt: %d/%d",
			m.workerID,
			allWorkers,
			attempts+1,
			b.Config.MaxRetries,
		)

		if evicted, hbErr := m.sendHeartbeat(ctx); hbErr != nil {
			logger.Log.Error("Failed to send heartbeat during worker position retry: %v", hbErr)
		} else if evicted {
			if regErr := m.registerWorker(ctx); regErr != nil {
				logger.Log.Error("Failed to re-register worker during worker position retry: %v", regErr)
			}
		}

		if sleepErr := b.Sleep(ctx); sleepErr != nil {
			if errors.Is(sleepErr, backoff.ErrMaxRetriesExceeded) {
				logger.Log.Error("Worker not found in active workers list after %d attempts - myWorkerId: %s", attempts, m.workerID)
				return -1, 0, fmt.Errorf("worker not found in active workers list after %d attempts", attempts)
			}
			return -1, 0, sleepErr
		}
	}
}

func (m *manager) tryAcquireOrTakeoverPartitionWithRetry(ctx context.Context, partitionID int) error {
	const (
		maxRetries = 3
		retryDelay = 200 * time.Millisecond
	)

	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		err := m.tryAcquireOrTakeoverPartition(ctx, partitionID)
		if err == nil {
			return nil
		}
		lastErr = err

		if attempt == maxRetries {
			break
		}

		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}

	return fmt.Errorf("failed to acquire partition %d after %d attempts: %w", partitionID, maxRetries, lastErr)
}

func (m *manager) tryAcquireOrTakeoverPartition(ctx context.Context, partitionID int) error {
	serverTime, err := m.getServerTime(ctx)
	if err != nil {
		logger.Log.Warn("Failed to get server time for partition acquisition, falling back to local time: %v", err)
		serverTime = time.Now()
	}

	cutoff := serverTime.Add(-m.config.WorkerTimeout)

	filter := bson.M{
		fieldID: partitionID,
		"$or": []bson.M{
			{fieldLastHeartbeat: bson.M{opLT: cutoff}},
			{fieldWorkerID: m.workerID},
		},
	}

	update := bson.M{
		opSet: bson.M{
			"partitionId": partitionID,
			fieldWorkerID: m.workerID,
		},
		opCurrentDate: bson.M{
			"assignedAt":       true,
			fieldLastHeartbeat: true,
		},
	}
	opts := options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)

	var result Assignment
	err = m.partitionsCol.FindOneAndUpdate(ctx, filter, update, opts).Decode(&result)
	if err != nil {
		// When another active worker owns _id=partitionID, the filter misses and upsert hits E11000.
		if errors.Is(err, mongo.ErrNoDocuments) || mongo.IsDuplicateKeyError(err) {
			logger.Log.Debug("Partition %d is owned by another active worker", partitionID)
			return fmt.Errorf("partition %d is already owned by another active worker", partitionID)
		}
		return fmt.Errorf("failed to acquire partition %d: %w", partitionID, err)
	}

	if result.WorkerID == m.workerID {
		logger.Log.Debug("Successfully acquired partition %d", partitionID)
		return nil
	}

	return fmt.Errorf("partition %d was acquired by another worker during operation", partitionID)
}

func (m *manager) releasePartition(ctx context.Context, partitionID int) error {
	filter := bson.M{
		fieldID:       partitionID,
		fieldWorkerID: m.workerID,
	}

	result, err := m.partitionsCol.DeleteOne(ctx, filter)
	if err != nil {
		return fmt.Errorf("failed to release partition %d: %w", partitionID, err)
	}

	if result != nil && result.DeletedCount() == 0 {
		logger.Log.Warn("Partition was not owned by this worker during release - partition %d, workerId: %s", partitionID, m.workerID)
	} else {
		logger.Log.Debug("Successfully released partition %d - workerId: %s", partitionID, m.workerID)
	}

	return nil
}

func (m *manager) updateWorkerPartitions(ctx context.Context, partitions []int) error {
	filter := bson.M{fieldID: m.workerID}
	update := bson.M{
		opSet: bson.M{
			"assignedPartitions": partitions,
		},
		opCurrentDate: bson.M{
			fieldLastHeartbeat: true,
		},
	}

	_, err := m.workersCol.UpdateOne(ctx, filter, update)
	if err != nil {
		logger.Log.Error("Failed to update worker partitions - workerId: %s, partitions: %v, error: %v", m.workerID, partitions, err)
		return err
	}
	return nil
}

// ResyncPartitions performs a split-brain-free rebalance:
// 1) Stops local stream workers and flushes checkpoints for surrendered partitions BEFORE releasing their locks in MongoDB.
// 2) Acquires newly expected partitions in MongoDB.
// 3) Starts local stream workers for the new assignment set.
func (m *manager) ResyncPartitions(ctx context.Context) error {
	m.rebalanceMu.Lock()
	defer m.rebalanceMu.Unlock()

	if err := m.cleanupDeadWorkers(ctx); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		logger.Log.Error("Failed to cleanup dead workers during resync: %v", err)
	}

	workerIndex, activeWorkers, err := m.determineWorkerPosition(ctx)
	if err != nil {
		return fmt.Errorf("failed to determine worker position: %w", err)
	}

	expectedPartitions := m.calculateExpectedPartitionsForWorker(workerIndex, activeWorkers)
	expectedSet := make(map[int]struct{}, len(expectedPartitions))
	for _, p := range expectedPartitions {
		expectedSet[p] = struct{}{}
	}

	currentPartitions := m.GetAssignedPartitions()
	var partitionsToRelease []int
	for _, p := range currentPartitions {
		if _, keep := expectedSet[p]; !keep {
			partitionsToRelease = append(partitionsToRelease, p)
		}
	}

	// Step 1: Stop local streams and flush checkpoints BEFORE deleting MongoDB ownership locks.
	if len(partitionsToRelease) > 0 {
		if beforeRelease := m.getBeforeReleaseCallback(); beforeRelease != nil {
			beforeRelease(partitionsToRelease)
		}

		logger.Log.Debug("Releasing surrendered partitions from MongoDB - partitionsToRelease: %v", partitionsToRelease)
		for _, partitionID := range partitionsToRelease {
			if err := ctx.Err(); err != nil {
				return err
			}
			if relErr := m.releasePartition(ctx, partitionID); relErr != nil {
				logger.Log.Error("Failed to release partition from MongoDB - partition %d, error: %v", partitionID, relErr)
			}
		}

		remaining := make([]int, 0, len(currentPartitions))
		for _, p := range currentPartitions {
			if _, keep := expectedSet[p]; keep {
				remaining = append(remaining, p)
			}
		}
		m.mu.Lock()
		m.assignedPartitions = remaining
		m.mu.Unlock()
	}

	// Step 2: Acquire all expected partitions. Abort without clobbering state if ctx is canceled/expired.
	acquiredPartitions := make([]int, 0, len(expectedPartitions))
	for _, partitionID := range expectedPartitions {
		if err := ctx.Err(); err != nil {
			return err
		}
		if acqErr := m.tryAcquireOrTakeoverPartitionWithRetry(ctx, partitionID); acqErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			logger.Log.Debug("Failed to acquire partition %d during resync: %v", partitionID, acqErr)
			continue
		}
		acquiredPartitions = append(acquiredPartitions, partitionID)
	}

	m.mu.Lock()
	m.assignedPartitions = slices.Clone(acquiredPartitions)
	m.mu.Unlock()

	if err := m.updateWorkerPartitions(ctx, acquiredPartitions); err != nil {
		logger.Log.Error("Failed to update worker partitions after resync: %v", err)
	}

	// Step 3: Notify stream layer to start newly acquired partitions.
	if callback := m.getPartitionsChangedCallback(); callback != nil {
		callback(acquiredPartitions)
	}

	return nil
}

func (m *manager) VerifyPartitionOwnership(ctx context.Context, partitionID int) bool {
	if m.partitionsCol == nil {
		return false
	}
	var assignment Assignment
	if err := m.partitionsCol.FindOne(ctx, bson.M{fieldID: partitionID}).Decode(&assignment); err != nil {
		logger.Log.Debug("Partition assignment not found - partitionId: %d, error: %v", partitionID, err)
		return false
	}
	owned := assignment.WorkerID == m.workerID
	if !owned {
		logger.Log.Debug("Partition owned by different worker - partitionId: %d, owner: %s, current: %s",
			partitionID, assignment.WorkerID, m.workerID)
	}
	return owned
}

func (m *manager) GetAssignedPartitions() []int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Clone(m.assignedPartitions)
}

func (m *manager) SetBeforeReleaseCallback(callback func(partitionsToRelease []int)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onBeforeRelease = callback
}

func (m *manager) getBeforeReleaseCallback() func(partitionsToRelease []int) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.onBeforeRelease
}

func (m *manager) SetPartitionsChangedCallback(callback func(newPartitions []int)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onPartitionsChanged = callback
}

func (m *manager) getPartitionsChangedCallback() func(newPartitions []int) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.onPartitionsChanged
}

func (m *manager) SetHealthCallback(callback func(healthy bool)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onHealthChange = callback
}

func (m *manager) notifyHealth(healthy bool) {
	m.mu.RLock()
	cb := m.onHealthChange
	m.mu.RUnlock()
	if cb != nil {
		cb(healthy)
	}
}

func (m *manager) setLastKnownWorkerCount(count int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastKnownWorkerCount = count
}

func (m *manager) getLastKnownWorkerCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.lastKnownWorkerCount
}

func (m *manager) ReleasePartitions(ctx context.Context) error {
	if m.partitionsCol == nil {
		return nil
	}

	partitions := m.GetAssignedPartitions()
	logger.Log.Debug("Releasing all partitions - localCount: %d, partitions: %v", len(partitions), partitions)

	filter := bson.M{fieldWorkerID: m.workerID}
	result, err := m.partitionsCol.DeleteMany(ctx, filter)
	if err != nil {
		return err
	}

	m.mu.Lock()
	m.assignedPartitions = nil
	m.mu.Unlock()

	if result != nil {
		logger.Log.Debug("Released %d partitions from MongoDB", result.DeletedCount())
	}

	if m.workersCol == nil {
		return nil
	}
	return m.updateWorkerPartitions(ctx, []int{})
}

func (m *manager) getServerTime(ctx context.Context) (time.Time, error) {
	db := m.client.Database(m.database)

	var resp struct {
		LocalTime time.Time `bson:"localTime"`
	}
	primaryOpts := options.RunCmd().SetReadPreference(readpref.Primary())

	if err := db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}, primaryOpts).Decode(&resp); err == nil && !resp.LocalTime.IsZero() {
		return resp.LocalTime, nil
	}

	if err := db.RunCommand(ctx, bson.D{{Key: "isMaster", Value: 1}}, primaryOpts).Decode(&resp); err == nil && !resp.LocalTime.IsZero() {
		return resp.LocalTime, nil
	}

	return time.Time{}, errors.New("server did not return localTime in hello/isMaster response")
}

func (m *manager) Stop(ctx context.Context) error {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return nil
	}
	m.stopped = true
	wasRunning := m.isRunning
	m.isRunning = false
	hbCancel := m.heartbeatCancel
	m.heartbeatCancel = nil
	monCancel := m.monitorCancel
	m.monitorCancel = nil
	m.mu.Unlock()

	if monCancel != nil {
		monCancel()
	}
	if hbCancel != nil {
		hbCancel()
	}

	if !wasRunning {
		return nil
	}

	done := make(chan struct{})
	go func() {
		m.monitorWG.Wait()
		m.heartbeatWG.Wait()
		close(done)
	}()

	waitTimer := time.NewTimer(15 * time.Second)
	select {
	case <-done:
		waitTimer.Stop()
		logger.Log.Debug("Heartbeat and monitor loops stopped gracefully")
	case <-waitTimer.C:
		logger.Log.Warn("Timeout waiting for background loops to stop")
	case <-ctx.Done():
		waitTimer.Stop()
		logger.Log.Warn("Context cancelled while waiting for background loops to stop")
	}

	const (
		maxRetries = 3
		retryDelay = 2 * time.Second
	)
	var releaseErr error

retryLoop:
	for attempt := 1; attempt <= maxRetries; attempt++ {
		releaseErr = m.ReleasePartitions(ctx)
		if releaseErr == nil {
			logger.Log.Debug("Successfully released all partitions on attempt %d", attempt)
			break
		}

		if attempt < maxRetries {
			logger.Log.Warn("Failed to release partitions (attempt %d/%d), retrying in %v: %v",
				attempt, maxRetries, retryDelay, releaseErr)
			timer := time.NewTimer(retryDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				logger.Log.Error("Context cancelled during partition release retry")
				break retryLoop
			case <-timer.C:
			}
		} else {
			logger.Log.Error("Failed to release partitions after %d attempts: %v", maxRetries, releaseErr)
		}
	}

	if m.workersCol != nil {
		if _, err := m.workersCol.DeleteOne(ctx, bson.M{fieldID: m.workerID}); err != nil {
			logger.Log.Error("Failed to unregister worker: %v", err)
		}
	}

	logger.Log.Info("Partition manager stopped")
	return releaseErr
}
