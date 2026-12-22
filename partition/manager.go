package partition

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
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
	fieldID              = "_id"
	fieldJoinedAt        = "joinedAt"
	fieldLastHeartbeat   = "lastHeartbeat"
	fieldReleasedEpoch   = "releasedEpoch"
	fieldReleasedAt      = "releasedAt"
	fieldLastClusterTime = "lastClusterTime"
	opSet                = "$set"
	opCurrentDate        = "$currentDate"
	opLT                 = "$lt"
	opGTE                = "$gte"

	barrierPollInterval = 200 * time.Millisecond
	barrierPruneEvery   = time.Second
)

// Topology represents a point-in-time snapshot of the consumer group membership.
// Each active member owns exactly one Change Stream slot (MemberIndex out of TotalMembers).
type Topology struct {
	MemberID     string
	MemberIDs    []string
	Epoch        uint64
	MemberIndex  int
	TotalMembers int
}

// IsValid reports whether the topology contains this member with a non-zero epoch.
func (t Topology) IsValid() bool {
	return t.Epoch != 0 && t.TotalMembers > 0 && t.MemberIndex >= 0 && t.MemberIndex < t.TotalMembers
}

// Equal reports whether two topologies represent the exact same membership assignment.
func (t Topology) Equal(other Topology) bool {
	return t.Epoch == other.Epoch &&
		t.MemberIndex == other.MemberIndex &&
		t.TotalMembers == other.TotalMembers &&
		t.MemberID == other.MemberID &&
		slices.Equal(t.MemberIDs, other.MemberIDs)
}

// ComputeTopologyEpoch computes a deterministic non-zero 63-bit epoch from the sorted list of active member IDs.
// Masking to 63 bits guarantees every epoch marshals cleanly into BSON's signed int64 type.
func ComputeTopologyEpoch(sortedMemberIDs []string) uint64 {
	if len(sortedMemberIDs) == 0 {
		return 0
	}
	h := fnv.New64a()
	for _, id := range sortedMemberIDs {
		_, _ = h.Write([]byte(id))
		_, _ = h.Write([]byte{0})
	}
	sum := h.Sum64() & math.MaxInt64
	if sum == 0 {
		return 1
	}
	return sum
}

// HasDepartedMember reports whether any member ID present in prevSorted is absent from nextSorted.
// Both slices must be sorted in ascending order.
func HasDepartedMember(prevSorted, nextSorted []string) bool {
	if len(prevSorted) == 0 {
		return false
	}
	for _, id := range prevSorted {
		if _, found := slices.BinarySearch(nextSorted, id); !found {
			return true
		}
	}
	return false
}

// MemberInfo is persisted per active worker in the membership collection.
type MemberInfo struct {
	JoinedAt        time.Time      `bson:"joinedAt"`
	LastHeartbeat   time.Time      `bson:"lastHeartbeat"`
	ReleasedAt      time.Time      `bson:"releasedAt,omitempty"`
	ID              string         `bson:"_id"`
	LastClusterTime bson.Timestamp `bson:"lastClusterTime,omitempty"`
	ReleasedEpoch   uint64         `bson:"releasedEpoch,omitempty"`
}

// Manager coordinates dynamic consumer-group membership, heartbeats, dead-member pruning,
// proactive heartbeat fencing, and two-phase release barriers.
type Manager interface {
	Initialize(ctx context.Context) error
	StartMonitor()
	StopMonitor()
	CurrentTopology(ctx context.Context) (Topology, error)
	MarkReleased(ctx context.Context, epoch uint64, lastClusterTime bson.Timestamp) error
	WaitAllReleased(ctx context.Context, target Topology) (allReleased bool, topologyChanged bool, err error)
	SetTopologyChangedCallback(callback func(topo Topology))
	SetFenceCallback(callback func())
	SetHealthCallback(callback func(healthy bool))
	GetTopology() Topology
	Stop(ctx context.Context) error
}

type manager struct {
	workersCol        connection.Collection
	client            connection.Client
	heartbeatCancel   context.CancelFunc
	monitorCancel     context.CancelFunc
	triggerMonitorCh  chan struct{}
	onTopologyChanged func(topo Topology)
	onFence           func()
	onHealthChange    func(healthy bool)
	workerID          string
	database          string
	config            config.PartitionConfig
	currentTopo       Topology
	lastMemberIDs     []string
	departureAt       time.Time
	heartbeatWG       sync.WaitGroup
	monitorWG         sync.WaitGroup
	mu                sync.RWMutex
	isRunning         bool
	monitorStarted    bool
	fenced            bool
	stopped           bool
}

func NewManager(workerID string, client connection.Client, database string, cfg config.PartitionConfig) Manager {
	return &manager{
		workerID:         workerID,
		client:           client,
		database:         database,
		config:           cfg,
		triggerMonitorCh: make(chan struct{}, 1),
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

	if err := m.createIndexes(ctx); err != nil {
		return fmt.Errorf("failed to create membership indexes: %w", err)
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

	m.heartbeatWG.Add(1)
	go m.heartbeatLoop(hbCtx)

	logger.Log.Info(
		"Membership manager initialized - workerId: %s, consumerGroup: %s",
		m.workerID,
		m.config.ConsumerGroup,
	)
	return nil
}

// StartMonitor launches the background topology monitor loop. Call this only after
// initial bootstrap and callback wiring have completed.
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

	go m.runTopologyMonitor(monCtx)
}

// StopMonitor stops the topology monitor loop and waits for it to exit.
func (m *manager) StopMonitor() {
	m.mu.Lock()
	cancel := m.monitorCancel
	m.monitorCancel = nil
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	m.monitorWG.Wait()
}

func (m *manager) getCollectionName(baseName string) string {
	return fmt.Sprintf("%s_%s", baseName, m.config.ConsumerGroup)
}

func (m *manager) triggerMonitor() {
	select {
	case m.triggerMonitorCh <- struct{}{}:
	default:
	}
}

func (m *manager) createIndexes(ctx context.Context) error {
	workerIndexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: fieldLastHeartbeat, Value: 1}},
			Options: options.Index().SetName("lastHeartbeat_1"),
		},
	}
	_, err := m.workersCol.Indexes().CreateMany(ctx, workerIndexes)
	return err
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

	filter := bson.M{fieldID: m.workerID}
	update := bson.M{
		opSet: bson.M{
			fieldJoinedAt:      serverTime,
			fieldLastHeartbeat: serverTime,
			fieldReleasedEpoch: uint64(0),
		},
	}
	opts := options.UpdateOne().SetUpsert(true)
	_, err = m.workersCol.UpdateOne(ctx, filter, update, opts)
	return err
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
		logger.Log.Warn("Worker eviction detected during heartbeat; fencing local stream - workerId: %s", m.workerID)
		m.notifyHealth(false)
		m.fenceLocalWorker()
		if regErr := m.registerWorker(ctx); regErr != nil {
			logger.Log.Error("Failed to re-register evicted worker: %v", regErr)
			return
		}
		m.clearFenced()
		m.triggerMonitor()
		m.notifyHealth(true)
		return
	}

	if m.clearFenced() {
		m.triggerMonitor()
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
		logger.Log.Warn(
			"Heartbeat failure approaching workerTimeout (%v >= %v); proactively fencing worker %s",
			elapsed, fenceThreshold, m.workerID,
		)
		m.fenceLocalWorker()
	}
}

func (m *manager) fenceLocalWorker() {
	m.mu.Lock()
	alreadyFenced := m.fenced
	m.fenced = true
	m.currentTopo = Topology{}
	fenceCB := m.onFence
	m.mu.Unlock()

	if !alreadyFenced && fenceCB != nil {
		fenceCB()
	}
}

func (m *manager) clearFenced() bool {
	m.mu.Lock()
	wasFenced := m.fenced
	m.fenced = false
	m.mu.Unlock()
	return wasFenced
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

func (m *manager) runTopologyMonitor(runCtx context.Context) {
	defer m.monitorWG.Done()

	logger.Log.Debug("Starting membership topology monitor")
	ticker := time.NewTicker(m.config.RebalanceCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-runCtx.Done():
			logger.Log.Debug("Stopping membership topology monitor")
			return
		case <-m.triggerMonitorCh:
			m.pollAndNotifyTopology(runCtx)
		case <-ticker.C:
			m.pollAndNotifyTopology(runCtx)
		}
	}
}

func (m *manager) pollAndNotifyTopology(runCtx context.Context) {
	ctx, cancel := context.WithTimeout(runCtx, 30*time.Second)
	defer cancel()

	topo, err := m.CurrentTopology(ctx)
	if err != nil {
		if runCtx.Err() == nil {
			logger.Log.Error("Failed to refresh membership topology: %v", err)
		}
		return
	}

	m.mu.Lock()
	if m.fenced {
		m.mu.Unlock()
		return
	}
	changed := !m.currentTopo.Equal(topo)
	if changed {
		if HasDepartedMember(m.lastMemberIDs, topo.MemberIDs) {
			m.departureAt = time.Now()
		}
		m.lastMemberIDs = slices.Clone(topo.MemberIDs)
		m.currentTopo = topo
	}
	cb := m.onTopologyChanged
	m.mu.Unlock()

	if changed {
		logger.Log.Info(
			"Membership topology changed - epoch: %d, memberIndex: %d/%d, members: %d",
			topo.Epoch, topo.MemberIndex, topo.TotalMembers, len(topo.MemberIDs),
		)
		if cb != nil {
			cb(topo)
		}
	}
}

// CurrentTopology prunes expired workers, reads the sorted active member list, and builds this worker's Topology.
func (m *manager) CurrentTopology(ctx context.Context) (Topology, error) {
	if err := m.pruneDeadWorkers(ctx); err != nil && ctx.Err() != nil {
		return Topology{}, err
	}

	b := backoff.New(backoff.DefaultConfig)
	for {
		members, err := m.listActiveMembers(ctx)
		if err != nil {
			return Topology{}, err
		}

		topo := buildTopology(m.workerID, members)
		if topo.IsValid() {
			return topo, nil
		}

		if evicted, hbErr := m.sendHeartbeat(ctx); hbErr != nil {
			logger.Log.Error("Failed to send heartbeat while refreshing topology: %v", hbErr)
		} else if evicted {
			if regErr := m.registerWorker(ctx); regErr != nil {
				logger.Log.Error("Failed to re-register worker while refreshing topology: %v", regErr)
			}
		}

		attempts := b.Attempts()
		if sleepErr := b.Sleep(ctx); sleepErr != nil {
			if errors.Is(sleepErr, backoff.ErrMaxRetriesExceeded) {
				return Topology{}, fmt.Errorf("worker %s not found in active membership after %d attempts", m.workerID, attempts)
			}
			return Topology{}, sleepErr
		}
	}
}

func (m *manager) pruneDeadWorkers(ctx context.Context) error {
	serverTime, err := m.getServerTime(ctx)
	if err != nil {
		logger.Log.Warn("Failed to get server time for dead-worker cleanup, falling back to local time: %v", err)
		serverTime = time.Now()
	}

	cutoff := serverTime.Add(-m.config.WorkerTimeout)
	filter := bson.M{fieldLastHeartbeat: bson.M{opLT: cutoff}}
	result, err := m.workersCol.DeleteMany(ctx, filter)
	if err != nil {
		logger.Log.Warn("Failed to prune dead workers: %v", err)
		return err
	}
	if result != nil && result.DeletedCount() > 0 {
		logger.Log.Info("Pruned %d expired worker(s) from membership", result.DeletedCount())
	}
	return nil
}

func (m *manager) listActiveMembers(ctx context.Context) ([]MemberInfo, error) {
	serverTime, err := m.getServerTime(ctx)
	if err != nil {
		logger.Log.Warn("Failed to get server time for active members, falling back to local time: %v", err)
		serverTime = time.Now()
	}

	cutoff := serverTime.Add(-m.config.WorkerTimeout)
	filter := bson.M{fieldLastHeartbeat: bson.M{opGTE: cutoff}}
	opts := options.Find().SetSort(bson.D{{Key: fieldID, Value: 1}})

	cursor, err := m.workersCol.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = cursor.Close(ctx)
	}()

	var members []MemberInfo
	for cursor.Next(ctx) {
		var member MemberInfo
		if decErr := cursor.Decode(&member); decErr != nil {
			return nil, decErr
		}
		members = append(members, member)
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	return members, nil
}

func buildTopology(selfID string, sortedMembers []MemberInfo) Topology {
	ids := make([]string, 0, len(sortedMembers))
	idx := -1
	for i, member := range sortedMembers {
		ids = append(ids, member.ID)
		if member.ID == selfID {
			idx = i
		}
	}
	return Topology{
		Epoch:        ComputeTopologyEpoch(ids),
		MemberID:     selfID,
		MemberIDs:    ids,
		MemberIndex:  idx,
		TotalMembers: len(ids),
	}
}

// MarkReleased records that this worker has stopped any prior-epoch Change Stream, drained
// in-flight events, flushed its checkpoint, and is ready to enter target epoch.
func (m *manager) MarkReleased(ctx context.Context, epoch uint64, lastClusterTime bson.Timestamp) error {
	if epoch == 0 {
		return nil
	}
	setFields := bson.M{
		fieldReleasedEpoch: epoch,
	}
	if lastClusterTime != (bson.Timestamp{}) {
		setFields[fieldLastClusterTime] = lastClusterTime
	}
	filter := bson.M{fieldID: m.workerID}
	update := bson.M{
		opSet: setFields,
		opCurrentDate: bson.M{
			fieldReleasedAt:    true,
			fieldLastHeartbeat: true,
		},
	}

	b := backoff.New(backoff.FastConfig)
	for {
		res, err := m.workersCol.UpdateOne(ctx, filter, update)
		if err == nil {
			if res != nil && res.MatchedCount() == 0 {
				// Worker doc disappeared (e.g. brief eviction); re-register and mark released.
				if regErr := m.registerWorker(ctx); regErr != nil {
					return regErr
				}
				continue
			}
			return nil
		}
		if sleepErr := b.Sleep(ctx); sleepErr != nil {
			if errors.Is(sleepErr, backoff.ErrMaxRetriesExceeded) {
				return fmt.Errorf("mark released epoch %d: %w", epoch, err)
			}
			return sleepErr
		}
	}
}

// WaitAllReleased blocks until every active member in target has published ReleasedEpoch == target.Epoch
// (and any configured RebalanceDelay after a peer departure has elapsed), or returns topologyChanged=true
// immediately if the live membership shifts to a newer epoch.
func (m *manager) WaitAllReleased(ctx context.Context, target Topology) (allReleased, topologyChanged bool, err error) {
	if !target.IsValid() {
		return false, true, nil
	}

	ticker := time.NewTicker(barrierPollInterval)
	defer ticker.Stop()

	lastPrune := time.Time{}
	for {
		if time.Since(lastPrune) >= barrierPruneEvery {
			_ = m.pruneDeadWorkers(ctx)
			lastPrune = time.Now()
		}

		members, listErr := m.listActiveMembers(ctx)
		if listErr != nil {
			if ctx.Err() != nil {
				return false, false, ctx.Err()
			}
			logger.Log.Warn("Failed to poll release barrier for epoch %d: %v", target.Epoch, listErr)
		} else {
			observed := buildTopology(m.workerID, members)
			if !observed.IsValid() || observed.Epoch != target.Epoch {
				return false, true, nil
			}
			if allMembersReleased(members, target.Epoch) {
				if waitDone, waitErr := m.waitDepartureDelayIfNeeded(ctx); waitErr != nil {
					return false, false, waitErr
				} else if waitDone {
					return true, false, nil
				}
			}
		}

		select {
		case <-ctx.Done():
			return false, false, ctx.Err()
		case <-ticker.C:
		}
	}
}

func allMembersReleased(members []MemberInfo, epoch uint64) bool {
	if len(members) == 0 {
		return false
	}
	for _, member := range members {
		if member.ReleasedEpoch != epoch {
			return false
		}
	}
	return true
}

func (m *manager) waitDepartureDelayIfNeeded(ctx context.Context) (bool, error) {
	if m.config.RebalanceDelay <= 0 {
		return true, nil
	}
	m.mu.RLock()
	depAt := m.departureAt
	m.mu.RUnlock()
	if depAt.IsZero() {
		return true, nil
	}
	remaining := m.config.RebalanceDelay - time.Since(depAt)
	if remaining <= 0 {
		return true, nil
	}

	timer := time.NewTimer(min(remaining, barrierPollInterval))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-timer.C:
		return false, nil
	}
}

func (m *manager) GetTopology() Topology {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := m.currentTopo
	out.MemberIDs = slices.Clone(m.currentTopo.MemberIDs)
	return out
}

func (m *manager) SetTopologyChangedCallback(callback func(topo Topology)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onTopologyChanged = callback
}

func (m *manager) SetFenceCallback(callback func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onFence = callback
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

	if wasRunning {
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
		case <-waitTimer.C:
			logger.Log.Warn("Timeout waiting for membership loops to stop")
		case <-ctx.Done():
			waitTimer.Stop()
			logger.Log.Warn("Context cancelled while waiting for membership loops to stop")
		}
	}

	if m.workersCol != nil {
		b := backoff.New(backoff.FastConfig)
		for {
			_, err := m.workersCol.DeleteOne(ctx, bson.M{fieldID: m.workerID})
			if err == nil {
				break
			}
			if sleepErr := b.Sleep(ctx); sleepErr != nil {
				logger.Log.Error("Failed to unregister worker %s: %v", m.workerID, err)
				return err
			}
		}
	}

	logger.Log.Info("Membership manager stopped - workerId: %s", m.workerID)
	return nil
}
