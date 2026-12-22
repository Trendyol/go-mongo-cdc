package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Trendyol/go-mongo-cdc/internal/backoff"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/Trendyol/go-mongo-cdc/mongo/connection"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

const (
	fieldID                 = "_id"
	fieldEpoch              = "epoch"
	fieldMemberIndex        = "memberIndex"
	fieldTotalMembers       = "totalMembers"
	fieldResumeToken        = "resumeToken"
	fieldLastClusterTime    = "lastClusterTime"
	fieldHandoffClusterTime = "handoffClusterTime"
	fieldUpdatedAt          = "updatedAt"
	fieldCreatedAt          = "createdAt"
	fieldGeneration         = "generation"
	fieldStartClusterTime   = "startClusterTime"
	fieldBoundaries         = "boundaries"
	fieldTotalChunks        = "totalChunks"
	fieldCompleted          = "completed"
	fieldChunkID            = "chunkId"
	fieldOwnerWorkerID      = "ownerWorkerId"
	fieldLeaseHeartbeat     = "leaseHeartbeat"
	fieldLastID             = "lastId"

	opSet         = "$set"
	opSetOnInsert = "$setOnInsert"
	opUnset       = "$unset"
	opCurrentDate = "$currentDate"
	opExists      = "$exists"
	opOr          = "$or"
	opLT          = "$lt"
)

// StreamState stores the cluster-wide epoch and safe handoff clusterTime across dynamic rebalances.
type StreamState struct {
	UpdatedAt          time.Time      `bson:"updatedAt"`
	ID                 string         `bson:"_id"`
	HandoffClusterTime bson.Timestamp `bson:"handoffClusterTime,omitempty"`
	Epoch              uint64         `bson:"epoch"`
	TotalMembers       int            `bson:"totalMembers"`
}

// SlotCheckpoint persists a single member slot's resumeToken and lastClusterTime for an epoch.
type SlotCheckpoint struct {
	UpdatedAt       time.Time      `bson:"updatedAt"`
	ID              string         `bson:"_id"`
	ResumeToken     []byte         `bson:"resumeToken,omitempty"`
	LastClusterTime bson.Timestamp `bson:"lastClusterTime,omitempty"`
	Epoch           uint64         `bson:"epoch"`
	MemberIndex     int            `bson:"memberIndex"`
	TotalMembers    int            `bson:"totalMembers"`
}

// BootstrapPlan persists the shared chunked _id-range snapshot plan for a consumer group.
type BootstrapPlan struct {
	CreatedAt        time.Time       `bson:"createdAt"`
	UpdatedAt        time.Time       `bson:"updatedAt"`
	ID               string          `bson:"_id"`
	Boundaries       []bson.RawValue `bson:"boundaries,omitempty"`
	StartClusterTime bson.Timestamp  `bson:"startClusterTime,omitempty"`
	Generation       uint64          `bson:"generation"`
	TotalChunks      int             `bson:"totalChunks"`
	Completed        bool            `bson:"completed"`
}

// BootstrapChunk tracks ownership lease, resume cursor, and completion for one _id-range chunk.
type BootstrapChunk struct {
	LeaseHeartbeat time.Time `bson:"leaseHeartbeat,omitempty"`
	UpdatedAt      time.Time `bson:"updatedAt"`
	LastID         any       `bson:"lastId,omitempty"`
	ID             string    `bson:"_id"`
	OwnerWorkerID  string    `bson:"ownerWorkerId,omitempty"`
	Generation     uint64    `bson:"generation"`
	ChunkID        int       `bson:"chunkId"`
	Completed      bool      `bson:"completed"`
}

// Manager persists dynamic stream state, per-slot checkpoints, and chunked bootstrap leases in MongoDB.
type Manager interface {
	GetStreamState(ctx context.Context) (*StreamState, error)
	InitStreamState(ctx context.Context, handoffTime bson.Timestamp) (*StreamState, error)
	AdvanceStreamEpoch(
		ctx context.Context,
		expectedOldEpoch uint64,
		newEpoch uint64,
		newTotalMembers int,
		handoffTime bson.Timestamp,
	) (*StreamState, bool, error)

	SaveSlotCheckpoint(
		ctx context.Context,
		epoch uint64,
		memberIndex int,
		totalMembers int,
		token []byte,
		clusterTime *bson.Timestamp,
	) error
	GetSlotCheckpoint(ctx context.Context, memberIndex int) (*SlotCheckpoint, error)
	ListEpochSlotCheckpoints(ctx context.Context, epoch uint64) ([]SlotCheckpoint, error)

	GetBootstrapPlan(ctx context.Context) (*BootstrapPlan, error)
	CreateBootstrapPlan(ctx context.Context, plan BootstrapPlan) (*BootstrapPlan, error)
	PopulateBootstrapPlan(ctx context.Context, plan BootstrapPlan) (*BootstrapPlan, error)
	EnsureBootstrapChunks(ctx context.Context, generation uint64, totalChunks int) error
	ClaimBootstrapChunk(ctx context.Context, generation uint64, workerID string, staleCutoff time.Time) (*BootstrapChunk, error)
	RenewBootstrapChunkLease(ctx context.Context, generation uint64, chunkID int, workerID string) error
	SaveBootstrapChunkProgress(ctx context.Context, generation uint64, chunkID int, workerID string, lastID any) error
	CompleteBootstrapChunk(ctx context.Context, generation uint64, chunkID int, workerID string) error
	ReleaseBootstrapChunk(ctx context.Context, generation uint64, chunkID int, workerID string) error
	CountIncompleteBootstrapChunks(ctx context.Context, generation uint64) (int64, error)
	MarkBootstrapPlanCompleted(ctx context.Context, generation uint64) error
	TriggerResnapshot(ctx context.Context, expectedGeneration uint64) (bool, error)
}

type manager struct {
	collection    connection.Collection
	database      string
	collName      string
	consumerGroup string
}

func NewManager(client connection.Client, database, collection, consumerGroup string) Manager {
	db := client.Database(database)
	checkpointCol := db.CollectionWithReadPref(
		fmt.Sprintf("%s_checkpoints_%s", collection, consumerGroup),
		readpref.Primary(),
	)

	return &manager{
		collection:    checkpointCol,
		database:      database,
		collName:      collection,
		consumerGroup: consumerGroup,
	}
}

func (m *manager) streamStateID() string {
	return fmt.Sprintf("%s_%s_stream_state", m.database, m.collName)
}

func (m *manager) slotCheckpointID(memberIndex int) string {
	return fmt.Sprintf("%s_%s_slot_%d", m.database, m.collName, memberIndex)
}

func (m *manager) bootstrapPlanID() string {
	return fmt.Sprintf("%s_%s_bootstrap_plan", m.database, m.collName)
}

func (m *manager) bootstrapChunkID(generation uint64, chunkID int) string {
	return fmt.Sprintf("%s_%s_chunk_%d_%d", m.database, m.collName, generation, chunkID)
}

// CompareTimestamp orders two BSON timestamps (-1 if a < b, 0 if equal, +1 if a > b).
func CompareTimestamp(a, b bson.Timestamp) int {
	if a.T < b.T {
		return -1
	}
	if a.T > b.T {
		return 1
	}
	if a.I < b.I {
		return -1
	}
	if a.I > b.I {
		return 1
	}
	return 0
}

// ComputeSafeHandoffTime computes the minimum safe resume clusterTime across all member slots
// from state.Epoch so no event is lost when switching hash divisors (N -> M). Any slot missing
// a checkpoint for state.Epoch falls back to state.HandoffClusterTime.
func ComputeSafeHandoffTime(state *StreamState, slots []SlotCheckpoint) bson.Timestamp {
	if state == nil {
		return bson.Timestamp{}
	}
	floor := state.HandoffClusterTime
	if state.Epoch == 0 || state.TotalMembers <= 0 {
		return floor
	}

	byIdx := make(map[int]bson.Timestamp, len(slots))
	for _, s := range slots {
		if s.Epoch == state.Epoch && s.LastClusterTime != (bson.Timestamp{}) {
			byIdx[s.MemberIndex] = s.LastClusterTime
		}
	}

	var minTS bson.Timestamp
	hasMin := false
	for idx := range state.TotalMembers {
		ts, ok := byIdx[idx]
		if !ok || CompareTimestamp(ts, floor) < 0 {
			ts = floor
		}
		if !hasMin || CompareTimestamp(ts, minTS) < 0 {
			minTS = ts
			hasMin = true
		}
	}
	if !hasMin {
		return floor
	}
	return minTS
}

func (m *manager) GetStreamState(ctx context.Context) (*StreamState, error) {
	var state StreamState
	err := m.collection.FindOne(ctx, bson.M{fieldID: m.streamStateID()}).Decode(&state)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, err
	}
	return &state, nil
}

func (m *manager) InitStreamState(ctx context.Context, handoffTime bson.Timestamp) (*StreamState, error) {
	id := m.streamStateID()
	doc := StreamState{
		ID:                 id,
		Epoch:              0,
		TotalMembers:       0,
		HandoffClusterTime: handoffTime,
		UpdatedAt:          time.Now(),
	}
	_, err := m.collection.InsertOne(ctx, doc)
	if err == nil {
		return &doc, nil
	}
	if mongo.IsDuplicateKeyError(err) {
		return m.GetStreamState(ctx)
	}
	return nil, err
}

func (m *manager) AdvanceStreamEpoch(
	ctx context.Context,
	expectedOldEpoch uint64,
	newEpoch uint64,
	newTotalMembers int,
	handoffTime bson.Timestamp,
) (*StreamState, bool, error) {
	id := m.streamStateID()
	now := time.Now()
	filter := bson.M{
		fieldID:    id,
		fieldEpoch: expectedOldEpoch,
	}
	update := bson.M{
		opSet: bson.M{
			fieldEpoch:              newEpoch,
			fieldTotalMembers:       newTotalMembers,
			fieldHandoffClusterTime: handoffTime,
			fieldUpdatedAt:          now,
		},
	}

	var matched int64
	err := m.retryUpdate(ctx, "advance stream epoch", id, func() error {
		res, updErr := m.collection.UpdateOne(ctx, filter, update)
		if updErr != nil {
			return updErr
		}
		if res != nil {
			matched = res.MatchedCount()
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	if matched > 0 {
		return &StreamState{
			ID:                 id,
			Epoch:              newEpoch,
			TotalMembers:       newTotalMembers,
			HandoffClusterTime: handoffTime,
			UpdatedAt:          now,
		}, true, nil
	}

	current, getErr := m.GetStreamState(ctx)
	if getErr != nil {
		return nil, false, getErr
	}
	return current, false, nil
}

func (m *manager) SaveSlotCheckpoint(
	ctx context.Context,
	epoch uint64,
	memberIndex int,
	totalMembers int,
	token []byte,
	clusterTime *bson.Timestamp,
) error {
	if len(token) == 0 && clusterTime == nil {
		return nil
	}
	id := m.slotCheckpointID(memberIndex)
	setFields := bson.M{
		fieldEpoch:        epoch,
		fieldMemberIndex:  memberIndex,
		fieldTotalMembers: totalMembers,
		fieldUpdatedAt:    time.Now(),
	}
	update := bson.M{opSet: setFields}
	if len(token) > 0 {
		setFields[fieldResumeToken] = token
	} else {
		update[opUnset] = bson.M{fieldResumeToken: ""}
	}
	if clusterTime != nil {
		setFields[fieldLastClusterTime] = *clusterTime
	}

	opts := options.UpdateOne().SetUpsert(true)
	return m.retryUpdate(ctx, "save slot checkpoint", id, func() error {
		_, err := m.collection.UpdateOne(ctx, bson.M{fieldID: id}, update, opts)
		return err
	})
}

func (m *manager) GetSlotCheckpoint(ctx context.Context, memberIndex int) (*SlotCheckpoint, error) {
	var cp SlotCheckpoint
	err := m.collection.FindOne(ctx, bson.M{fieldID: m.slotCheckpointID(memberIndex)}).Decode(&cp)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, err
	}
	return &cp, nil
}

func (m *manager) ListEpochSlotCheckpoints(ctx context.Context, epoch uint64) ([]SlotCheckpoint, error) {
	filter := bson.M{
		fieldEpoch:       epoch,
		fieldMemberIndex: bson.M{opExists: true},
	}
	cursor, err := m.collection.Find(ctx, filter)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = cursor.Close(ctx)
	}()

	var slots []SlotCheckpoint
	for cursor.Next(ctx) {
		var cp SlotCheckpoint
		if decErr := cursor.Decode(&cp); decErr != nil {
			return nil, decErr
		}
		slots = append(slots, cp)
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	return slots, nil
}

func (m *manager) GetBootstrapPlan(ctx context.Context) (*BootstrapPlan, error) {
	var plan BootstrapPlan
	err := m.collection.FindOne(ctx, bson.M{fieldID: m.bootstrapPlanID()}).Decode(&plan)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, err
	}
	return &plan, nil
}

func (m *manager) CreateBootstrapPlan(ctx context.Context, plan BootstrapPlan) (*BootstrapPlan, error) {
	now := time.Now()
	plan.ID = m.bootstrapPlanID()
	if plan.Generation == 0 {
		plan.Generation = 1
	}
	if plan.CreatedAt.IsZero() {
		plan.CreatedAt = now
	}
	plan.UpdatedAt = now

	_, err := m.collection.InsertOne(ctx, plan)
	if err == nil {
		return &plan, nil
	}
	if mongo.IsDuplicateKeyError(err) {
		existing, getErr := m.GetBootstrapPlan(ctx)
		if getErr != nil {
			return nil, fmt.Errorf("fetch concurrent bootstrap plan: %w", getErr)
		}
		if existing != nil {
			return existing, nil
		}
	}
	return nil, err
}

func (m *manager) PopulateBootstrapPlan(ctx context.Context, plan BootstrapPlan) (*BootstrapPlan, error) {
	id := m.bootstrapPlanID()
	now := time.Now()
	filter := bson.M{
		fieldID:          id,
		fieldGeneration:  plan.Generation,
		fieldTotalChunks: 0,
	}
	update := bson.M{
		opSet: bson.M{
			fieldStartClusterTime: plan.StartClusterTime,
			fieldBoundaries:       plan.Boundaries,
			fieldTotalChunks:      plan.TotalChunks,
			fieldCompleted:        false,
			fieldUpdatedAt:        now,
		},
	}

	var matched int64
	err := m.retryUpdate(ctx, "populate bootstrap plan", id, func() error {
		res, updErr := m.collection.UpdateOne(ctx, filter, update)
		if updErr != nil {
			return updErr
		}
		if res != nil {
			matched = res.MatchedCount()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if matched > 0 {
		plan.ID = id
		plan.UpdatedAt = now
		return &plan, nil
	}
	return m.GetBootstrapPlan(ctx)
}

func (m *manager) EnsureBootstrapChunks(ctx context.Context, generation uint64, totalChunks int) error {
	now := time.Now()
	opts := options.UpdateOne().SetUpsert(true)
	for chunkID := range totalChunks {
		id := m.bootstrapChunkID(generation, chunkID)
		update := bson.M{
			opSetOnInsert: bson.M{
				fieldGeneration:    generation,
				fieldChunkID:       chunkID,
				fieldOwnerWorkerID: "",
				fieldCompleted:     false,
				fieldUpdatedAt:     now,
			},
		}
		if err := m.retryUpdate(ctx, "ensure bootstrap chunk", id, func() error {
			_, err := m.collection.UpdateOne(ctx, bson.M{fieldID: id}, update, opts)
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

func (m *manager) ClaimBootstrapChunk(
	ctx context.Context,
	generation uint64,
	workerID string,
	staleCutoff time.Time,
) (*BootstrapChunk, error) {
	filter := bson.M{
		fieldGeneration: generation,
		fieldChunkID:    bson.M{opExists: true},
		fieldCompleted:  false,
		opOr: []bson.M{
			{fieldOwnerWorkerID: ""},
			{fieldLeaseHeartbeat: bson.M{opLT: staleCutoff}},
			{fieldLeaseHeartbeat: bson.M{opExists: false}},
		},
	}
	update := bson.M{
		opSet: bson.M{
			fieldOwnerWorkerID: workerID,
			fieldUpdatedAt:     time.Now(),
		},
		opCurrentDate: bson.M{
			fieldLeaseHeartbeat: true,
		},
	}
	opts := options.FindOneAndUpdate().
		SetSort(bson.D{{Key: fieldChunkID, Value: 1}}).
		SetReturnDocument(options.After)

	var chunk BootstrapChunk
	err := m.collection.FindOneAndUpdate(ctx, filter, update, opts).Decode(&chunk)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, err
	}
	return &chunk, nil
}

func (m *manager) RenewBootstrapChunkLease(ctx context.Context, generation uint64, chunkID int, workerID string) error {
	id := m.bootstrapChunkID(generation, chunkID)
	filter := bson.M{
		fieldID:            id,
		fieldOwnerWorkerID: workerID,
		fieldCompleted:     false,
	}
	update := bson.M{
		opCurrentDate: bson.M{
			fieldLeaseHeartbeat: true,
		},
	}
	_, err := m.collection.UpdateOne(ctx, filter, update)
	return err
}

func (m *manager) SaveBootstrapChunkProgress(ctx context.Context, generation uint64, chunkID int, workerID string, lastID any) error {
	id := m.bootstrapChunkID(generation, chunkID)
	filter := bson.M{
		fieldID:            id,
		fieldOwnerWorkerID: workerID,
		fieldCompleted:     false,
	}
	update := bson.M{
		opSet: bson.M{
			fieldLastID:    lastID,
			fieldUpdatedAt: time.Now(),
		},
		opCurrentDate: bson.M{
			fieldLeaseHeartbeat: true,
		},
	}
	return m.retryUpdate(ctx, "save bootstrap chunk progress", id, func() error {
		_, err := m.collection.UpdateOne(ctx, filter, update)
		return err
	})
}

func (m *manager) CompleteBootstrapChunk(ctx context.Context, generation uint64, chunkID int, workerID string) error {
	id := m.bootstrapChunkID(generation, chunkID)
	filter := bson.M{
		fieldID:            id,
		fieldOwnerWorkerID: workerID,
	}
	update := bson.M{
		opSet: bson.M{
			fieldCompleted:     true,
			fieldOwnerWorkerID: "",
			fieldUpdatedAt:     time.Now(),
		},
		opUnset: bson.M{
			fieldLastID: "",
		},
	}
	return m.retryUpdate(ctx, "complete bootstrap chunk", id, func() error {
		_, err := m.collection.UpdateOne(ctx, filter, update)
		return err
	})
}

func (m *manager) ReleaseBootstrapChunk(ctx context.Context, generation uint64, chunkID int, workerID string) error {
	id := m.bootstrapChunkID(generation, chunkID)
	filter := bson.M{
		fieldID:            id,
		fieldOwnerWorkerID: workerID,
		fieldCompleted:     false,
	}
	update := bson.M{
		opSet: bson.M{
			fieldOwnerWorkerID: "",
			fieldUpdatedAt:     time.Now(),
		},
	}
	_, err := m.collection.UpdateOne(ctx, filter, update)
	return err
}

func (m *manager) CountIncompleteBootstrapChunks(ctx context.Context, generation uint64) (int64, error) {
	filter := bson.M{
		fieldGeneration: generation,
		fieldChunkID:    bson.M{opExists: true},
		fieldCompleted:  false,
	}
	return m.collection.CountDocuments(ctx, filter)
}

func (m *manager) MarkBootstrapPlanCompleted(ctx context.Context, generation uint64) error {
	id := m.bootstrapPlanID()
	filter := bson.M{
		fieldID:         id,
		fieldGeneration: generation,
	}
	update := bson.M{
		opSet: bson.M{
			fieldCompleted: true,
			fieldUpdatedAt: time.Now(),
		},
	}
	return m.retryUpdate(ctx, "mark bootstrap plan completed", id, func() error {
		_, err := m.collection.UpdateOne(ctx, filter, update)
		return err
	})
}

// TriggerResnapshot atomically advances BootstrapPlan to expectedGeneration+1 (unpopulated, incomplete)
// and clears StreamState so the cluster executes a fresh chunked range snapshot after oplog history loss.
func (m *manager) TriggerResnapshot(ctx context.Context, expectedGeneration uint64) (bool, error) {
	planID := m.bootstrapPlanID()
	now := time.Now()
	filter := bson.M{
		fieldID:         planID,
		fieldGeneration: expectedGeneration,
	}
	update := bson.M{
		opSet: bson.M{
			fieldGeneration:  expectedGeneration + 1,
			fieldTotalChunks: 0,
			fieldCompleted:   false,
			fieldUpdatedAt:   now,
		},
		opUnset: bson.M{
			fieldBoundaries:       "",
			fieldStartClusterTime: "",
		},
	}

	var matched int64
	err := m.retryUpdate(ctx, "trigger resnapshot", planID, func() error {
		res, updErr := m.collection.UpdateOne(ctx, filter, update)
		if updErr != nil {
			return updErr
		}
		if res != nil {
			matched = res.MatchedCount()
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if matched == 0 {
		return false, nil
	}

	// Reset StreamState so the next epoch starts cleanly from the new bootstrap's startClusterTime.
	_, _ = m.collection.DeleteOne(ctx, bson.M{fieldID: m.streamStateID()})
	return true, nil
}

func (m *manager) retryUpdate(
	ctx context.Context,
	opName string,
	docID string,
	fn func() error,
) error {
	b := backoff.New(backoff.FastConfig)

	for {
		err := fn()
		if err == nil {
			logger.Log.Debug("Checkpoint operation %s succeeded - docId: %s", opName, docID)
			return nil
		}

		attempts := b.Attempts()
		if sleepErr := b.Sleep(ctx); sleepErr != nil {
			if errors.Is(sleepErr, backoff.ErrMaxRetriesExceeded) {
				logger.Log.Error("Failed to %s after retries - docId: %s, error: %v", opName, docID, err)
				return err
			}
			return sleepErr
		}

		logger.Log.Warn(
			"Failed to %s, retrying - docId: %s, attempt: %d/%d, error: %v",
			opName, docID, attempts+1, b.Config.MaxRetries, err,
		)
	}
}
