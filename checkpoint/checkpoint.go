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
	fieldID              = "_id"
	fieldPartitionID     = "partitionId"
	fieldUpdatedAt       = "updatedAt"
	fieldIsBootstrapping = "isBootstrapping"
	opSet                = "$set"
)

type Manager interface {
	GetCheckpoint(ctx context.Context, partitionID int) (*Info, error)
	SaveResumeToken(ctx context.Context, partitionID int, token []byte, clusterTime *bson.Timestamp) error
	GetResumeToken(ctx context.Context, partitionID int) ([]byte, *bson.Timestamp, error)
	ClearResumeToken(ctx context.Context, partitionID int) error
	SaveBootstrapProgress(ctx context.Context, partitionID int, lastID any) error
	GetBootstrapProgress(ctx context.Context, partitionID int) (any, error)
	ClearBootstrapProgress(ctx context.Context, partitionID int) error
	SaveBootstrapClusterTime(ctx context.Context, partitionID int, clusterTime bson.Timestamp) error
	GetBootstrapPlan(ctx context.Context) (*BootstrapPlan, error)
	CreateBootstrapPlan(ctx context.Context, plan BootstrapPlan) (*BootstrapPlan, error)
	MarkBootstrapPartitionCompleted(ctx context.Context, partitionID, totalPartition int) (bool, error)
	MarkBootstrapPlanCompleted(ctx context.Context) error
	EnsureBootstrapPlanCompleted(ctx context.Context) error
	HasActiveStreamCheckpoints(ctx context.Context) (bool, error)
}

// BootstrapPlan persists the shared initial bootstrap plan (strategy, pre-scan cluster time,
// _id range boundaries, and partition completion state) across all workers in a consumer group.
type BootstrapPlan struct {
	CreatedAt           time.Time       `bson:"createdAt"`
	ID                  string          `bson:"_id"`
	Strategy            string          `bson:"strategy"`
	Boundaries          []bson.RawValue `bson:"boundaries,omitempty"`
	CompletedPartitions []int           `bson:"completedPartitions,omitempty"`
	StartClusterTime    bson.Timestamp  `bson:"startClusterTime"`
	Completed           bool            `bson:"completed"`
}

type Info struct {
	UpdatedAt       time.Time      `bson:"updatedAt"`
	BootstrapLastID any            `bson:"bootstrapLastId,omitempty"`
	ID              string         `bson:"_id"`
	ResumeToken     []byte         `bson:"resumeToken,omitempty"`
	PartitionID     int            `bson:"partitionId"`
	LastClusterTime bson.Timestamp `bson:"lastClusterTime,omitempty"`
	IsBootstrapping bool           `bson:"isBootstrapping"`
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

func (m *manager) getCheckpointID(partitionID int) string {
	return fmt.Sprintf("%s_%s_partition_%d", m.database, m.collName, partitionID)
}

func (m *manager) getBootstrapPlanID() string {
	return fmt.Sprintf("%s_%s_bootstrap_plan", m.database, m.collName)
}

func (m *manager) GetCheckpoint(ctx context.Context, partitionID int) (*Info, error) {
	checkpointID := m.getCheckpointID(partitionID)
	filter := bson.M{fieldID: checkpointID}

	var cp Info
	err := m.collection.FindOne(ctx, filter).Decode(&cp)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, err
	}
	return &cp, nil
}

func (m *manager) SaveResumeToken(ctx context.Context, partitionID int, token []byte, clusterTime *bson.Timestamp) error {
	if len(token) == 0 && clusterTime == nil {
		logger.Log.Debug("SaveResumeToken skipped: both token and clusterTime are nil - partitionId: %d", partitionID)
		return nil
	}

	checkpointID := m.getCheckpointID(partitionID)
	filter := bson.M{fieldID: checkpointID}

	setFields := bson.M{
		fieldPartitionID:     partitionID,
		fieldUpdatedAt:       time.Now(),
		fieldIsBootstrapping: false,
	}

	update := bson.M{opSet: setFields}
	if len(token) > 0 {
		setFields["resumeToken"] = token
	} else {
		// Unset any stale resumeToken when advancing purely via clusterTime highwatermark
		// so restarts resume from the fresh clusterTime rather than an expired token.
		update["$unset"] = bson.M{"resumeToken": ""}
	}

	if clusterTime != nil {
		setFields["lastClusterTime"] = *clusterTime
	}

	opts := options.UpdateOne().SetUpsert(true)
	return m.retryUpdate(ctx, "save resume token", partitionID, checkpointID, func() error {
		_, err := m.collection.UpdateOne(ctx, filter, update, opts)
		return err
	})
}

func (m *manager) GetResumeToken(ctx context.Context, partitionID int) ([]byte, *bson.Timestamp, error) {
	cp, err := m.GetCheckpoint(ctx, partitionID)
	if err != nil || cp == nil {
		return nil, nil, err
	}

	var clusterTime *bson.Timestamp
	if cp.LastClusterTime != (bson.Timestamp{}) {
		ct := cp.LastClusterTime
		clusterTime = &ct
	}

	return cp.ResumeToken, clusterTime, nil
}

func (m *manager) SaveBootstrapProgress(ctx context.Context, partitionID int, lastID any) error {
	checkpointID := m.getCheckpointID(partitionID)
	filter := bson.M{fieldID: checkpointID}

	update := bson.M{
		opSet: bson.M{
			fieldPartitionID:     partitionID,
			"bootstrapLastId":    lastID,
			fieldIsBootstrapping: true,
			fieldUpdatedAt:       time.Now(),
		},
	}

	opts := options.UpdateOne().SetUpsert(true)
	return m.retryUpdate(ctx, "save bootstrap progress", partitionID, checkpointID, func() error {
		_, err := m.collection.UpdateOne(ctx, filter, update, opts)
		return err
	})
}

func (m *manager) GetBootstrapProgress(ctx context.Context, partitionID int) (any, error) {
	cp, err := m.GetCheckpoint(ctx, partitionID)
	if err != nil || cp == nil || !cp.IsBootstrapping {
		return nil, err
	}

	return cp.BootstrapLastID, nil
}

func (m *manager) ClearBootstrapProgress(ctx context.Context, partitionID int) error {
	checkpointID := m.getCheckpointID(partitionID)
	filter := bson.M{fieldID: checkpointID}

	update := bson.M{
		opSet: bson.M{
			fieldIsBootstrapping: false,
			fieldUpdatedAt:       time.Now(),
		},
		"$unset": bson.M{
			"bootstrapLastId": "",
		},
	}

	return m.retryUpdate(ctx, "clear bootstrap progress", partitionID, checkpointID, func() error {
		_, err := m.collection.UpdateOne(ctx, filter, update)
		return err
	})
}

func (m *manager) ClearResumeToken(ctx context.Context, partitionID int) error {
	checkpointID := m.getCheckpointID(partitionID)
	filter := bson.M{fieldID: checkpointID}

	update := bson.M{
		"$unset": bson.M{
			"resumeToken":     "",
			"lastClusterTime": "",
		},
		opSet: bson.M{
			fieldUpdatedAt: time.Now(),
		},
	}

	return m.retryUpdate(ctx, "clear resume token", partitionID, checkpointID, func() error {
		result, err := m.collection.UpdateOne(ctx, filter, update)
		if err != nil {
			return err
		}
		if result != nil && result.MatchedCount() > 0 {
			logger.Log.Debug("Resume token cleared successfully - partitionId: %d, checkpointId: %s", partitionID, checkpointID)
		}
		return nil
	})
}

// SaveBootstrapClusterTime records the initial pre-scan cluster time and marks the partition as
// bootstrapping so any interrupted bootstrap resumes with the original change stream start time.
func (m *manager) SaveBootstrapClusterTime(ctx context.Context, partitionID int, clusterTime bson.Timestamp) error {
	checkpointID := m.getCheckpointID(partitionID)
	filter := bson.M{fieldID: checkpointID}

	update := bson.M{
		opSet: bson.M{
			fieldPartitionID:     partitionID,
			"lastClusterTime":    clusterTime,
			fieldIsBootstrapping: true,
			fieldUpdatedAt:       time.Now(),
		},
	}

	opts := options.UpdateOne().SetUpsert(true)
	return m.retryUpdate(ctx, "save bootstrap cluster time", partitionID, checkpointID, func() error {
		_, err := m.collection.UpdateOne(ctx, filter, update, opts)
		return err
	})
}

func (m *manager) GetBootstrapPlan(ctx context.Context) (*BootstrapPlan, error) {
	planID := m.getBootstrapPlanID()
	var plan BootstrapPlan
	err := m.collection.FindOne(ctx, bson.M{fieldID: planID}).Decode(&plan)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, err
	}
	return &plan, nil
}

// CreateBootstrapPlan atomically inserts the shared bootstrap plan. If another worker inserted a
// plan concurrently, the existing winning plan is fetched and returned so all workers agree on
// identical boundaries and startClusterTime.
func (m *manager) CreateBootstrapPlan(ctx context.Context, plan BootstrapPlan) (*BootstrapPlan, error) {
	plan.ID = m.getBootstrapPlanID()
	if plan.CreatedAt.IsZero() {
		plan.CreatedAt = time.Now()
	}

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

func (m *manager) MarkBootstrapPartitionCompleted(ctx context.Context, partitionID, totalPartition int) (bool, error) {
	planID := m.getBootstrapPlanID()
	filter := bson.M{fieldID: planID}
	update := bson.M{
		"$addToSet": bson.M{
			"completedPartitions": partitionID,
		},
		opSet: bson.M{
			fieldUpdatedAt: time.Now(),
		},
	}
	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)

	var updated BootstrapPlan
	var notFound bool
	err := m.retryUpdate(ctx, "mark bootstrap partition completed", partitionID, planID, func() error {
		notFound = false
		updated = BootstrapPlan{}
		decErr := m.collection.FindOneAndUpdate(ctx, filter, update, opts).Decode(&updated)
		if errors.Is(decErr, mongo.ErrNoDocuments) {
			notFound = true
			return nil
		}
		return decErr
	})
	if err != nil {
		return false, err
	}
	if notFound {
		return true, nil
	}

	if updated.Completed || (totalPartition > 0 && len(updated.CompletedPartitions) >= totalPartition) {
		if !updated.Completed {
			if markErr := m.MarkBootstrapPlanCompleted(ctx); markErr != nil {
				return false, markErr
			}
		}
		return true, nil
	}
	return false, nil
}

func (m *manager) MarkBootstrapPlanCompleted(ctx context.Context) error {
	planID := m.getBootstrapPlanID()
	filter := bson.M{fieldID: planID}
	update := bson.M{
		opSet: bson.M{
			"completed":    true,
			fieldUpdatedAt: time.Now(),
		},
	}
	return m.retryUpdate(ctx, "mark bootstrap plan completed", -1, planID, func() error {
		_, err := m.collection.UpdateOne(ctx, filter, update)
		return err
	})
}

func (m *manager) EnsureBootstrapPlanCompleted(ctx context.Context) error {
	planID := m.getBootstrapPlanID()
	filter := bson.M{fieldID: planID}
	now := time.Now()
	update := bson.M{
		opSet: bson.M{
			"completed":    true,
			fieldUpdatedAt: now,
		},
		"$setOnInsert": bson.M{
			"strategy":  "hash",
			"createdAt": now,
		},
	}
	opts := options.UpdateOne().SetUpsert(true)
	return m.retryUpdate(ctx, "ensure bootstrap plan completed", -1, planID, func() error {
		_, err := m.collection.UpdateOne(ctx, filter, update, opts)
		return err
	})
}

func (m *manager) HasActiveStreamCheckpoints(ctx context.Context) (bool, error) {
	var doc struct {
		ID string `bson:"_id"`
	}
	err := m.collection.FindOne(ctx, bson.M{"resumeToken": bson.M{"$exists": true}}).Decode(&doc)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (m *manager) retryUpdate(
	ctx context.Context,
	opName string,
	partitionID int,
	checkpointID string,
	fn func() error,
) error {
	b := backoff.New(backoff.FastConfig)

	for {
		err := fn()
		if err == nil {
			logger.Log.Debug("Checkpoint operation %s succeeded - partitionId: %d, checkpointId: %s", opName, partitionID, checkpointID)
			return nil
		}

		attempts := b.Attempts()
		if sleepErr := b.Sleep(ctx); sleepErr != nil {
			if errors.Is(sleepErr, backoff.ErrMaxRetriesExceeded) {
				logger.Log.Error(
					"Failed to %s after retries - partitionId: %d, checkpointId: %s, error: %v",
					opName, partitionID, checkpointID, err,
				)
				return err
			}
			return sleepErr
		}

		logger.Log.Warn(
			"Failed to %s, retrying - partitionId: %d, attempt: %d/%d, error: %v",
			opName, partitionID, attempts+1, b.Config.MaxRetries, err,
		)
	}
}
