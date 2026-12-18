package partition

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/mongo/connection"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

type fakeSingleResult struct {
	doc any
	err error
}

func (f *fakeSingleResult) Decode(v any) error {
	if f.err != nil {
		return f.err
	}
	raw, err := bson.Marshal(f.doc)
	if err != nil {
		return err
	}
	return bson.Unmarshal(raw, v)
}

func (f *fakeSingleResult) Err() error { return f.err }

type fakeCursor struct {
	docs []any
	idx  int
	err  error
}

func (c *fakeCursor) Next(_ context.Context) bool {
	if c.idx >= len(c.docs) {
		return false
	}
	c.idx++
	return true
}

func (c *fakeCursor) Decode(val any) error {
	raw, err := bson.Marshal(c.docs[c.idx-1])
	if err != nil {
		return err
	}
	return bson.Unmarshal(raw, val)
}

func (c *fakeCursor) Close(_ context.Context) error { return nil }
func (c *fakeCursor) Err() error                    { return c.err }

type fakeUpdateResult struct{ matched int64 }

func (f *fakeUpdateResult) MatchedCount() int64  { return f.matched }
func (f *fakeUpdateResult) ModifiedCount() int64 { return f.matched }
func (f *fakeUpdateResult) UpsertedCount() int64 { return 0 }
func (f *fakeUpdateResult) UpsertedID() any      { return nil }

type fakeInsertResult struct{ id any }

func (f *fakeInsertResult) InsertedID() any { return f.id }

type fakeDeleteResult struct{ deleted int64 }

func (f *fakeDeleteResult) DeletedCount() int64 { return f.deleted }

type fakeIndexView struct {
	err error
}

func (f *fakeIndexView) CreateMany(_ context.Context, _ []mongo.IndexModel, _ ...options.Lister[options.CreateIndexesOptions]) ([]string, error) {
	return nil, f.err
}

type fakeCollection struct {
	connection.Collection
	findOneFn          func(ctx context.Context, filter any) connection.SingleResult
	findFn             func(ctx context.Context, filter any) (connection.Cursor, error)
	insertOneFn        func(ctx context.Context, doc any) (connection.InsertResult, error)
	updateOneFn        func(ctx context.Context, filter, update any) (connection.UpdateResult, error)
	updateManyFn       func(ctx context.Context, filter, update any) (connection.UpdateResult, error)
	findOneAndUpdateFn func(ctx context.Context, filter, update any) connection.SingleResult
	deleteOneFn        func(ctx context.Context, filter any) (connection.DeleteResult, error)
	deleteManyFn       func(ctx context.Context, filter any) (connection.DeleteResult, error)
	countDocsFn        func(ctx context.Context, filter any) (int64, error)
	indexView          connection.IndexView
}

func (f *fakeCollection) FindOne(ctx context.Context, filter any, _ ...options.Lister[options.FindOneOptions]) connection.SingleResult {
	if f.findOneFn != nil {
		return f.findOneFn(ctx, filter)
	}
	return &fakeSingleResult{err: mongo.ErrNoDocuments}
}

func (f *fakeCollection) Find(ctx context.Context, filter any, _ ...options.Lister[options.FindOptions]) (connection.Cursor, error) {
	if f.findFn != nil {
		return f.findFn(ctx, filter)
	}
	return &fakeCursor{}, nil
}

func (f *fakeCollection) InsertOne(ctx context.Context, doc any, _ ...options.Lister[options.InsertOneOptions]) (connection.InsertResult, error) {
	if f.insertOneFn != nil {
		return f.insertOneFn(ctx, doc)
	}
	return &fakeInsertResult{id: "ok"}, nil
}

func (f *fakeCollection) UpdateOne(ctx context.Context, filter, update any, _ ...options.Lister[options.UpdateOneOptions]) (connection.UpdateResult, error) {
	if f.updateOneFn != nil {
		return f.updateOneFn(ctx, filter, update)
	}
	return &fakeUpdateResult{matched: 1}, nil
}

func (f *fakeCollection) UpdateMany(ctx context.Context, filter, update any, _ ...options.Lister[options.UpdateManyOptions]) (connection.UpdateResult, error) {
	if f.updateManyFn != nil {
		return f.updateManyFn(ctx, filter, update)
	}
	return &fakeUpdateResult{matched: 1}, nil
}

func (f *fakeCollection) FindOneAndUpdate(ctx context.Context, filter, update any, _ ...options.Lister[options.FindOneAndUpdateOptions]) connection.SingleResult {
	if f.findOneAndUpdateFn != nil {
		return f.findOneAndUpdateFn(ctx, filter, update)
	}
	return &fakeSingleResult{err: mongo.ErrNoDocuments}
}

func (f *fakeCollection) DeleteOne(ctx context.Context, filter any, _ ...options.Lister[options.DeleteOneOptions]) (connection.DeleteResult, error) {
	if f.deleteOneFn != nil {
		return f.deleteOneFn(ctx, filter)
	}
	return &fakeDeleteResult{deleted: 1}, nil
}

func (f *fakeCollection) DeleteMany(ctx context.Context, filter any, _ ...options.Lister[options.DeleteManyOptions]) (connection.DeleteResult, error) {
	if f.deleteManyFn != nil {
		return f.deleteManyFn(ctx, filter)
	}
	return &fakeDeleteResult{deleted: 1}, nil
}

func (f *fakeCollection) CountDocuments(ctx context.Context, filter any, _ ...options.Lister[options.CountOptions]) (int64, error) {
	if f.countDocsFn != nil {
		return f.countDocsFn(ctx, filter)
	}
	return 1, nil
}

func (f *fakeCollection) Indexes() connection.IndexView {
	if f.indexView != nil {
		return f.indexView
	}
	return &fakeIndexView{}
}

type fakeDatabase struct {
	connection.Database
	colls        map[string]*fakeCollection
	runCommandFn func(ctx context.Context, cmd any) connection.SingleResult
}

func (d *fakeDatabase) Collection(name string) connection.Collection {
	if c, ok := d.colls[name]; ok {
		return c
	}
	return &fakeCollection{}
}

func (d *fakeDatabase) CollectionWithReadPref(name string, _ *readpref.ReadPref) connection.Collection {
	return d.Collection(name)
}

func (d *fakeDatabase) RunCommand(ctx context.Context, cmd any, _ ...options.Lister[options.RunCmdOptions]) connection.SingleResult {
	if d.runCommandFn != nil {
		return d.runCommandFn(ctx, cmd)
	}
	return &fakeSingleResult{doc: bson.M{"localTime": time.Now().UTC()}}
}

type fakeClient struct {
	connection.Client
	db *fakeDatabase
}

func (c *fakeClient) Database(_ string) connection.Database { return c.db }

func defaultPartitionCfg(total int) config.PartitionConfig {
	return config.PartitionConfig{
		WorkersCollection:      "workers",
		PartitionsCollection:   "partition_assignments",
		ConsumerGroup:          "cg",
		HeartbeatInterval:      10 * time.Second,
		WorkerTimeout:          60 * time.Second,
		RebalanceCheckInterval: 10 * time.Second,
		TotalPartition:         total,
	}
}

func TestCalculateExpectedPartitionsForWorker(t *testing.T) {
	m := &manager{config: defaultPartitionCfg(10)}

	// 10 partitions across 3 workers -> [0,1,2,3], [4,5,6], [7,8,9]
	got0 := m.calculateExpectedPartitionsForWorker(0, 3)
	got1 := m.calculateExpectedPartitionsForWorker(1, 3)
	got2 := m.calculateExpectedPartitionsForWorker(2, 3)

	if !slices.Equal(got0, []int{0, 1, 2, 3}) {
		t.Errorf("worker 0 = %v, want [0 1 2 3]", got0)
	}
	if !slices.Equal(got1, []int{4, 5, 6}) {
		t.Errorf("worker 1 = %v, want [4 5 6]", got1)
	}
	if !slices.Equal(got2, []int{7, 8, 9}) {
		t.Errorf("worker 2 = %v, want [7 8 9]", got2)
	}

	// More workers than partitions: extra workers get empty slice, never out of bounds.
	mSmall := &manager{config: defaultPartitionCfg(2)}
	if got := mSmall.calculateExpectedPartitionsForWorker(0, 4); !slices.Equal(got, []int{0}) {
		t.Errorf("worker 0/4 = %v, want [0]", got)
	}
	if got := mSmall.calculateExpectedPartitionsForWorker(2, 4); len(got) != 0 {
		t.Errorf("worker 2/4 = %v, want empty", got)
	}
	if got := mSmall.calculateExpectedPartitionsForWorker(-1, 2); got != nil {
		t.Errorf("negative worker index = %v, want nil", got)
	}
	if got := mSmall.calculateExpectedPartitionsForWorker(0, 0); !slices.Equal(got, []int{0, 1}) {
		t.Errorf("zero activeWorkers fallback = %v, want [0 1]", got)
	}
}

func TestValidateAndStoreTotalPartition(t *testing.T) {
	t.Run("initial insert succeeds", func(t *testing.T) {
		inserted := false
		meta := &fakeCollection{
			findOneFn: func(_ context.Context, _ any) connection.SingleResult {
				return &fakeSingleResult{err: mongo.ErrNoDocuments}
			},
			insertOneFn: func(_ context.Context, _ any) (connection.InsertResult, error) {
				inserted = true
				return &fakeInsertResult{id: "totalPartition"}, nil
			},
		}
		m := &manager{metadataCol: meta, config: defaultPartitionCfg(8)}
		if err := m.validateAndStoreTotalPartition(context.Background()); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !inserted {
			t.Error("expected InsertOne to be called")
		}
	})

	t.Run("mismatch rejected", func(t *testing.T) {
		meta := &fakeCollection{
			findOneFn: func(_ context.Context, _ any) connection.SingleResult {
				return &fakeSingleResult{doc: bson.M{"_id": "totalPartition", "totalPartition": 15}}
			},
		}
		m := &manager{metadataCol: meta, config: defaultPartitionCfg(8)}
		if err := m.validateAndStoreTotalPartition(context.Background()); err == nil {
			t.Fatal("expected mismatch error, got nil")
		}
	})

	t.Run("concurrent duplicate key recheck succeeds when matching", func(t *testing.T) {
		calls := 0
		meta := &fakeCollection{
			findOneFn: func(_ context.Context, _ any) connection.SingleResult {
				calls++
				if calls == 1 {
					return &fakeSingleResult{err: mongo.ErrNoDocuments}
				}
				return &fakeSingleResult{doc: bson.M{"_id": "totalPartition", "totalPartition": 8}}
			},
			insertOneFn: func(_ context.Context, _ any) (connection.InsertResult, error) {
				return nil, mongo.WriteException{
					WriteErrors: []mongo.WriteError{{Code: 11000, Message: "E11000 duplicate key"}},
				}
			},
		}
		m := &manager{metadataCol: meta, config: defaultPartitionCfg(8)}
		if err := m.validateAndStoreTotalPartition(context.Background()); err != nil {
			t.Fatalf("concurrent duplicate key recheck failed: %v", err)
		}
	})
}

func TestTryAcquireOrTakeoverPartition_DuplicateKeyAndOwnership(t *testing.T) {
	db := &fakeDatabase{}
	client := &fakeClient{db: db}

	// E11000 duplicate key -> treated as contended (owned by another active worker).
	partColl := &fakeCollection{
		findOneAndUpdateFn: func(_ context.Context, _, _ any) connection.SingleResult {
			return &fakeSingleResult{err: mongo.CommandError{Code: 11000, Message: "E11000 duplicate key error"}}
		},
	}
	m := &manager{
		workerID:      "worker-a",
		client:        client,
		database:      "testdb",
		partitionsCol: partColl,
		config:        defaultPartitionCfg(4),
	}

	err := m.tryAcquireOrTakeoverPartition(context.Background(), 2)
	if err == nil {
		t.Fatal("expected contention error on E11000, got nil")
	}

	// Success when returning matching WorkerID.
	partColl.findOneAndUpdateFn = func(_ context.Context, _, _ any) connection.SingleResult {
		return &fakeSingleResult{doc: Assignment{PartitionID: 2, WorkerID: "worker-a"}}
	}
	if err := m.tryAcquireOrTakeoverPartition(context.Background(), 2); err != nil {
		t.Fatalf("expected acquisition success, got %v", err)
	}

	// VerifyPartitionOwnership checks MongoDB doc owner.
	partColl.findOneFn = func(_ context.Context, _ any) connection.SingleResult {
		return &fakeSingleResult{doc: Assignment{PartitionID: 2, WorkerID: "worker-a"}}
	}
	if !m.VerifyPartitionOwnership(context.Background(), 2) {
		t.Error("expected VerifyPartitionOwnership == true")
	}
	partColl.findOneFn = func(_ context.Context, _ any) connection.SingleResult {
		return &fakeSingleResult{doc: Assignment{PartitionID: 2, WorkerID: "worker-b"}}
	}
	if m.VerifyPartitionOwnership(context.Background(), 2) {
		t.Error("expected VerifyPartitionOwnership == false for other owner")
	}
}

func TestResyncPartitions_StopsBeforeReleasingMongoLocks(t *testing.T) {
	var (
		mu     sync.Mutex
		events []string
	)
	record := func(ev string) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	workersColl := &fakeCollection{
		findFn: func(_ context.Context, filter any) (connection.Cursor, error) {
			f, _ := filter.(bson.M)
			// Dead workers query uses $lt; return none.
			if hb, ok := f["lastHeartbeat"].(bson.M); ok {
				if _, isLT := hb["$lt"]; isLT {
					return &fakeCursor{}, nil
				}
			}
			// Active workers list: worker-a (index 0) and worker-b (index 1).
			return &fakeCursor{
				docs: []any{
					WorkerInfo{ID: "worker-a"},
					WorkerInfo{ID: "worker-b"},
				},
			}, nil
		},
	}

	partitionsColl := &fakeCollection{
		deleteOneFn: func(_ context.Context, filter any) (connection.DeleteResult, error) {
			f := filter.(bson.M)
			id := f["_id"].(int)
			switch id {
			case 2:
				record("mongo-delete-2")
			case 3:
				record("mongo-delete-3")
			}
			return &fakeDeleteResult{deleted: 1}, nil
		},
		findOneAndUpdateFn: func(_ context.Context, filter, _ any) connection.SingleResult {
			f := filter.(bson.M)
			id := f["_id"].(int)
			return &fakeSingleResult{doc: Assignment{PartitionID: id, WorkerID: "worker-a"}}
		},
	}

	db := &fakeDatabase{}
	client := &fakeClient{db: db}
	m := &manager{
		workerID:           "worker-a",
		client:             client,
		database:           "testdb",
		workersCol:         workersColl,
		partitionsCol:      partitionsColl,
		config:             defaultPartitionCfg(4),
		assignedPartitions: []int{0, 1, 2, 3},
	}

	m.SetBeforeReleaseCallback(func(toRelease []int) {
		slices.Sort(toRelease)
		if !slices.Equal(toRelease, []int{2, 3}) {
			t.Errorf("beforeRelease received %v, want [2 3]", toRelease)
		}
		record("before-release")
	})

	var finalAssigned []int
	m.SetPartitionsChangedCallback(func(newParts []int) {
		finalAssigned = slices.Clone(newParts)
		record("partitions-changed")
	})

	if err := m.ResyncPartitions(context.Background()); err != nil {
		t.Fatalf("ResyncPartitions failed: %v", err)
	}

	if !slices.Equal(finalAssigned, []int{0, 1}) {
		t.Errorf("finalAssigned = %v, want [0 1]", finalAssigned)
	}

	// Verify strict split-brain-free ordering: before-release MUST precede mongo-delete-* and partitions-changed MUST come last.
	beforeIdx := slices.Index(events, "before-release")
	del2Idx := slices.Index(events, "mongo-delete-2")
	del3Idx := slices.Index(events, "mongo-delete-3")
	changedIdx := slices.Index(events, "partitions-changed")

	if beforeIdx == -1 || del2Idx == -1 || del3Idx == -1 || changedIdx == -1 {
		t.Fatalf("missing expected lifecycle events: %v", events)
	}
	if beforeIdx >= del2Idx || beforeIdx >= del3Idx {
		t.Errorf("before-release must occur BEFORE MongoDB lock deletion! events=%v", events)
	}
	if changedIdx <= del2Idx || changedIdx <= del3Idx {
		t.Errorf("partitions-changed must occur AFTER release & acquire! events=%v", events)
	}
}

func TestGetServerTime_HelloAndIsMasterFallback(t *testing.T) {
	expected := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	calls := 0
	db := &fakeDatabase{
		runCommandFn: func(_ context.Context, _ any) connection.SingleResult {
			calls++
			if calls == 1 {
				return &fakeSingleResult{err: errors.New("hello not supported")}
			}
			return &fakeSingleResult{doc: bson.M{"localTime": expected}}
		},
	}
	m := &manager{client: &fakeClient{db: db}, database: "testdb"}

	got, err := m.getServerTime(context.Background())
	if err != nil {
		t.Fatalf("getServerTime fallback failed: %v", err)
	}
	if !got.Equal(expected) {
		t.Errorf("getServerTime = %v, want %v", got, expected)
	}
	if calls != 2 {
		t.Errorf("expected 2 command calls (hello -> isMaster), got %d", calls)
	}
}

func TestReleasePartitions_PreservesStateOnFailureForRetry(t *testing.T) {
	failErr := errors.New("transient delete failure")
	partColl := &fakeCollection{
		deleteManyFn: func(_ context.Context, _ any) (connection.DeleteResult, error) {
			return nil, failErr
		},
	}
	workersColl := &fakeCollection{}
	m := &manager{
		workerID:           "worker-a",
		partitionsCol:      partColl,
		workersCol:         workersColl,
		assignedPartitions: []int{0, 1},
	}

	if err := m.ReleasePartitions(context.Background()); !errors.Is(err, failErr) {
		t.Fatalf("expected %v, got %v", failErr, err)
	}
	if got := m.GetAssignedPartitions(); !slices.Equal(got, []int{0, 1}) {
		t.Fatalf("assignedPartitions cleared despite DeleteMany failure: %v", got)
	}

	// Succeed on retry -> now assignedPartitions is cleared.
	partColl.deleteManyFn = func(_ context.Context, _ any) (connection.DeleteResult, error) {
		return &fakeDeleteResult{deleted: 2}, nil
	}
	if err := m.ReleasePartitions(context.Background()); err != nil {
		t.Fatalf("retry ReleasePartitions failed: %v", err)
	}
	if got := m.GetAssignedPartitions(); len(got) != 0 {
		t.Fatalf("expected empty assignedPartitions after successful release, got %v", got)
	}
}

func TestCleanupDeadWorkersAndOrphanPartitions(t *testing.T) {
	var deletedDeadWorkers []string
	var deletedOrphans []int
	var deadWorkerFilterHasCutoff bool
	var orphanDeleteHasWorkerID bool

	workersColl := &fakeCollection{
		findFn: func(_ context.Context, filter any) (connection.Cursor, error) {
			f := filter.(bson.M)
			if len(f) > 0 {
				return &fakeCursor{docs: []any{WorkerInfo{ID: "dead-1"}}}, nil
			}
			return &fakeCursor{docs: []any{WorkerInfo{ID: "alive-1"}}}, nil
		},
		deleteManyFn: func(_ context.Context, filter any) (connection.DeleteResult, error) {
			f := filter.(bson.M)
			if _, ok := f["lastHeartbeat"]; ok {
				deadWorkerFilterHasCutoff = true
			}
			in := f["_id"].(bson.M)["$in"].([]string)
			deletedDeadWorkers = append(deletedDeadWorkers, in...)
			return &fakeDeleteResult{deleted: int64(len(in))}, nil
		},
	}

	partitionsColl := &fakeCollection{
		findFn: func(_ context.Context, _ any) (connection.Cursor, error) {
			return &fakeCursor{docs: []any{
				Assignment{PartitionID: 0, WorkerID: "alive-1"},
				Assignment{PartitionID: 1, WorkerID: "ghost-worker"},
			}}, nil
		},
		deleteOneFn: func(_ context.Context, filter any) (connection.DeleteResult, error) {
			f := filter.(bson.M)
			if f["workerId"] == "ghost-worker" {
				orphanDeleteHasWorkerID = true
			}
			deletedOrphans = append(deletedOrphans, f["_id"].(int))
			return &fakeDeleteResult{deleted: 1}, nil
		},
	}

	m := &manager{
		workerID:      "alive-1",
		client:        &fakeClient{db: &fakeDatabase{}},
		database:      "testdb",
		workersCol:    workersColl,
		partitionsCol: partitionsColl,
		config:        defaultPartitionCfg(4),
	}

	if err := m.cleanupDeadWorkers(context.Background()); err != nil {
		t.Fatalf("cleanupDeadWorkers failed: %v", err)
	}
	if !slices.Equal(deletedDeadWorkers, []string{"dead-1"}) {
		t.Errorf("deletedDeadWorkers = %v, want [dead-1]", deletedDeadWorkers)
	}
	if !deadWorkerFilterHasCutoff {
		t.Error("expected cleanupDeadWorkers DeleteMany to include lastHeartbeat < cutoff predicate")
	}
	if !slices.Equal(deletedOrphans, []int{1}) || !orphanDeleteHasWorkerID {
		t.Errorf("deletedOrphans = %v (hasWorkerID=%v), want [1] with workerId predicate", deletedOrphans, orphanDeleteHasWorkerID)
	}
}

func TestManager_InitializeAcquireHeartbeatAndStop(t *testing.T) {
	var (
		mu             sync.Mutex
		registered     int
		unregistered   bool
		releasedAll    bool
		heartbeatCalls int
	)

	metaColl := &fakeCollection{
		findOneFn: func(_ context.Context, _ any) connection.SingleResult {
			return &fakeSingleResult{doc: bson.M{"_id": "totalPartition", "totalPartition": 2}}
		},
	}

	workersColl := &fakeCollection{
		updateOneFn: func(_ context.Context, _, update any) (connection.UpdateResult, error) {
			mu.Lock()
			defer mu.Unlock()
			u := update.(bson.M)
			if _, isSet := u["$set"]; isSet {
				registered++
				return &fakeUpdateResult{matched: 1}, nil
			}
			heartbeatCalls++
			// First heartbeat simulates expired/deleted worker doc -> triggers re-registration.
			if heartbeatCalls == 1 {
				return &fakeUpdateResult{matched: 0}, nil
			}
			return &fakeUpdateResult{matched: 1}, nil
		},
		countDocsFn: func(_ context.Context, _ any) (int64, error) { return 1, nil },
		findFn: func(_ context.Context, filter any) (connection.Cursor, error) {
			f, _ := filter.(bson.M)
			if hb, ok := f["lastHeartbeat"].(bson.M); ok {
				if _, isLT := hb["$lt"]; isLT {
					return &fakeCursor{}, nil
				}
			}
			return &fakeCursor{docs: []any{WorkerInfo{ID: "w1"}}}, nil
		},
		deleteOneFn: func(_ context.Context, _ any) (connection.DeleteResult, error) {
			mu.Lock()
			unregistered = true
			mu.Unlock()
			return &fakeDeleteResult{deleted: 1}, nil
		},
	}

	partitionsColl := &fakeCollection{
		findOneAndUpdateFn: func(_ context.Context, filter, _ any) connection.SingleResult {
			id := filter.(bson.M)["_id"].(int)
			return &fakeSingleResult{doc: Assignment{PartitionID: id, WorkerID: "w1"}}
		},
		deleteManyFn: func(_ context.Context, _ any) (connection.DeleteResult, error) {
			mu.Lock()
			releasedAll = true
			mu.Unlock()
			return &fakeDeleteResult{deleted: 2}, nil
		},
	}

	db := &fakeDatabase{
		colls: map[string]*fakeCollection{
			"workers_cg":               workersColl,
			"partition_assignments_cg": partitionsColl,
			"partition_metadata_cg":    metaColl,
		},
	}
	cfg := defaultPartitionCfg(2)
	cfg.HeartbeatInterval = time.Hour
	cfg.RebalanceCheckInterval = time.Hour

	mgr := NewManager("w1", &fakeClient{db: db}, "testdb", cfg).(*manager)
	if err := mgr.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}

	parts, err := mgr.AcquirePartitions(context.Background())
	if err != nil {
		t.Fatalf("AcquirePartitions failed: %v", err)
	}
	if !slices.Equal(parts, []int{0, 1}) {
		t.Fatalf("acquired = %v, want [0 1]", parts)
	}

	if mgr.assignmentDiffers(0, 1) {
		t.Error("expected assignmentDiffers == false when owning all expected partitions")
	}

	// Simulate eviction during heartbeat: sendHeartbeat returns evicted=true, runHeartbeatTick fences local partitions and re-registers.
	var fenced []int
	mgr.SetBeforeReleaseCallback(func(toRelease []int) {
		fenced = slices.Clone(toRelease)
	})
	lastSuccess := time.Now()
	mgr.runHeartbeatTick(context.Background(), &lastSuccess)
	if !slices.Equal(fenced, []int{0, 1}) {
		t.Errorf("expected eviction heartbeat to fence [0 1], got %v", fenced)
	}

	if _, err := mgr.updatePartitionHeartbeats(context.Background()); err != nil {
		t.Fatalf("updatePartitionHeartbeats failed: %v", err)
	}

	mgr.StartMonitor()
	mgr.StopMonitor()

	if err := mgr.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	// Second Stop is an idempotent no-op.
	if err := mgr.Stop(context.Background()); err != nil {
		t.Fatalf("second Stop failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if registered < 2 {
		t.Errorf("expected re-registration on MatchedCount==0, registered=%d", registered)
	}
	if !unregistered || !releasedAll {
		t.Errorf("expected unregister and releaseAll on Stop: unregistered=%v releasedAll=%v", unregistered, releasedAll)
	}
}
