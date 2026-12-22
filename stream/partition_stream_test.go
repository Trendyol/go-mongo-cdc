package stream

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-mongo-cdc/checkpoint"
	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/metric"
	"github.com/Trendyol/go-mongo-cdc/models"
	"github.com/Trendyol/go-mongo-cdc/mongo/connection"
	"github.com/Trendyol/go-mongo-cdc/mongo/message"
	"github.com/Trendyol/go-mongo-cdc/partition"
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
	docs      []any
	idx       int
	decodeErr error
	err       error
}

func (c *fakeCursor) Next(_ context.Context) bool {
	if c.idx >= len(c.docs) {
		return false
	}
	c.idx++
	return true
}

func (c *fakeCursor) Decode(val any) error {
	if c.decodeErr != nil {
		return c.decodeErr
	}
	raw, err := bson.Marshal(c.docs[c.idx-1])
	if err != nil {
		return err
	}
	return bson.Unmarshal(raw, val)
}

func (c *fakeCursor) Close(_ context.Context) error { return nil }
func (c *fakeCursor) Err() error                    { return c.err }

type fakeChangeStream struct {
	events []message.ChangeEvent
	tokens [][]byte
	idx    int
	id     int64
	err    error
	waitCh chan struct{}
}

func (cs *fakeChangeStream) Next(ctx context.Context) bool { return cs.TryNext(ctx) }

func (cs *fakeChangeStream) TryNext(ctx context.Context) bool {
	if cs.idx < len(cs.events) {
		cs.idx++
		return true
	}
	if cs.waitCh != nil {
		select {
		case <-ctx.Done():
			return false
		case <-cs.waitCh:
			return false
		}
	}
	return false
}

func (cs *fakeChangeStream) Decode(val any) error {
	ev := cs.events[cs.idx-1]
	raw, err := bson.Marshal(ev)
	if err != nil {
		return err
	}
	return bson.Unmarshal(raw, val)
}

func (cs *fakeChangeStream) Err() error                    { return cs.err }
func (cs *fakeChangeStream) ID() int64                     { return cs.id }
func (cs *fakeChangeStream) Close(_ context.Context) error { return nil }
func (cs *fakeChangeStream) ResumeToken() []byte {
	if cs.idx > 0 && cs.idx-1 < len(cs.tokens) {
		return bytes.Clone(cs.tokens[cs.idx-1])
	}
	return nil
}

type fakeCollection struct {
	connection.Collection
	findFn      func(ctx context.Context, filter any) (connection.Cursor, error)
	aggregateFn func(ctx context.Context, pipeline any) (connection.Cursor, error)
	watchFn     func(ctx context.Context, pipeline any, opts ...options.Lister[options.ChangeStreamOptions]) (connection.ChangeStream, error)
}

func (f *fakeCollection) Find(ctx context.Context, filter any, _ ...options.Lister[options.FindOptions]) (connection.Cursor, error) {
	if f.findFn != nil {
		return f.findFn(ctx, filter)
	}
	return &fakeCursor{}, nil
}

func (f *fakeCollection) Aggregate(
	ctx context.Context,
	pipeline any,
	_ ...options.Lister[options.AggregateOptions],
) (connection.Cursor, error) {
	if f.aggregateFn != nil {
		return f.aggregateFn(ctx, pipeline)
	}
	return &fakeCursor{}, nil
}

func (f *fakeCollection) Watch(
	ctx context.Context,
	pipeline any,
	opts ...options.Lister[options.ChangeStreamOptions],
) (connection.ChangeStream, error) {
	if f.watchFn != nil {
		return f.watchFn(ctx, pipeline, opts...)
	}
	return &fakeChangeStream{}, nil
}

type fakeDatabase struct {
	connection.Database
	runCommandFn      func(ctx context.Context, cmd any) connection.SingleResult
	readPrefs         []*readpref.ReadPref
	collectionOptCall int
}

func (d *fakeDatabase) Collection(_ string) connection.Collection { return &fakeCollection{} }
func (d *fakeDatabase) CollectionWithReadPref(_ string, rp *readpref.ReadPref) connection.Collection {
	d.readPrefs = append(d.readPrefs, rp)
	return &fakeCollection{}
}

func (d *fakeDatabase) CollectionWithOptions(_ string, _ ...options.Lister[options.CollectionOptions]) connection.Collection {
	d.collectionOptCall++
	return &fakeCollection{}
}

func (d *fakeDatabase) RunCommand(ctx context.Context, cmd any, _ ...options.Lister[options.RunCmdOptions]) connection.SingleResult {
	if d.runCommandFn != nil {
		return d.runCommandFn(ctx, cmd)
	}
	return &fakeSingleResult{doc: bson.M{
		"setName":       "rs0",
		"localTime":     time.Now(),
		"operationTime": bson.Timestamp{T: 1700000000, I: 1},
		"lastWrite": bson.M{
			"majorityOpTime": bson.M{"ts": bson.Timestamp{T: 1700000000, I: 1}},
		},
	}}
}

type fakeCheckpointManager struct {
	mu               sync.Mutex
	streamState      *checkpoint.StreamState
	slots            map[int]checkpoint.SlotCheckpoint
	plan             *checkpoint.BootstrapPlan
	chunks           map[int]*checkpoint.BootstrapChunk
	saveSlotFn       func(ctx context.Context, epoch uint64, idx, total int, tok []byte, ct *bson.Timestamp) error
	saveChunkFn      func(ctx context.Context, gen uint64, chunkID int, owner string, lastID any) error
	savedTokens      [][]byte
	savedChunkIDs    []any
	completedChunks  []int
	resnapshots      int
	planCompletedCnt int
}

func newFakeCheckpointManager() *fakeCheckpointManager {
	return &fakeCheckpointManager{
		slots:  make(map[int]checkpoint.SlotCheckpoint),
		chunks: make(map[int]*checkpoint.BootstrapChunk),
	}
}

func (f *fakeCheckpointManager) GetStreamState(_ context.Context) (*checkpoint.StreamState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.streamState == nil {
		return nil, nil
	}
	cp := *f.streamState
	return &cp, nil
}

func (f *fakeCheckpointManager) InitStreamState(_ context.Context, ts bson.Timestamp) (*checkpoint.StreamState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.streamState == nil {
		f.streamState = &checkpoint.StreamState{Epoch: 0, TotalMembers: 0, HandoffClusterTime: ts}
	}
	cp := *f.streamState
	return &cp, nil
}

func (f *fakeCheckpointManager) AdvanceStreamEpoch(
	_ context.Context, expectedOldEpoch, newEpoch uint64, newTotal int, ts bson.Timestamp,
) (*checkpoint.StreamState, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.streamState == nil || f.streamState.Epoch != expectedOldEpoch {
		if f.streamState == nil {
			return nil, false, nil
		}
		cp := *f.streamState
		return &cp, false, nil
	}
	f.streamState = &checkpoint.StreamState{
		Epoch:              newEpoch,
		TotalMembers:       newTotal,
		HandoffClusterTime: ts,
	}
	cp := *f.streamState
	return &cp, true, nil
}

func (f *fakeCheckpointManager) SaveSlotCheckpoint(
	ctx context.Context, epoch uint64, idx, total int, tok []byte, ct *bson.Timestamp,
) error {
	if f.saveSlotFn != nil {
		if err := f.saveSlotFn(ctx, epoch, idx, total, tok, ct); err != nil {
			return err
		}
	}
	f.mu.Lock()
	cp := checkpoint.SlotCheckpoint{
		Epoch:        epoch,
		MemberIndex:  idx,
		TotalMembers: total,
		ResumeToken:  bytes.Clone(tok),
	}
	if ct != nil {
		cp.LastClusterTime = *ct
	}
	f.slots[idx] = cp
	f.savedTokens = append(f.savedTokens, bytes.Clone(tok))
	f.mu.Unlock()
	return nil
}

func (f *fakeCheckpointManager) GetSlotCheckpoint(_ context.Context, idx int) (*checkpoint.SlotCheckpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp, ok := f.slots[idx]
	if !ok {
		return nil, nil
	}
	out := cp
	out.ResumeToken = bytes.Clone(cp.ResumeToken)
	return &out, nil
}

func (f *fakeCheckpointManager) ListEpochSlotCheckpoints(_ context.Context, epoch uint64) ([]checkpoint.SlotCheckpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []checkpoint.SlotCheckpoint
	for _, s := range f.slots {
		if s.Epoch == epoch {
			out = append(out, s)
		}
	}
	return out, nil
}

func (f *fakeCheckpointManager) GetBootstrapPlan(_ context.Context) (*checkpoint.BootstrapPlan, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.plan == nil {
		return nil, nil
	}
	cp := *f.plan
	cp.Boundaries = slices.Clone(f.plan.Boundaries)
	return &cp, nil
}

func (f *fakeCheckpointManager) CreateBootstrapPlan(_ context.Context, plan checkpoint.BootstrapPlan) (*checkpoint.BootstrapPlan, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.plan == nil {
		cp := plan
		if cp.Generation == 0 {
			cp.Generation = 1
		}
		cp.Boundaries = slices.Clone(plan.Boundaries)
		f.plan = &cp
	}
	out := *f.plan
	out.Boundaries = slices.Clone(f.plan.Boundaries)
	return &out, nil
}

func (f *fakeCheckpointManager) PopulateBootstrapPlan(_ context.Context, plan checkpoint.BootstrapPlan) (*checkpoint.BootstrapPlan, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.plan != nil && f.plan.Generation == plan.Generation && f.plan.TotalChunks == 0 {
		f.plan.Boundaries = slices.Clone(plan.Boundaries)
		f.plan.StartClusterTime = plan.StartClusterTime
		f.plan.TotalChunks = plan.TotalChunks
	}
	out := *f.plan
	out.Boundaries = slices.Clone(f.plan.Boundaries)
	return &out, nil
}

func (f *fakeCheckpointManager) EnsureBootstrapChunks(_ context.Context, gen uint64, total int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id := range total {
		if existing, ok := f.chunks[id]; !ok || existing.Generation != gen {
			f.chunks[id] = &checkpoint.BootstrapChunk{Generation: gen, ChunkID: id}
		}
	}
	return nil
}

func (f *fakeCheckpointManager) ClaimBootstrapChunk(
	_ context.Context, gen uint64, owner string, staleCutoff time.Time,
) (*checkpoint.BootstrapChunk, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ids := make([]int, 0, len(f.chunks))
	for id := range f.chunks {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		c := f.chunks[id]
		if c.Generation != gen || c.Completed {
			continue
		}
		if c.OwnerWorkerID == "" || c.LeaseHeartbeat.Before(staleCutoff) {
			c.OwnerWorkerID = owner
			c.LeaseHeartbeat = time.Now()
			cp := *c
			return &cp, nil
		}
	}
	return nil, nil
}

func (f *fakeCheckpointManager) RenewBootstrapChunkLease(_ context.Context, gen uint64, chunkID int, owner string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.chunks[chunkID]; ok && c.Generation == gen && c.OwnerWorkerID == owner {
		c.LeaseHeartbeat = time.Now()
	}
	return nil
}

func (f *fakeCheckpointManager) SaveBootstrapChunkProgress(
	ctx context.Context, gen uint64, chunkID int, owner string, lastID any,
) error {
	if f.saveChunkFn != nil {
		if err := f.saveChunkFn(ctx, gen, chunkID, owner, lastID); err != nil {
			return err
		}
	}
	f.mu.Lock()
	if c, ok := f.chunks[chunkID]; ok && c.Generation == gen {
		c.LastID = lastID
	}
	f.savedChunkIDs = append(f.savedChunkIDs, lastID)
	f.mu.Unlock()
	return nil
}

func (f *fakeCheckpointManager) CompleteBootstrapChunk(_ context.Context, gen uint64, chunkID int, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.chunks[chunkID]; ok && c.Generation == gen {
		c.Completed = true
		c.OwnerWorkerID = ""
		c.LastID = nil
	}
	f.completedChunks = append(f.completedChunks, chunkID)
	return nil
}

func (f *fakeCheckpointManager) ReleaseBootstrapChunk(_ context.Context, gen uint64, chunkID int, owner string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.chunks[chunkID]; ok && c.Generation == gen && c.OwnerWorkerID == owner && !c.Completed {
		c.OwnerWorkerID = ""
	}
	return nil
}

func (f *fakeCheckpointManager) CountIncompleteBootstrapChunks(_ context.Context, gen uint64) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var rem int64
	for _, c := range f.chunks {
		if c.Generation == gen && !c.Completed {
			rem++
		}
	}
	return rem, nil
}

func (f *fakeCheckpointManager) MarkBootstrapPlanCompleted(_ context.Context, gen uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.plan != nil && f.plan.Generation == gen {
		f.plan.Completed = true
		f.planCompletedCnt++
	}
	return nil
}

func (f *fakeCheckpointManager) TriggerResnapshot(_ context.Context, expectedGen uint64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resnapshots++
	if f.plan == nil {
		f.plan = &checkpoint.BootstrapPlan{Generation: expectedGen + 1}
	} else if f.plan.Generation == expectedGen {
		f.plan.Generation++
		f.plan.Completed = false
		f.plan.TotalChunks = 0
		f.plan.Boundaries = nil
		f.plan.StartClusterTime = bson.Timestamp{}
	}
	f.streamState = nil
	return true, nil
}

type fakePartitionManager struct {
	topo     partition.Topology
	stopped  atomic.Bool
	released atomic.Int32
}

func (f *fakePartitionManager) Initialize(_ context.Context) error { return nil }
func (f *fakePartitionManager) StartMonitor()                      {}
func (f *fakePartitionManager) StopMonitor()                       {}
func (f *fakePartitionManager) CurrentTopology(_ context.Context) (partition.Topology, error) {
	return f.topo, nil
}

func (f *fakePartitionManager) MarkReleased(_ context.Context, _ uint64, _ bson.Timestamp) error {
	f.released.Add(1)
	return nil
}

func (f *fakePartitionManager) WaitAllReleased(_ context.Context, _ partition.Topology) (bool, bool, error) {
	return true, false, nil
}
func (f *fakePartitionManager) SetTopologyChangedCallback(_ func(partition.Topology)) {}
func (f *fakePartitionManager) SetFenceCallback(_ func())                             {}
func (f *fakePartitionManager) SetHealthCallback(_ func(bool))                        {}
func (f *fakePartitionManager) GetTopology() partition.Topology                       { return f.topo }

func (f *fakePartitionManager) Stop(_ context.Context) error {
	f.stopped.Store(true)
	return nil
}

func testConfig() config.Config {
	cfg := config.Config{
		MongoDB: config.MongoDB{
			Connection: config.Connection{
				URI:        "mongodb://localhost:27017/?replicaSet=rs0",
				Database:   "shop",
				Collection: "orders",
			},
		},
		Partition: config.PartitionConfig{
			ConsumerGroup: "cg1",
		},
		Bootstrap: config.BootstrapConfig{
			Chunks:         4,
			MaxConcurrency: 2,
		},
		Checkpoint: config.CheckpointConfig{
			Type:                  config.CheckpointTypeAuto,
			TokenSaveTimeout:      2 * time.Second,
			TokenSaveInterval:     time.Hour,
			ChangeStreamSaveCount: 100,
			BootstrapSaveCount:    100,
			BootstrapSaveInterval: time.Hour,
			IdleHeartbeatInterval: time.Hour,
			MaxIdleTime:           time.Hour,
		},
		GracefulShutdownTimeout: 2 * time.Second,
	}
	cfg.SetDefault()
	return cfg
}

func TestEnsureReplicaSetOrSharded(t *testing.T) {
	tests := []struct {
		name    string
		resp    bson.M
		wantErr bool
	}{
		{name: "replica set", resp: bson.M{"setName": "rs0"}},
		{name: "sharded mongos", resp: bson.M{"msg": "isdbgrid"}},
		{name: "standalone rejected", resp: bson.M{"isWritablePrimary": true}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ps := &partitionStream{
				database: &fakeDatabase{
					runCommandFn: func(_ context.Context, _ any) connection.SingleResult {
						return &fakeSingleResult{doc: tc.resp}
					},
				},
			}
			err := ps.ensureReplicaSetOrSharded(context.Background())
			if tc.wantErr && err == nil {
				t.Fatal("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestIsUnrecoverableResumeError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "code 260 InvalidResumeToken", err: mongo.CommandError{Code: 260, Message: "invalid"}, want: true},
		{name: "code 280 ChangeStreamFatalError", err: mongo.CommandError{Code: 280, Message: "fatal"}, want: true},
		{name: "code 286 ChangeStreamHistoryLost", err: mongo.CommandError{Code: 286, Message: "history lost"}, want: true},
		{name: "NonResumableChangeStreamError label", err: mongo.CommandError{Code: 999, Labels: []string{"NonResumableChangeStreamError"}}, want: true},
		{name: "wrapped string fallback", err: errors.New("resume token was not found in oplog"), want: true},
		{name: "transient network error", err: errors.New("connection reset by peer"), want: false},
	}

	for _, tc := range tests {
		if got := isUnrecoverableResumeError(tc.err); got != tc.want {
			t.Errorf("%s: isUnrecoverableResumeError = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestCommitWorkerChangeStream_CompareAndClearPreservesNewerAck(t *testing.T) {
	saveStarted := make(chan struct{})
	releaseSave := make(chan struct{})
	var firstSave atomic.Bool
	firstSave.Store(true)

	cpMgr := newFakeCheckpointManager()
	cpMgr.saveSlotFn = func(_ context.Context, _ uint64, _, _ int, _ []byte, _ *bson.Timestamp) error {
		if firstSave.CompareAndSwap(true, false) {
			close(saveStarted)
			<-releaseSave
		}
		return nil
	}

	ps := &partitionStream{
		cfg:               testConfig(),
		metric:            metric.NewMetric("shop", "orders"),
		checkpointManager: cpMgr,
	}
	worker := &streamWorker{
		topology:        partition.Topology{Epoch: 7, MemberIndex: 0, TotalMembers: 2},
		partitionID:     0,
		totalPartitions: 2,
	}

	ev1 := message.ChangeEvent{ClusterTime: bson.Timestamp{T: 100, I: 1}}
	ev2 := message.ChangeEvent{ClusterTime: bson.Timestamp{T: 101, I: 1}}

	ack1 := ps.createChangeStreamAck(worker, 1, ev1, []byte("token-1"))
	ack1()
	ack1()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ps.commitWorkerChangeStream(worker)
	}()

	<-saveStarted
	ps.createChangeStreamAck(worker, 2, ev2, []byte("token-2"))()
	ps.createChangeStreamAck(worker, 1, ev1, []byte("stale-token-1"))()
	close(releaseSave)
	wg.Wait()

	worker.commitMutex.Lock()
	pending := bytes.Clone(worker.pendingCommitToken)
	worker.commitMutex.Unlock()
	if string(pending) != "token-2" {
		t.Fatalf("pendingCommitToken = %q, want token-2", pending)
	}

	ps.commitWorkerChangeStream(worker)
	cpMgr.mu.Lock()
	defer cpMgr.mu.Unlock()
	if len(cpMgr.savedTokens) != 2 || string(cpMgr.savedTokens[0]) != "token-1" || string(cpMgr.savedTokens[1]) != "token-2" {
		t.Fatalf("savedTokens = %q, want [token-1 token-2]", cpMgr.savedTokens)
	}
}

func TestFlushBootstrapChunkCheckpoint_CompareAndClearPreservesNewerAck(t *testing.T) {
	saveStarted := make(chan struct{})
	releaseSave := make(chan struct{})
	var firstSave atomic.Bool
	firstSave.Store(true)

	cpMgr := newFakeCheckpointManager()
	cpMgr.saveChunkFn = func(_ context.Context, _ uint64, _ int, _ string, _ any) error {
		if firstSave.CompareAndSwap(true, false) {
			close(saveStarted)
			<-releaseSave
		}
		return nil
	}

	ps := &partitionStream{
		cfg:               testConfig(),
		metric:            metric.NewMetric("shop", "orders"),
		checkpointManager: cpMgr,
	}
	cw := &bootstrapChunkWorker{ctx: context.Background(), generation: 1, chunkID: 0, leaseOwner: "w0#b0"}

	ps.createBootstrapChunkAck(cw, 1, message.ChangeEvent{DocumentKey: message.DocumentKey{ID: "doc-1"}})()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ps.flushBootstrapChunkCheckpoint(cw)
	}()

	<-saveStarted
	ps.createBootstrapChunkAck(cw, 2, message.ChangeEvent{DocumentKey: message.DocumentKey{ID: "doc-2"}})()
	close(releaseSave)
	wg.Wait()

	cw.stateMutex.Lock()
	remaining := cw.pendingCheckpointID
	cw.stateMutex.Unlock()
	if remaining != "doc-2" {
		t.Fatalf("pendingCheckpointID = %v, want doc-2", remaining)
	}

	ps.flushBootstrapChunkCheckpoint(cw)
	cpMgr.mu.Lock()
	defer cpMgr.mu.Unlock()
	if len(cpMgr.savedChunkIDs) != 2 || cpMgr.savedChunkIDs[0] != "doc-1" || cpMgr.savedChunkIDs[1] != "doc-2" {
		t.Fatalf("savedChunkIDs = %v, want [doc-1 doc-2]", cpMgr.savedChunkIDs)
	}
}

func TestChunkedBootstrap_RangeSamplingConcurrencyBatchDelayAndDecodeErrors(t *testing.T) {
	cfg := testConfig()
	cfg.Bootstrap.Chunks = 3
	cfg.Bootstrap.MaxConcurrency = 2
	cfg.Bootstrap.BatchDelay = 2 * time.Millisecond
	cfg.Checkpoint.BootstrapQueryBatchSize = 2

	var (
		activeScans  atomic.Int32
		maxConcScans atomic.Int32
		receivedMu   sync.Mutex
		received     []any
	)

	coll := &fakeCollection{
		aggregateFn: func(_ context.Context, _ any) (connection.Cursor, error) {
			return &fakeCursor{
				docs: []any{
					bson.M{"_id": "a"},
					bson.M{"_id": "b"},
					bson.M{"_id": "c"},
					bson.M{"_id": "d"},
					bson.M{"_id": "e"},
					bson.M{"_id": "f"},
				},
			}, nil
		},
		findFn: func(_ context.Context, filter any) (connection.Cursor, error) {
			cur := activeScans.Add(1)
			for {
				prev := maxConcScans.Load()
				if cur <= prev || maxConcScans.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
			activeScans.Add(-1)

			if d, ok := filter.(bson.D); ok {
				for _, e := range d {
					if e.Key == "$expr" {
						t.Errorf("range bootstrap filter must not use $expr: %v", d)
					}
				}
			}
			return &fakeCursor{
				docs: []any{bson.M{"_id": "d1"}, bson.M{"_id": "d2"}, bson.M{"_id": "d3"}},
			}, nil
		},
	}

	cpMgr := newFakeCheckpointManager()
	m := metric.NewMetric("shop", "orders")
	ps := &partitionStream{
		cfg:                   cfg,
		metric:                m,
		database:              &fakeDatabase{},
		collection:            coll,
		checkpointManager:     cpMgr,
		activeBootstrapChunks: make(map[int]*bootstrapChunkWorker),
		workerID:              "w1",
		listener: func(lc *ListenerContext) error {
			if !lc.IsBootstrap || !lc.Message.IsBootstrap {
				t.Errorf("expected IsBootstrap=true")
			}
			receivedMu.Lock()
			received = append(received, lc.Message.DocumentID)
			receivedMu.Unlock()
			lc.Ack()
			return nil
		},
	}

	if err := ps.runChunkedBootstrap(context.Background()); err != nil {
		t.Fatalf("runChunkedBootstrap failed: %v", err)
	}
	if maxConcScans.Load() > 2 {
		t.Errorf("max concurrent bootstrap scans = %d, want <= 2", maxConcScans.Load())
	}
	if len(received) != 9 || m.GetBootstrapDocumentTotal() != 9 || m.GetBootstrapStatus() {
		t.Errorf("unexpected bootstrap outcome: received=%d metric=%d active=%v",
			len(received), m.GetBootstrapDocumentTotal(), m.GetBootstrapStatus())
	}
	if cpMgr.plan == nil || !cpMgr.plan.Completed || cpMgr.streamState == nil {
		t.Fatalf("expected completed BootstrapPlan and initialized StreamState, got plan=%+v state=%+v",
			cpMgr.plan, cpMgr.streamState)
	}

	// Decode error must propagate cleanly.
	coll.findFn = func(_ context.Context, _ any) (connection.Cursor, error) {
		return &fakeCursor{docs: []any{bson.M{"_id": "bad"}}, decodeErr: errors.New("corrupt bson")}, nil
	}
	if err := ps.scanBootstrapChunk(context.Background(), cpMgr.plan, 0, "w1#b0", nil); err == nil {
		t.Fatal("expected decode error to propagate, got nil")
	}
}

type recordingEventHandler struct {
	mu     sync.Mutex
	events []string
}

func (r *recordingEventHandler) BeforePartitionStart(_ int) { r.add("before-start") }
func (r *recordingEventHandler) AfterPartitionStart(_ int)  { r.add("after-start") }
func (r *recordingEventHandler) BeforePartitionStop(_ int)  { r.add("before-stop") }
func (r *recordingEventHandler) AfterPartitionStop(_ int)   { r.add("after-stop") }
func (r *recordingEventHandler) add(ev string) {
	r.mu.Lock()
	r.events = append(r.events, ev)
	r.mu.Unlock()
}

func TestDynamicReconcile_TwoPhaseHandoffAndOplogRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cpMgr := newFakeCheckpointManager()
	tBoot := bson.Timestamp{T: 1700000000, I: 1}
	cpMgr.plan = &checkpoint.BootstrapPlan{Generation: 1, StartClusterTime: tBoot, TotalChunks: 1, Completed: true}
	cpMgr.streamState = &checkpoint.StreamState{Epoch: 0, TotalMembers: 0, HandoffClusterTime: tBoot}

	var watchCalls atomic.Int32
	csColl := &fakeCollection{
		watchFn: func(_ context.Context, _ any, _ ...options.Lister[options.ChangeStreamOptions]) (connection.ChangeStream, error) {
			if watchCalls.Add(1) == 1 {
				return nil, mongo.CommandError{Code: 286, Message: "ChangeStreamHistoryLost"}
			}
			cancel()
			return nil, context.Canceled
		},
	}

	topo := partition.Topology{Epoch: 111, MemberID: "w1", MemberIDs: []string{"w1"}, MemberIndex: 0, TotalMembers: 1}
	pm := &fakePartitionManager{topo: topo}
	m := metric.NewMetric("shop", "orders")
	ps := &partitionStream{
		cfg:                    testConfig(),
		ctx:                    ctx,
		cancel:                 cancel,
		metric:                 m,
		database:               &fakeDatabase{},
		collection:             &fakeCollection{},
		changeStreamCollection: csColl,
		checkpointManager:      cpMgr,
		partitionManager:       pm,
		activeBootstrapChunks:  make(map[int]*bootstrapChunkWorker),
		reconcileCh:            make(chan struct{}, 1),
		eventHandler:           models.DefaultEventHandler,
		workerID:               "w1",
		listener:               func(_ *ListenerContext) error { return nil },
	}
	ps.bootstrapGen.Store(1)

	handler := &recordingEventHandler{}
	ps.SetEventHandler(handler)

	if ok := ps.reconcileToTopology(ctx, topo); !ok {
		t.Fatal("reconcileToTopology failed")
	}

	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for oplog recovery cycle")
	}

	if err := ps.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	if m.GetResumeTokenExpiredTotal() != 1 || cpMgr.resnapshots != 1 {
		t.Errorf("expected 1 resnapshot trigger, got metric=%d cp=%d", m.GetResumeTokenExpiredTotal(), cpMgr.resnapshots)
	}
	if pm.released.Load() != 1 || !pm.stopped.Load() {
		t.Errorf("expected MarkReleased=1 and Stop=true, got released=%d stopped=%v", pm.released.Load(), pm.stopped.Load())
	}

	ps.SetEventHandler(nil)
	if ps.getEventHandler() == nil {
		t.Error("expected non-nil default event handler after SetEventHandler(nil)")
	}
}

func TestStartAndManageChangeStream_EventsIdleProbeAndHighwatermark(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var receivedOps []message.OperationType
	cpMgr := newFakeCheckpointManager()
	m := metric.NewMetric("shop", "orders")
	cs := &fakeChangeStream{
		events: []message.ChangeEvent{
			{
				OperationType: "insert",
				DocumentKey:   message.DocumentKey{ID: "d1"},
				FullDocument:  bson.M{"_id": "d1", "n": 1},
				Namespace:     message.Namespace{Database: "shop", Collection: "orders"},
				ClusterTime:   bson.Timestamp{T: 1700000010, I: 1},
			},
			{
				OperationType: "update",
				DocumentKey:   message.DocumentKey{ID: "d1"},
				FullDocument:  bson.M{"_id": "d1", "n": 2},
				UpdateDescription: &message.UpdateDescription{
					UpdatedFields: bson.M{"n": 2},
				},
				Namespace:   message.Namespace{Database: "shop", Collection: "orders"},
				ClusterTime: bson.Timestamp{T: 1700000011, I: 1},
			},
			{
				OperationType: "delete",
				DocumentKey:   message.DocumentKey{ID: "d1"},
				Namespace:     message.Namespace{Database: "shop", Collection: "orders"},
				ClusterTime:   bson.Timestamp{T: 1700000012, I: 1},
			},
		},
		tokens: [][]byte{[]byte("t1"), []byte("t2"), []byte("t3")},
	}

	csColl := &fakeCollection{
		watchFn: func(_ context.Context, _ any, _ ...options.Lister[options.ChangeStreamOptions]) (connection.ChangeStream, error) {
			return cs, nil
		},
	}

	ps := &partitionStream{
		cfg:                    testConfig(),
		ctx:                    ctx,
		cancel:                 cancel,
		metric:                 m,
		database:               &fakeDatabase{},
		changeStreamCollection: csColl,
		checkpointManager:      cpMgr,
		partitionManager:       &fakePartitionManager{},
		activeBootstrapChunks:  make(map[int]*bootstrapChunkWorker),
		eventHandler:           models.DefaultEventHandler,
		listener: func(lc *ListenerContext) error {
			receivedOps = append(receivedOps, lc.Message.OperationType)
			lc.Ack()
			return nil
		},
	}

	worker := &streamWorker{
		topology:        partition.Topology{Epoch: 5, MemberIndex: 0, TotalMembers: 1},
		partitionID:     0,
		totalPartitions: 1,
		ctx:             ctx,
		lastEventTime:   time.Now(),
	}
	progressed := false
	err := ps.startAndManageChangeStream(worker, nil, nil, func() { progressed = true })
	if err == nil {
		t.Fatal("expected error on unexpected stream EOF while ctx is active")
	}
	if !progressed {
		t.Error("expected onProgress callback to be invoked")
	}
	if !slices.Equal(receivedOps, []message.OperationType{message.OperationInsert, message.OperationUpdate, message.OperationDelete}) {
		t.Errorf("receivedOps = %v, want [insert update delete]", receivedOps)
	}

	// Verify two-step lossless idle probe watermark advances clusterTime monotonically.
	var pendingProbe bson.Timestamp
	lastCheck := time.Now().Add(-time.Minute)
	ps.database = &fakeDatabase{
		runCommandFn: func(_ context.Context, _ any) connection.SingleResult {
			return &fakeSingleResult{doc: bson.M{
				"lastWrite": bson.M{"majorityOpTime": bson.M{"ts": bson.Timestamp{T: 1700000099, I: 2}}},
			}}
		},
	}
	// Step 1 captures majorityOpTime.
	ps.advanceIdleProbeWatermark(worker, &pendingProbe, &lastCheck, time.Second)
	if pendingProbe != (bson.Timestamp{T: 1700000099, I: 2}) {
		t.Fatalf("pendingProbe = %v, want {1700000099 2}", pendingProbe)
	}
	// Step 2 (after empty TryNext) advances worker clusterTime.
	ps.advanceIdleProbeWatermark(worker, &pendingProbe, &lastCheck, time.Second)
	if pendingProbe != (bson.Timestamp{}) || worker.lastClusterTime != (bson.Timestamp{T: 1700000099, I: 2}) {
		t.Fatalf("idle probe did not advance lastClusterTime: probe=%v last=%v", pendingProbe, worker.lastClusterTime)
	}

	// Verify highwatermark saves opTime and clears pending token.
	if err := ps.updateResumeTokenToHighwatermark(worker, &fakeChangeStream{tokens: [][]byte{[]byte("t4-hwm")}, idx: 1}); err != nil {
		t.Fatalf("updateResumeTokenToHighwatermark failed: %v", err)
	}
	if string(worker.lastAckedToken) != "t4-hwm" {
		t.Errorf("lastAckedToken = %q, want t4-hwm", worker.lastAckedToken)
	}

	// Verify mongos $clusterTime.clusterTime decoding (without operationTime/lastWrite).
	shardedPS := &partitionStream{
		database: &fakeDatabase{
			runCommandFn: func(_ context.Context, _ any) connection.SingleResult {
				return &fakeSingleResult{
					doc: bson.D{
						{Key: "msg", Value: "isdbgrid"},
						{Key: "$clusterTime", Value: bson.D{{Key: "clusterTime", Value: bson.Timestamp{T: 1700009999, I: 7}}}},
					},
				}
			},
		},
	}
	ct, err := shardedPS.fetchMajorityOperationTime(context.Background())
	if err != nil || ct == nil || *ct != (bson.Timestamp{T: 1700009999, I: 7}) {
		t.Fatalf("mongos $clusterTime decode = (%v, %v), want ({1700009999 7}, nil)", ct, err)
	}
}

func TestManualCheckpointMode_DoesNotAutoCommitOnStop(t *testing.T) {
	cfg := testConfig()
	cfg.Checkpoint.Type = config.CheckpointTypeManual
	cpMgr := newFakeCheckpointManager()
	ctx, cancel := context.WithCancel(context.Background())

	worker := &streamWorker{
		topology:           partition.Topology{Epoch: 1, MemberIndex: 0, TotalMembers: 1},
		partitionID:        0,
		totalPartitions:    1,
		ctx:                ctx,
		cancel:             cancel,
		pendingCommitToken: []byte("uncommitted-manual-token"),
		pendingCommitSeq:   1,
	}
	ps := &partitionStream{
		cfg:                   cfg,
		ctx:                   ctx,
		cancel:                cancel,
		metric:                metric.NewMetric("shop", "orders"),
		checkpointManager:     cpMgr,
		partitionManager:      &fakePartitionManager{},
		activeWorker:          worker,
		activeBootstrapChunks: make(map[int]*bootstrapChunkWorker),
		eventHandler:          models.DefaultEventHandler,
	}

	if err := ps.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if len(cpMgr.savedTokens) != 0 {
		t.Fatalf("manual checkpoint mode auto-committed %d tokens during Stop()", len(cpMgr.savedTokens))
	}
}

func TestChangeStreamPipeline_SingleVsMultiMember(t *testing.T) {
	if got := buildPartitionedChangeStreamPipeline(0, 1); len(got) != 1 {
		t.Fatalf("single-member pipeline should have 1 $match stage (no $expr), got %d", len(got))
	}
	if got := buildPartitionedChangeStreamPipeline(2, 4); len(got) != 2 {
		t.Fatalf("multi-member pipeline should have 2 $match stages, got %d", len(got))
	}
}

func rawID(t *testing.T, v any) bson.RawValue {
	t.Helper()
	typ, data, err := bson.MarshalValue(v)
	if err != nil {
		t.Fatalf("MarshalValue(%v): %v", v, err)
	}
	return bson.RawValue{Type: typ, Value: data}
}

func TestRangeBootstrap_BoundariesRangesAndFilters(t *testing.T) {
	if got := selectRangeBoundaries([]bson.RawValue{rawID(t, "only")}, 4); len(got) != 0 {
		t.Fatalf("expected 0 boundaries for 1 doc, got %d", len(got))
	}
	r0 := resolveBootstrapRange(0, nil)
	if r0.empty || r0.hasLower || r0.hasUpper {
		t.Fatalf("chunk 0 with 0 boundaries should be unbounded, got %+v", r0)
	}
	if !resolveBootstrapRange(1, nil).empty {
		t.Fatal("chunk 1 with 0 boundaries should be empty")
	}

	ids := make([]bson.RawValue, 12)
	for i := range 12 {
		ids[i] = rawID(t, int32(i))
	}
	bounds := selectRangeBoundaries(ids, 4)
	if len(bounds) != 3 {
		t.Fatalf("boundaries len = %d, want 3", len(bounds))
	}
	for i, want := range []int32{3, 6, 9} {
		var got int32
		if err := bounds[i].Unmarshal(&got); err != nil || got != want {
			t.Errorf("bounds[%d] = (%d, %v), want %d", i, got, err, want)
		}
	}

	f1 := createRangeBootstrapFilter(resolveBootstrapRange(1, bounds), nil)
	f1Cond := f1[0].Value.(bson.D)
	if len(f1Cond) != 2 || f1Cond[0].Key != "$gte" || f1Cond[1].Key != "$lt" {
		t.Fatalf("chunk 1 fresh filter = %v, want {$gte, $lt}", f1Cond)
	}
	f1Resume := createRangeBootstrapFilter(resolveBootstrapRange(1, bounds), int32(4))
	f1ResumeCond := f1Resume[0].Value.(bson.D)
	if len(f1ResumeCond) != 2 || f1ResumeCond[0].Key != "$gt" || f1ResumeCond[1].Key != "$lt" {
		t.Fatalf("chunk 1 resumed filter = %v, want {$gt, $lt}", f1ResumeCond)
	}
}

func TestBuildChangeStreamOptions_FullDocumentAndMaxAwaitTime(t *testing.T) {
	cfg := testConfig()
	cfg.ChangeStream.FullDocument = config.FullDocumentDefault
	cfg.ChangeStream.MaxAwaitTime = 10 * time.Second
	cfg.Checkpoint.IdleHeartbeatInterval = 3 * time.Second
	ps := &partitionStream{cfg: cfg}

	builder := ps.buildChangeStreamOptions(0, nil, nil)
	var csOpts options.ChangeStreamOptions
	for _, fn := range builder.List() {
		if err := fn(&csOpts); err != nil {
			t.Fatalf("apply ChangeStreamOptions: %v", err)
		}
	}
	if csOpts.FullDocument == nil || *csOpts.FullDocument != options.Default {
		t.Errorf("FullDocument = %v, want default", csOpts.FullDocument)
	}
	if csOpts.MaxAwaitTime == nil || *csOpts.MaxAwaitTime != 3*time.Second {
		t.Errorf("MaxAwaitTime = %v, want 3s (clamped to IdleHeartbeatInterval)", csOpts.MaxAwaitTime)
	}
}

type fakeClientForStream struct {
	connection.Client
	db *fakeDatabase
}

func (c *fakeClientForStream) Database(_ string) connection.Database { return c.db }

func TestNewPartitionStream_ReadPreferenceRouting(t *testing.T) {
	db := &fakeDatabase{}
	client := &fakeClientForStream{db: db}

	cfg := testConfig()
	cfg.MongoDB.Connection.ReadPreference = config.ReadPreferenceSecondaryPreferred
	cfg.SetDefault()

	psIface := NewPartitionStream(client, cfg, metric.NewMetric("shop", "orders"), func(_ *ListenerContext) error { return nil }, "w1")
	ps := psIface.(*partitionStream)

	if ps.streamReadPref == nil || ps.streamReadPref.Mode() != readpref.SecondaryPreferredMode {
		t.Fatalf("streamReadPref = %v, want SecondaryPreferred", ps.streamReadPref)
	}
	if db.collectionOptCall != 1 {
		t.Errorf("expected CollectionWithOptions for non-primary bootstrap, got %d", db.collectionOptCall)
	}
	foundSecPref := false
	foundPrimary := false
	for _, rp := range db.readPrefs {
		if rp != nil && rp.Mode() == readpref.SecondaryPreferredMode {
			foundSecPref = true
		}
		if rp != nil && rp.Mode() == readpref.PrimaryMode {
			foundPrimary = true
		}
	}
	if !foundSecPref || !foundPrimary {
		t.Errorf("expected both SecondaryPreferred and Primary readPrefs, got %v", db.readPrefs)
	}
}
