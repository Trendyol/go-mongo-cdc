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

func (cs *fakeChangeStream) Next(ctx context.Context) bool {
	return cs.TryNext(ctx)
}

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
	return &fakeSingleResult{doc: bson.M{"setName": "rs0", "operationTime": bson.Timestamp{T: 1700000000, I: 1}}}
}

type fakeCheckpointManager struct {
	mu                      sync.Mutex
	saveResumeTokenFn       func(ctx context.Context, partitionID int, token []byte, ct *bson.Timestamp) error
	getResumeTokenFn        func(ctx context.Context, partitionID int) ([]byte, *bson.Timestamp, error)
	clearResumeTokenFn      func(ctx context.Context, partitionID int) error
	saveBootstrapProgressFn func(ctx context.Context, partitionID int, lastID any) error
	getBootstrapProgressFn  func(ctx context.Context, partitionID int) (any, error)
	clearBootstrapFn        func(ctx context.Context, partitionID int) error
	saveBootstrapCTFn       func(ctx context.Context, partitionID int, ct bson.Timestamp) error
	hasActiveStreamCPFn     func(ctx context.Context) (bool, error)

	plan             *checkpoint.BootstrapPlan
	savedTokens      [][]byte
	savedBootstrapID []any
	clearedTokens    int
	clearedBootstrap int
	ensuredPlanDone  int
}

func (f *fakeCheckpointManager) GetCheckpoint(ctx context.Context, partitionID int) (*checkpoint.Info, error) {
	tok, ct, err := f.GetResumeToken(ctx, partitionID)
	if err != nil {
		return nil, err
	}
	bootID, err := f.GetBootstrapProgress(ctx, partitionID)
	if err != nil {
		return nil, err
	}
	if len(tok) == 0 && ct == nil && bootID == nil {
		return nil, nil
	}
	info := &checkpoint.Info{
		PartitionID:     partitionID,
		ResumeToken:     tok,
		BootstrapLastID: bootID,
		IsBootstrapping: bootID != nil,
	}
	if ct != nil {
		info.LastClusterTime = *ct
	}
	return info, nil
}

func (f *fakeCheckpointManager) SaveResumeToken(ctx context.Context, partitionID int, token []byte, ct *bson.Timestamp) error {
	if f.saveResumeTokenFn != nil {
		if err := f.saveResumeTokenFn(ctx, partitionID, token, ct); err != nil {
			return err
		}
	}
	f.mu.Lock()
	f.savedTokens = append(f.savedTokens, bytes.Clone(token))
	f.mu.Unlock()
	return nil
}

func (f *fakeCheckpointManager) GetResumeToken(ctx context.Context, partitionID int) ([]byte, *bson.Timestamp, error) {
	if f.getResumeTokenFn != nil {
		return f.getResumeTokenFn(ctx, partitionID)
	}
	return nil, nil, nil
}

func (f *fakeCheckpointManager) ClearResumeToken(ctx context.Context, partitionID int) error {
	f.mu.Lock()
	f.clearedTokens++
	f.mu.Unlock()
	if f.clearResumeTokenFn != nil {
		return f.clearResumeTokenFn(ctx, partitionID)
	}
	return nil
}

func (f *fakeCheckpointManager) SaveBootstrapProgress(ctx context.Context, partitionID int, lastID any) error {
	if f.saveBootstrapProgressFn != nil {
		if err := f.saveBootstrapProgressFn(ctx, partitionID, lastID); err != nil {
			return err
		}
	}
	f.mu.Lock()
	f.savedBootstrapID = append(f.savedBootstrapID, lastID)
	f.mu.Unlock()
	return nil
}

func (f *fakeCheckpointManager) GetBootstrapProgress(ctx context.Context, partitionID int) (any, error) {
	if f.getBootstrapProgressFn != nil {
		return f.getBootstrapProgressFn(ctx, partitionID)
	}
	return nil, nil
}

func (f *fakeCheckpointManager) ClearBootstrapProgress(ctx context.Context, partitionID int) error {
	f.mu.Lock()
	f.clearedBootstrap++
	f.mu.Unlock()
	if f.clearBootstrapFn != nil {
		return f.clearBootstrapFn(ctx, partitionID)
	}
	return nil
}

func (f *fakeCheckpointManager) SaveBootstrapClusterTime(ctx context.Context, partitionID int, ct bson.Timestamp) error {
	if f.saveBootstrapCTFn != nil {
		return f.saveBootstrapCTFn(ctx, partitionID, ct)
	}
	return nil
}

func (f *fakeCheckpointManager) GetBootstrapPlan(_ context.Context) (*checkpoint.BootstrapPlan, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.plan == nil {
		return nil, nil
	}
	cp := *f.plan
	cp.CompletedPartitions = slices.Clone(f.plan.CompletedPartitions)
	cp.Boundaries = slices.Clone(f.plan.Boundaries)
	return &cp, nil
}

func (f *fakeCheckpointManager) CreateBootstrapPlan(_ context.Context, plan checkpoint.BootstrapPlan) (*checkpoint.BootstrapPlan, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.plan == nil {
		cp := plan
		cp.CompletedPartitions = slices.Clone(plan.CompletedPartitions)
		cp.Boundaries = slices.Clone(plan.Boundaries)
		f.plan = &cp
	}
	out := *f.plan
	out.CompletedPartitions = slices.Clone(f.plan.CompletedPartitions)
	out.Boundaries = slices.Clone(f.plan.Boundaries)
	return &out, nil
}

func (f *fakeCheckpointManager) MarkBootstrapPartitionCompleted(_ context.Context, partitionID, totalPartition int) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.plan == nil {
		return true, nil
	}
	if !slices.Contains(f.plan.CompletedPartitions, partitionID) {
		f.plan.CompletedPartitions = append(f.plan.CompletedPartitions, partitionID)
	}
	if f.plan.Completed || (totalPartition > 0 && len(f.plan.CompletedPartitions) >= totalPartition) {
		f.plan.Completed = true
		return true, nil
	}
	return false, nil
}

func (f *fakeCheckpointManager) MarkBootstrapPlanCompleted(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.plan != nil {
		f.plan.Completed = true
	}
	return nil
}

func (f *fakeCheckpointManager) EnsureBootstrapPlanCompleted(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensuredPlanDone++
	if f.plan == nil {
		f.plan = &checkpoint.BootstrapPlan{Strategy: config.BootstrapStrategyHash, Completed: true}
	} else {
		f.plan.Completed = true
	}
	return nil
}

func (f *fakeCheckpointManager) HasActiveStreamCheckpoints(ctx context.Context) (bool, error) {
	if f.hasActiveStreamCPFn != nil {
		return f.hasActiveStreamCPFn(ctx)
	}
	return false, nil
}

type fakePartitionManager struct {
	owned   bool
	stopped atomic.Bool
}

func (f *fakePartitionManager) Initialize(_ context.Context) error { return nil }
func (f *fakePartitionManager) StartMonitor()                      {}
func (f *fakePartitionManager) StopMonitor()                       {}
func (f *fakePartitionManager) AcquirePartitions(_ context.Context) ([]int, error) {
	return []int{0}, nil
}
func (f *fakePartitionManager) ReleasePartitions(_ context.Context) error  { return nil }
func (f *fakePartitionManager) ResyncPartitions(_ context.Context) error   { return nil }
func (f *fakePartitionManager) SetBeforeReleaseCallback(_ func([]int))     {}
func (f *fakePartitionManager) SetPartitionsChangedCallback(_ func([]int)) {}
func (f *fakePartitionManager) SetHealthCallback(_ func(bool))             {}
func (f *fakePartitionManager) VerifyPartitionOwnership(_ context.Context, _ int) bool {
	return f.owned
}
func (f *fakePartitionManager) GetAssignedPartitions() []int { return []int{0} }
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
			ConsumerGroup:  "cg1",
			TotalPartition: 4,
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

	cpMgr := &fakeCheckpointManager{
		saveResumeTokenFn: func(_ context.Context, _ int, _ []byte, _ *bson.Timestamp) error {
			if firstSave.CompareAndSwap(true, false) {
				close(saveStarted)
				<-releaseSave
			}
			return nil
		},
	}

	ps := &partitionStream{
		cfg:               testConfig(),
		metric:            metric.NewMetric("shop", "orders"),
		checkpointManager: cpMgr,
	}
	worker := &streamWorker{partitionID: 0}

	ev1 := message.ChangeEvent{ClusterTime: bson.Timestamp{T: 100, I: 1}}
	ev2 := message.ChangeEvent{ClusterTime: bson.Timestamp{T: 101, I: 1}}

	// Ack token1 (idempotent even if called twice) and start committing it in background.
	ack1 := ps.createChangeStreamAck(worker, 1, ev1, []byte("token-1"))
	ack1()
	ack1()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ps.commitWorkerChangeStream(worker)
	}()

	// While save of token-1 is in flight, ack token-2 (seq 2), then an out-of-order stale ack (seq 1).
	<-saveStarted
	ps.createChangeStreamAck(worker, 2, ev2, []byte("token-2"))()
	ps.createChangeStreamAck(worker, 1, ev1, []byte("stale-token-1"))()
	close(releaseSave)
	wg.Wait()

	// token-2 MUST still be pending (not clobbered by save-1's cleanup).
	worker.commitMutex.Lock()
	pending := bytes.Clone(worker.pendingCommitToken)
	worker.commitMutex.Unlock()
	if string(pending) != "token-2" {
		t.Fatalf("pendingCommitToken = %q, want token-2 (newer ack was clobbered!)", pending)
	}

	// Second commit flushes token-2 and clears pending.
	ps.commitWorkerChangeStream(worker)
	worker.commitMutex.Lock()
	pendingAfter := bytes.Clone(worker.pendingCommitToken)
	worker.commitMutex.Unlock()
	if len(pendingAfter) != 0 {
		t.Fatalf("expected empty pendingCommitToken after second commit, got %q", pendingAfter)
	}

	cpMgr.mu.Lock()
	defer cpMgr.mu.Unlock()
	if len(cpMgr.savedTokens) != 2 || string(cpMgr.savedTokens[0]) != "token-1" || string(cpMgr.savedTokens[1]) != "token-2" {
		t.Fatalf("savedTokens = %q, want [token-1 token-2]", cpMgr.savedTokens)
	}
}

func TestFlushBootstrapStateCheckpoint_CompareAndClearPreservesNewerAck(t *testing.T) {
	saveStarted := make(chan struct{})
	releaseSave := make(chan struct{})
	var firstSave atomic.Bool
	firstSave.Store(true)

	cpMgr := &fakeCheckpointManager{
		saveBootstrapProgressFn: func(_ context.Context, _ int, _ any) error {
			if firstSave.CompareAndSwap(true, false) {
				close(saveStarted)
				<-releaseSave
			}
			return nil
		},
	}

	ps := &partitionStream{
		cfg:               testConfig(),
		metric:            metric.NewMetric("shop", "orders"),
		checkpointManager: cpMgr,
	}
	worker := &streamWorker{partitionID: 0}
	state := &bootstrapProcessState{}

	ps.createBootstrapAck(worker, 1, message.ChangeEvent{DocumentKey: message.DocumentKey{ID: "doc-1"}}, state)()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ps.flushBootstrapStateCheckpoint(worker, state)
	}()

	<-saveStarted
	ps.createBootstrapAck(worker, 2, message.ChangeEvent{DocumentKey: message.DocumentKey{ID: "doc-2"}}, state)()
	close(releaseSave)
	wg.Wait()

	state.pendingCheckpointMutex.Lock()
	remaining := state.pendingCheckpointID
	state.pendingCheckpointMutex.Unlock()
	if remaining != "doc-2" {
		t.Fatalf("pendingCheckpointID = %v, want doc-2", remaining)
	}

	ps.flushBootstrapStateCheckpoint(worker, state)
	cpMgr.mu.Lock()
	defer cpMgr.mu.Unlock()
	if len(cpMgr.savedBootstrapID) != 2 || cpMgr.savedBootstrapID[0] != "doc-1" || cpMgr.savedBootstrapID[1] != "doc-2" {
		t.Fatalf("savedBootstrapID = %v, want [doc-1 doc-2]", cpMgr.savedBootstrapID)
	}
}

func TestBootstrapPartition_ProcessesDocumentsAndPropagatesDecodeErrors(t *testing.T) {
	var received []any
	cpMgr := &fakeCheckpointManager{}
	m := metric.NewMetric("shop", "orders")
	coll := &fakeCollection{
		findFn: func(_ context.Context, _ any) (connection.Cursor, error) {
			return &fakeCursor{
				docs: []any{
					bson.M{"_id": "id-1", "v": 1},
					bson.M{"_id": "id-2", "v": 2},
				},
			}, nil
		},
	}

	ps := &partitionStream{
		cfg:               testConfig(),
		metric:            m,
		collection:        coll,
		checkpointManager: cpMgr,
		listener: func(lc *ListenerContext) error {
			if !lc.IsBootstrap || !lc.Message.IsBootstrap {
				t.Errorf("expected IsBootstrap=true")
			}
			received = append(received, lc.Message.DocumentID)
			lc.Ack()
			return nil
		},
	}

	worker := &streamWorker{partitionID: 1, ctx: context.Background()}
	if err := ps.bootstrapPartition(worker); err != nil {
		t.Fatalf("bootstrapPartition failed: %v", err)
	}
	if !slices.Equal(received, []any{"id-1", "id-2"}) {
		t.Errorf("received = %v, want [id-1 id-2]", received)
	}
	if m.GetBootstrapDocumentTotal() != 2 || m.GetInsertTotal() != 2 {
		t.Errorf("metrics mismatch: bootstrap=%d insert=%d", m.GetBootstrapDocumentTotal(), m.GetInsertTotal())
	}
	if cpMgr.clearedBootstrap != 1 {
		t.Errorf("expected ClearBootstrapProgress to be called once, got %d", cpMgr.clearedBootstrap)
	}

	// Decode error must NOT be silently swallowed.
	coll.findFn = func(_ context.Context, _ any) (connection.Cursor, error) {
		return &fakeCursor{
			docs:      []any{bson.M{"_id": "bad"}},
			decodeErr: errors.New("corrupt bson"),
		}, nil
	}
	if err := ps.bootstrapPartition(worker); err == nil {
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

func TestManagePartitionWorkerLifecycle_OplogRecoveryAndStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var watchCalls atomic.Int32
	cpMgr := &fakeCheckpointManager{
		getResumeTokenFn: func(_ context.Context, _ int) ([]byte, *bson.Timestamp, error) {
			if watchCalls.Load() == 0 {
				return []byte("expired-token"), nil, nil
			}
			// After oplog recovery clears checkpoints, cancel context cleanly.
			cancel()
			return nil, nil, context.Canceled
		},
	}

	csColl := &fakeCollection{
		watchFn: func(_ context.Context, _ any, _ ...options.Lister[options.ChangeStreamOptions]) (connection.ChangeStream, error) {
			watchCalls.Add(1)
			return nil, mongo.CommandError{Code: 286, Message: "ChangeStreamHistoryLost"}
		},
	}

	m := metric.NewMetric("shop", "orders")
	pm := &fakePartitionManager{owned: true}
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
		activeStreams:          make(map[int]*streamWorker),
		eventHandler:           models.DefaultEventHandler,
		listener:               func(_ *ListenerContext) error { return nil },
	}

	handler := &recordingEventHandler{}
	ps.SetEventHandler(handler)
	ps.reconcilePartitionAssignments([]int{0})

	// Wait for oplog recovery cycle to cancel context.
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for oplog recovery cycle")
	}

	if err := ps.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	if m.GetResumeTokenExpiredTotal() != 1 {
		t.Errorf("ResumeTokenExpiredTotal = %d, want 1", m.GetResumeTokenExpiredTotal())
	}
	if cpMgr.clearedTokens != 1 || cpMgr.clearedBootstrap != 1 {
		t.Errorf("expected both resume token and bootstrap cleared, got tokens=%d bootstrap=%d",
			cpMgr.clearedTokens, cpMgr.clearedBootstrap)
	}
	if !pm.stopped.Load() {
		t.Error("expected partitionManager.Stop to be called")
	}

	// SetEventHandler(nil) resets cleanly to DefaultEventHandler without panic.
	ps.SetEventHandler(nil)
	if ps.getEventHandler() == nil {
		t.Error("expected non-nil default event handler after SetEventHandler(nil)")
	}
}

func TestStartAndManageChangeStream_EventsHighwatermarkAndUnexpectedClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var receivedOps []message.OperationType
	cpMgr := &fakeCheckpointManager{}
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
		partitionManager:       &fakePartitionManager{owned: true},
		activeStreams:          make(map[int]*streamWorker),
		eventHandler:           models.DefaultEventHandler,
		listener: func(lc *ListenerContext) error {
			receivedOps = append(receivedOps, lc.Message.OperationType)
			lc.Ack()
			return nil
		},
	}

	worker := &streamWorker{partitionID: 0, ctx: ctx, lastEventTime: time.Now()}
	progressed := false
	// When cs finishes without ctx cancel, startAndManageChangeStream must return an error so lifecycle retries.
	err := ps.startAndManageChangeStream(worker, nil, nil, func() { progressed = true })
	if err == nil {
		t.Fatal("expected error on unexpected stream EOF while ctx is active")
	}
	if !progressed {
		t.Error("expected onProgress callback to be invoked once Watch succeeds")
	}
	if !slices.Equal(receivedOps, []message.OperationType{message.OperationInsert, message.OperationUpdate, message.OperationDelete}) {
		t.Errorf("receivedOps = %v, want [insert update delete]", receivedOps)
	}
	if m.GetInsertTotal() != 1 || m.GetUpdateTotal() != 1 || m.GetDeleteTotal() != 1 {
		t.Errorf("unexpected op counts: ins=%d upd=%d del=%d", m.GetInsertTotal(), m.GetUpdateTotal(), m.GetDeleteTotal())
	}

	// Verify highwatermark fallback saves opTime when stream token has not changed AND records metrics + clears pending token.
	worker.lastAckedToken = []byte("t3")
	worker.pendingCommitToken = []byte("t3")
	worker.pendingCommitSeq = worker.lastAckedSeq
	if err := ps.updateResumeTokenToHighwatermark(worker, &fakeChangeStream{tokens: [][]byte{[]byte("t3")}, idx: 1}); err != nil {
		t.Fatalf("updateResumeTokenToHighwatermark fallback failed: %v", err)
	}
	if worker.lastAckedToken != nil || !worker.hasLastClusterTime {
		t.Errorf("expected nil token and recorded clusterTime after highwatermark fallback")
	}
	if len(worker.pendingCommitToken) != 0 {
		t.Errorf("expected stale pendingCommitToken cleared after highwatermark advance, got %q", worker.pendingCommitToken)
	}
	if m.GetCheckpointSaveTotal() < 1 || m.GetLastCheckpointTime() == 0 {
		t.Errorf("expected highwatermark save to update checkpoint metrics")
	}

	// Verify highwatermark with new token saves the new token directly.
	if err := ps.updateResumeTokenToHighwatermark(worker, &fakeChangeStream{tokens: [][]byte{[]byte("t4-hwm")}, idx: 1}); err != nil {
		t.Fatalf("updateResumeTokenToHighwatermark token save failed: %v", err)
	}
	if string(worker.lastAckedToken) != "t4-hwm" {
		t.Errorf("lastAckedToken = %q, want t4-hwm", worker.lastAckedToken)
	}

	// Verify mongos $clusterTime.clusterTime decoding (without operationTime).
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
	ct, err := shardedPS.fetchCurrentDbOperationTime(context.Background())
	if err != nil || ct == nil || *ct != (bson.Timestamp{T: 1700009999, I: 7}) {
		t.Fatalf("mongos $clusterTime decode = (%v, %v), want ({1700009999 7}, nil)", ct, err)
	}
}

func TestRunBootstrapPhase_ScopesBootstrapActiveAndReusesStartOpTime(t *testing.T) {
	m := metric.NewMetric("shop", "orders")
	var savedCT bson.Timestamp
	cpMgr := &fakeCheckpointManager{
		saveBootstrapCTFn: func(_ context.Context, _ int, ct bson.Timestamp) error {
			savedCT = ct
			return nil
		},
	}
	ps := &partitionStream{
		cfg:               testConfig(),
		metric:            m,
		database:          &fakeDatabase{},
		collection:        &fakeCollection{},
		checkpointManager: cpMgr,
		partitionManager:  &fakePartitionManager{owned: true},
		listener:          func(_ *ListenerContext) error { return nil },
	}
	worker := &streamWorker{partitionID: 0, ctx: context.Background()}

	// Fresh bootstrap persists opTime and clears bootstrap_active on exit.
	opTime, err := ps.runBootstrapPhase(worker, nil, nil)
	if err != nil {
		t.Fatalf("fresh runBootstrapPhase failed: %v", err)
	}
	if opTime == nil || savedCT != *opTime {
		t.Fatalf("expected initial opTime persisted: opTime=%v saved=%v", opTime, savedCT)
	}
	if m.GetBootstrapStatus() {
		t.Fatal("bootstrap_active gauge must be false after runBootstrapPhase finishes")
	}

	// Resumed bootstrap reuses persisted opTime without overwriting it.
	existing := bson.Timestamp{T: 1600000000, I: 3}
	savedCT = bson.Timestamp{}
	resumedOpTime, err := ps.runBootstrapPhase(worker, &existing, nil)
	if err != nil {
		t.Fatalf("resumed runBootstrapPhase failed: %v", err)
	}
	if resumedOpTime == nil || *resumedOpTime != existing || savedCT != (bson.Timestamp{}) {
		t.Fatalf("resumed bootstrap must reuse original opTime without overwriting: got=%v saved=%v", resumedOpTime, savedCT)
	}
}

func TestManualCheckpointMode_DoesNotAutoCommitOnStop(t *testing.T) {
	cfg := testConfig()
	cfg.Checkpoint.Type = config.CheckpointTypeManual
	cpMgr := &fakeCheckpointManager{}
	ctx, cancel := context.WithCancel(context.Background())

	worker := &streamWorker{
		partitionID:        0,
		ctx:                ctx,
		cancel:             cancel,
		pendingCommitToken: []byte("uncommitted-manual-token"),
		pendingCommitSeq:   1,
	}
	ps := &partitionStream{
		cfg:               cfg,
		ctx:               ctx,
		cancel:            cancel,
		metric:            metric.NewMetric("shop", "orders"),
		checkpointManager: cpMgr,
		partitionManager:  &fakePartitionManager{owned: true},
		activeStreams:     map[int]*streamWorker{0: worker},
	}

	if err := ps.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if len(cpMgr.savedTokens) != 0 {
		t.Fatalf("manual checkpoint mode auto-committed %d tokens during Stop()", len(cpMgr.savedTokens))
	}
}

func TestPartitionFilterAndPipeline_SingleVsMultiPartition(t *testing.T) {
	singleCfg := testConfig()
	singleCfg.Partition.TotalPartition = 1
	singlePS := &partitionStream{cfg: singleCfg}

	if got := singlePS.buildBootstrapPartitionFilter(0); len(got) != 0 {
		t.Fatalf("single-partition bootstrap filter should be empty, got %v", got)
	}
	if got := singlePS.buildPartitionedChangeStreamPipeline(0); len(got) != 1 {
		t.Fatalf("single-partition pipeline should have 1 $match stage, got %d", len(got))
	}

	multiCfg := testConfig()
	multiCfg.Partition.TotalPartition = 4
	multiPS := &partitionStream{cfg: multiCfg}

	if got := multiPS.buildBootstrapPartitionFilter(2); len(got) != 1 || got[0].Key != "$expr" {
		t.Fatalf("multi-partition bootstrap filter should contain $expr, got %v", got)
	}
	if got := multiPS.buildPartitionedChangeStreamPipeline(2); len(got) != 2 {
		t.Fatalf("multi-partition pipeline should have 2 $match stages, got %d", len(got))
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
	// Fewer than 2 IDs -> nil boundaries; partition 0 gets unbounded, partition >0 is empty.
	if got := selectRangeBoundaries([]bson.RawValue{rawID(t, "only")}, 4); len(got) != 0 {
		t.Fatalf("expected 0 boundaries for 1 doc, got %d", len(got))
	}
	r0 := resolveBootstrapRange(0, nil)
	if r0.empty || r0.hasLower || r0.hasUpper {
		t.Fatalf("partition 0 with 0 boundaries should be unbounded, got %+v", r0)
	}
	if !resolveBootstrapRange(1, nil).empty {
		t.Fatal("partition 1 with 0 boundaries should be empty")
	}

	// 12 sorted IDs split across 4 partitions -> 3 strictly increasing boundaries: idx 3, 6, 9.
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

	// Verify fresh and resumed filters for first, middle, and last partitions (single _id key, no $expr).
	f0 := createRangeBootstrapFilter(resolveBootstrapRange(0, bounds), nil)
	if len(f0) != 1 || f0[0].Key != "_id" {
		t.Fatalf("partition 0 filter = %v, want single _id predicate", f0)
	}
	f1 := createRangeBootstrapFilter(resolveBootstrapRange(1, bounds), nil)
	f1Cond := f1[0].Value.(bson.D)
	if len(f1Cond) != 2 || f1Cond[0].Key != "$gte" || f1Cond[1].Key != "$lt" {
		t.Fatalf("partition 1 fresh filter = %v, want {$gte, $lt}", f1Cond)
	}
	f1Resume := createRangeBootstrapFilter(resolveBootstrapRange(1, bounds), int32(4))
	f1ResumeCond := f1Resume[0].Value.(bson.D)
	if len(f1ResumeCond) != 2 || f1ResumeCond[0].Key != "$gt" || f1ResumeCond[1].Key != "$lt" {
		t.Fatalf("partition 1 resumed filter = %v, want {$gt, $lt}", f1ResumeCond)
	}
	f3 := createRangeBootstrapFilter(resolveBootstrapRange(3, bounds), nil)
	f3Cond := f3[0].Value.(bson.D)
	if len(f3Cond) != 1 || f3Cond[0].Key != "$gte" {
		t.Fatalf("partition 3 fresh filter = %v, want {$gte}", f3Cond)
	}
	f3Resume := createRangeBootstrapFilter(resolveBootstrapRange(3, bounds), int32(10))
	f3ResumeCond := f3Resume[0].Value.(bson.D)
	if len(f3ResumeCond) != 1 || f3ResumeCond[0].Key != "$gt" {
		t.Fatalf("partition 3 resumed filter = %v, want {$gt}", f3ResumeCond)
	}
}

func TestRangeBootstrap_SamplingBarrierConcurrencyAndBatchDelay(t *testing.T) {
	cfg := testConfig()
	cfg.Partition.TotalPartition = 3
	cfg.Bootstrap.Strategy = config.BootstrapStrategyRange
	cfg.Bootstrap.MaxConcurrency = 2
	cfg.Bootstrap.BatchDelay = 5 * time.Millisecond
	cfg.Checkpoint.BootstrapQueryBatchSize = 2

	var (
		sampleCalls  atomic.Int32
		activeScans  atomic.Int32
		maxConcScans atomic.Int32
		seenFilters  sync.Mutex
		filters      []bson.D
	)

	coll := &fakeCollection{
		aggregateFn: func(_ context.Context, _ any) (connection.Cursor, error) {
			sampleCalls.Add(1)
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
			time.Sleep(15 * time.Millisecond)
			activeScans.Add(-1)

			seenFilters.Lock()
			if d, ok := filter.(bson.D); ok {
				filters = append(filters, d)
			}
			seenFilters.Unlock()

			return &fakeCursor{
				docs: []any{
					bson.M{"_id": "doc-1"},
					bson.M{"_id": "doc-2"},
					bson.M{"_id": "doc-3"},
				},
			}, nil
		},
	}

	cpMgr := &fakeCheckpointManager{}
	ps := &partitionStream{
		cfg:               cfg,
		metric:            metric.NewMetric("shop", "orders"),
		database:          &fakeDatabase{},
		collection:        coll,
		checkpointManager: cpMgr,
		partitionManager:  &fakePartitionManager{owned: true},
		bootstrapSem:      make(chan struct{}, cfg.Bootstrap.MaxConcurrency),
		rangeBarrierCh:    make(chan struct{}),
		listener: func(lc *ListenerContext) error {
			lc.Ack()
			return nil
		},
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 3)
	for pid := range 3 {
		wg.Add(1)
		go func(partitionID int) {
			defer wg.Done()
			w := &streamWorker{partitionID: partitionID, ctx: context.Background()}
			if _, err := ps.runBootstrapPhase(w, nil, nil); err != nil {
				errCh <- err
				return
			}
			if err := ps.waitForRangeBootstrapBarrierIfNeeded(w.ctx, partitionID); err != nil {
				errCh <- err
			}
		}(pid)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("range bootstrap worker error: %v", err)
	}

	if sampleCalls.Load() != 1 {
		t.Errorf("$sample Aggregate called %d times, want 1 (shared across local partitions)", sampleCalls.Load())
	}
	if maxConcScans.Load() > 2 {
		t.Errorf("max concurrent bootstrap scans = %d, want <= 2", maxConcScans.Load())
	}
	if !ps.isRangeBarrierCompleted() {
		t.Error("expected range bootstrap barrier to complete after all 3 partitions finished")
	}
	seenFilters.Lock()
	for _, f := range filters {
		for _, e := range f {
			if e.Key == "$expr" {
				t.Errorf("range bootstrap filter unexpectedly used $expr: %v", f)
			}
		}
	}
	seenFilters.Unlock()
}

func TestRangeBootstrap_LegacyActiveCheckpointsFallbackToHash(t *testing.T) {
	cfg := testConfig()
	cfg.Partition.TotalPartition = 4
	cfg.Bootstrap.Strategy = config.BootstrapStrategyRange

	cpMgr := &fakeCheckpointManager{
		hasActiveStreamCPFn: func(_ context.Context) (bool, error) { return true, nil },
	}
	ps := &partitionStream{
		cfg:               cfg,
		metric:            metric.NewMetric("shop", "orders"),
		database:          &fakeDatabase{},
		collection:        &fakeCollection{},
		checkpointManager: cpMgr,
		rangeBarrierCh:    make(chan struct{}),
	}

	plan, err := ps.ensureRangeBootstrapPlan(context.Background(), nil, nil)
	if err != nil {
		t.Fatalf("ensureRangeBootstrapPlan failed: %v", err)
	}
	if plan != nil {
		t.Fatalf("expected nil range plan when legacy stream checkpoints exist, got %+v", plan)
	}
	if cpMgr.ensuredPlanDone != 1 {
		t.Errorf("expected EnsureBootstrapPlanCompleted called once, got %d", cpMgr.ensuredPlanDone)
	}
}

func TestBuildChangeStreamOptions_FullDocumentAndMaxAwaitTime(t *testing.T) {
	tests := []struct {
		mode string
		want options.FullDocument
	}{
		{mode: "", want: options.UpdateLookup},
		{mode: config.FullDocumentDefault, want: options.Default},
		{mode: config.FullDocumentUpdateLookup, want: options.UpdateLookup},
		{mode: config.FullDocumentWhenAvailable, want: options.WhenAvailable},
		{mode: config.FullDocumentRequired, want: options.Required},
	}
	for _, tc := range tests {
		if got := resolveFullDocumentOption(tc.mode); got != tc.want {
			t.Errorf("resolveFullDocumentOption(%q) = %v, want %v", tc.mode, got, tc.want)
		}
	}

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
	cfg.Bootstrap.MaxConcurrency = 3
	cfg.SetDefault()

	psIface := NewPartitionStream(client, cfg, metric.NewMetric("shop", "orders"), func(_ *ListenerContext) error { return nil }, "w1")
	ps := psIface.(*partitionStream)

	if ps.streamReadPref == nil || ps.streamReadPref.Mode() != readpref.SecondaryPreferredMode {
		t.Fatalf("streamReadPref = %v, want SecondaryPreferred", ps.streamReadPref)
	}
	if db.collectionOptCall != 1 {
		t.Errorf("expected CollectionWithOptions (readConcern majority + secondaryPreferred) for bootstrap, got %d calls", db.collectionOptCall)
	}
	if cap(ps.bootstrapSem) != 3 {
		t.Errorf("bootstrapSem cap = %d, want 3", cap(ps.bootstrapSem))
	}
	// Change stream collection gets SecondaryPreferred; checkpoints stay Primary.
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
		t.Errorf("expected both SecondaryPreferred (change stream) and Primary (checkpoints) readPrefs, got %v", db.readPrefs)
	}
}
