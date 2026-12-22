package partition

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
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

func (r *fakeUpdateResult) MatchedCount() int64  { return r.matched }
func (r *fakeUpdateResult) ModifiedCount() int64 { return r.matched }
func (r *fakeUpdateResult) UpsertedCount() int64 { return 0 }
func (r *fakeUpdateResult) UpsertedID() any      { return nil }

type fakeDeleteResult struct{ deleted int64 }

func (r *fakeDeleteResult) DeletedCount() int64 { return r.deleted }

type fakeIndexView struct{}

func (fakeIndexView) CreateMany(_ context.Context, _ []mongo.IndexModel, _ ...options.Lister[options.CreateIndexesOptions]) ([]string, error) {
	return nil, nil
}

type fakeWorkersCol struct {
	connection.Collection
	mu          sync.Mutex
	members     map[string]MemberInfo
	updateErr   error
	deleteCalls int
}

func newFakeWorkersCol() *fakeWorkersCol {
	return &fakeWorkersCol{members: make(map[string]MemberInfo)}
}

func (c *fakeWorkersCol) Indexes() connection.IndexView { return fakeIndexView{} }

func (c *fakeWorkersCol) UpdateOne(
	_ context.Context,
	filter any,
	update any,
	opts ...options.Lister[options.UpdateOneOptions],
) (connection.UpdateResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.updateErr != nil {
		return nil, c.updateErr
	}
	id := filter.(bson.M)[fieldID].(string)
	var uo options.UpdateOneOptions
	for _, opt := range opts {
		for _, fn := range opt.List() {
			_ = fn(&uo)
		}
	}
	upsert := uo.Upsert != nil && *uo.Upsert

	info, exists := c.members[id]
	if !exists && !upsert {
		return &fakeUpdateResult{matched: 0}, nil
	}
	info.ID = id

	upd := update.(bson.M)
	if setFields, ok := upd[opSet].(bson.M); ok {
		if t, ok := setFields[fieldJoinedAt].(time.Time); ok {
			info.JoinedAt = t
		}
		if t, ok := setFields[fieldLastHeartbeat].(time.Time); ok {
			info.LastHeartbeat = t
		}
		if ep, ok := setFields[fieldReleasedEpoch].(uint64); ok {
			info.ReleasedEpoch = ep
		}
		if ct, ok := setFields[fieldLastClusterTime].(bson.Timestamp); ok {
			info.LastClusterTime = ct
		}
	}
	if curDate, ok := upd[opCurrentDate].(bson.M); ok {
		now := time.Now()
		if _, ok := curDate[fieldLastHeartbeat]; ok {
			info.LastHeartbeat = now
		}
		if _, ok := curDate[fieldReleasedAt]; ok {
			info.ReleasedAt = now
		}
	}
	c.members[id] = info
	return &fakeUpdateResult{matched: 1}, nil
}

func (c *fakeWorkersCol) Find(_ context.Context, filter any, _ ...options.Lister[options.FindOptions]) (connection.Cursor, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var cutoff time.Time
	if f, ok := filter.(bson.M); ok {
		if hb, ok := f[fieldLastHeartbeat].(bson.M); ok {
			if gte, ok := hb[opGTE].(time.Time); ok {
				cutoff = gte
			}
		}
	}
	ids := make([]string, 0, len(c.members))
	for id, m := range c.members {
		if !cutoff.IsZero() && m.LastHeartbeat.Before(cutoff) {
			continue
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	docs := make([]any, 0, len(ids))
	for _, id := range ids {
		docs = append(docs, c.members[id])
	}
	return &fakeCursor{docs: docs}, nil
}

func (c *fakeWorkersCol) DeleteOne(_ context.Context, filter any, _ ...options.Lister[options.DeleteOneOptions]) (connection.DeleteResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deleteCalls++
	id := filter.(bson.M)[fieldID].(string)
	if _, ok := c.members[id]; ok {
		delete(c.members, id)
		return &fakeDeleteResult{deleted: 1}, nil
	}
	return &fakeDeleteResult{deleted: 0}, nil
}

func (c *fakeWorkersCol) DeleteMany(_ context.Context, filter any, _ ...options.Lister[options.DeleteManyOptions]) (connection.DeleteResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var deleted int64
	if f, ok := filter.(bson.M); ok {
		if hb, ok := f[fieldLastHeartbeat].(bson.M); ok {
			if lt, ok := hb[opLT].(time.Time); ok {
				for id, m := range c.members {
					if m.LastHeartbeat.Before(lt) {
						delete(c.members, id)
						deleted++
					}
				}
			}
		}
	}
	return &fakeDeleteResult{deleted: deleted}, nil
}

type fakeDB struct {
	connection.Database
	col *fakeWorkersCol
}

func (d *fakeDB) Collection(_ string) connection.Collection { return d.col }
func (d *fakeDB) CollectionWithReadPref(_ string, _ *readpref.ReadPref) connection.Collection {
	return d.col
}

func (d *fakeDB) RunCommand(_ context.Context, _ any, _ ...options.Lister[options.RunCmdOptions]) connection.SingleResult {
	return &fakeSingleResult{doc: bson.M{"localTime": time.Now()}}
}

type fakeClient struct {
	connection.Client
	db *fakeDB
}

func (c *fakeClient) Database(_ string) connection.Database { return c.db }

func testPartitionConfig() config.PartitionConfig {
	return config.PartitionConfig{
		ConsumerGroup:          "cg1",
		WorkersCollection:      "workers",
		HeartbeatInterval:      100 * time.Millisecond,
		WorkerTimeout:          500 * time.Millisecond,
		RebalanceCheckInterval: 50 * time.Millisecond,
	}
}

func TestComputeTopologyEpochAndDepartedMember(t *testing.T) {
	if got := ComputeTopologyEpoch(nil); got != 0 {
		t.Fatalf("empty epoch = %d, want 0", got)
	}
	e1 := ComputeTopologyEpoch([]string{"a", "b"})
	e2 := ComputeTopologyEpoch([]string{"a", "b"})
	e3 := ComputeTopologyEpoch([]string{"a", "b", "c"})
	if e1 == 0 || e1 != e2 || e1 == e3 {
		t.Fatalf("unexpected epochs: e1=%d e2=%d e3=%d", e1, e2, e3)
	}
	for i := range 200 {
		ep := ComputeTopologyEpoch([]string{fmt.Sprintf("pod-%d", i), "peer-b"})
		if ep == 0 || ep > math.MaxInt64 {
			t.Fatalf("epoch %d out of BSON int64 range", ep)
		}
		if _, err := bson.Marshal(bson.M{"epoch": ep}); err != nil {
			t.Fatalf("bson.Marshal(epoch=%d) failed: %v", ep, err)
		}
	}

	if HasDepartedMember([]string{"a", "b"}, []string{"a", "b", "c"}) {
		t.Error("scale-up should not report a departed member")
	}
	if !HasDepartedMember([]string{"a", "b", "c"}, []string{"a", "c"}) {
		t.Error("scale-down should report departed member b")
	}
}

func TestManager_TwoPhaseReleaseBarrierAndPreemption(t *testing.T) {
	col := newFakeWorkersCol()
	client := &fakeClient{db: &fakeDB{col: col}}
	cfg := testPartitionConfig()

	m1 := NewManager("worker-a", client, "shop", cfg)
	m2 := NewManager("worker-b", client, "shop", cfg)

	ctx := context.Background()
	if err := m1.Initialize(ctx); err != nil {
		t.Fatalf("m1.Initialize: %v", err)
	}
	defer func() { _ = m1.Stop(ctx) }()

	if err := m2.Initialize(ctx); err != nil {
		t.Fatalf("m2.Initialize: %v", err)
	}
	defer func() { _ = m2.Stop(ctx) }()

	topo1, err := m1.CurrentTopology(ctx)
	if err != nil {
		t.Fatalf("m1.CurrentTopology: %v", err)
	}
	if !topo1.IsValid() || topo1.MemberIndex != 0 || topo1.TotalMembers != 2 {
		t.Fatalf("unexpected topo1: %+v", topo1)
	}

	// Mark worker-a released; worker-b releases asynchronously after 50ms.
	tsA := bson.Timestamp{T: 1700000010, I: 1}
	if err := m1.MarkReleased(ctx, topo1.Epoch, tsA); err != nil {
		t.Fatalf("m1.MarkReleased: %v", err)
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		_ = m2.MarkReleased(ctx, topo1.Epoch, bson.Timestamp{T: 1700000012, I: 1})
	}()

	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	allReleased, topoChanged, err := m1.WaitAllReleased(waitCtx, topo1)
	if err != nil || !allReleased || topoChanged {
		t.Fatalf("WaitAllReleased = (%v, %v, %v), want (true, false, nil)", allReleased, topoChanged, err)
	}

	// Verify WaitAllReleased aborts immediately with topologyChanged=true when a 3rd worker joins mid-barrier.
	m3 := NewManager("worker-c", client, "shop", cfg)
	if err := m3.Initialize(ctx); err != nil {
		t.Fatalf("m3.Initialize: %v", err)
	}
	defer func() { _ = m3.Stop(ctx) }()

	allReleased, topoChanged, err = m1.WaitAllReleased(waitCtx, topo1)
	if err != nil || allReleased || !topoChanged {
		t.Fatalf("WaitAllReleased after topology shift = (%v, %v, %v), want (false, true, nil)", allReleased, topoChanged, err)
	}
}

func TestManager_HeartbeatEvictionAndProactiveFencing(t *testing.T) {
	col := newFakeWorkersCol()
	client := &fakeClient{db: &fakeDB{col: col}}
	cfg := testPartitionConfig()

	mgr := NewManager("worker-a", client, "shop", cfg).(*manager)
	var fenced atomic.Int32
	var healthy atomic.Bool
	healthy.Store(true)

	mgr.SetFenceCallback(func() { fenced.Add(1) })
	mgr.SetHealthCallback(func(h bool) { healthy.Store(h) })

	if err := mgr.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	defer func() { _ = mgr.Stop(context.Background()) }()

	// Simulate eviction by removing worker-a from workers collection.
	col.mu.Lock()
	delete(col.members, "worker-a")
	col.mu.Unlock()

	lastOK := time.Now()
	mgr.runHeartbeatTick(context.Background(), &lastOK)
	if fenced.Load() != 1 {
		t.Fatalf("expected fence callback on eviction, got %d", fenced.Load())
	}
	// Worker should have automatically re-registered itself.
	col.mu.Lock()
	_, exists := col.members["worker-a"]
	col.mu.Unlock()
	if !exists {
		t.Fatal("expected evicted worker to re-register automatically")
	}

	// Simulate prolonged heartbeat RPC outage exceeding workerTimeout - heartbeatInterval -> proactive fence.
	col.mu.Lock()
	col.updateErr = errors.New("network unreachable")
	col.mu.Unlock()

	staleLastOK := time.Now().Add(-cfg.WorkerTimeout)
	mgr.runHeartbeatTick(context.Background(), &staleLastOK)
	if fenced.Load() != 2 {
		t.Fatalf("expected proactive fence on prolonged heartbeat outage, got %d", fenced.Load())
	}
	if healthy.Load() {
		t.Error("expected health callback false during prolonged heartbeat failure")
	}

	col.mu.Lock()
	col.updateErr = nil
	col.mu.Unlock()
}

func TestManager_DeadWorkerPruningAndMonitorCallback(t *testing.T) {
	col := newFakeWorkersCol()
	client := &fakeClient{db: &fakeDB{col: col}}
	cfg := testPartitionConfig()

	// Pre-insert a dead worker with expired heartbeat.
	col.members["dead-worker"] = MemberInfo{
		ID:            "dead-worker",
		LastHeartbeat: time.Now().Add(-5 * time.Second),
	}

	mgr := NewManager("worker-live", client, "shop", cfg)
	topoCh := make(chan Topology, 4)
	mgr.SetTopologyChangedCallback(func(topo Topology) {
		topoCh <- topo
	})

	if err := mgr.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	defer func() { _ = mgr.Stop(context.Background()) }()

	mgr.StartMonitor()

	select {
	case topo := <-topoCh:
		if topo.TotalMembers != 1 || topo.MemberIndex != 0 || topo.MemberID != "worker-live" {
			t.Fatalf("unexpected topology after pruning dead worker: %+v", topo)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for topology callback")
	}

	col.mu.Lock()
	_, deadStillThere := col.members["dead-worker"]
	col.mu.Unlock()
	if deadStillThere {
		t.Error("expected expired dead-worker to be pruned from membership collection")
	}
}
