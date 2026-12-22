package checkpoint

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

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
func (c *fakeCursor) Err() error                    { return nil }

type fakeUpdateResult struct{ matched int64 }

func (f *fakeUpdateResult) MatchedCount() int64  { return f.matched }
func (f *fakeUpdateResult) ModifiedCount() int64 { return f.matched }
func (f *fakeUpdateResult) UpsertedCount() int64 { return 0 }
func (f *fakeUpdateResult) UpsertedID() any      { return nil }

type fakeDeleteResult struct{ deleted int64 }

func (f *fakeDeleteResult) DeletedCount() int64 { return f.deleted }

type updateCall struct {
	filter any
	update any
}

type fakeCollection struct {
	connection.Collection
	findOneFn          func(ctx context.Context, filter any) connection.SingleResult
	findFn             func(ctx context.Context, filter any) (connection.Cursor, error)
	updateOneFn        func(ctx context.Context, filter any, update any) (connection.UpdateResult, error)
	insertOneFn        func(ctx context.Context, document any) (connection.InsertResult, error)
	findOneAndUpdateFn func(ctx context.Context, filter any, update any) connection.SingleResult
	deleteOneFn        func(ctx context.Context, filter any) (connection.DeleteResult, error)
	countFn            func(ctx context.Context, filter any) (int64, error)
	updates            []updateCall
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

func (f *fakeCollection) UpdateOne(
	ctx context.Context,
	filter any,
	update any,
	_ ...options.Lister[options.UpdateOneOptions],
) (connection.UpdateResult, error) {
	f.updates = append(f.updates, updateCall{filter: filter, update: update})
	if f.updateOneFn != nil {
		return f.updateOneFn(ctx, filter, update)
	}
	return &fakeUpdateResult{matched: 1}, nil
}

func (f *fakeCollection) InsertOne(
	ctx context.Context,
	document any,
	_ ...options.Lister[options.InsertOneOptions],
) (connection.InsertResult, error) {
	if f.insertOneFn != nil {
		return f.insertOneFn(ctx, document)
	}
	return nil, nil
}

func (f *fakeCollection) FindOneAndUpdate(
	ctx context.Context,
	filter any,
	update any,
	_ ...options.Lister[options.FindOneAndUpdateOptions],
) connection.SingleResult {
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

func (f *fakeCollection) CountDocuments(ctx context.Context, filter any, _ ...options.Lister[options.CountOptions]) (int64, error) {
	if f.countFn != nil {
		return f.countFn(ctx, filter)
	}
	return 0, nil
}

type fakeDatabase struct {
	connection.Database
	coll     *fakeCollection
	collName string
}

func (d *fakeDatabase) Collection(name string) connection.Collection {
	d.collName = name
	return d.coll
}

func (d *fakeDatabase) CollectionWithReadPref(name string, _ *readpref.ReadPref) connection.Collection {
	d.collName = name
	return d.coll
}

type fakeClient struct {
	connection.Client
	db *fakeDatabase
}

func (c *fakeClient) Database(_ string) connection.Database { return c.db }

func newTestManager(coll *fakeCollection) (Manager, *fakeDatabase) {
	db := &fakeDatabase{coll: coll}
	client := &fakeClient{db: db}
	return NewManager(client, "shop", "orders", "cg1"), db
}

func TestComputeSafeHandoffTime(t *testing.T) {
	t90 := bson.Timestamp{T: 90, I: 1}
	t94 := bson.Timestamp{T: 94, I: 2}
	t100 := bson.Timestamp{T: 100, I: 1}
	t102 := bson.Timestamp{T: 102, I: 3}

	// Nil state -> zero timestamp.
	if got := ComputeSafeHandoffTime(nil, nil); got != (bson.Timestamp{}) {
		t.Fatalf("nil state = %v, want zero", got)
	}

	// Post-bootstrap initial state (epoch 0) -> returns HandoffClusterTime directly.
	if got := ComputeSafeHandoffTime(&StreamState{Epoch: 0, HandoffClusterTime: t90}, nil); got != t90 {
		t.Fatalf("epoch 0 = %v, want %v", got, t90)
	}

	// Graceful scale 2 -> 4: min of both active epoch slots.
	st2 := &StreamState{Epoch: 11, TotalMembers: 2, HandoffClusterTime: t90}
	slots := []SlotCheckpoint{
		{Epoch: 11, MemberIndex: 0, LastClusterTime: t100},
		{Epoch: 11, MemberIndex: 1, LastClusterTime: t102},
		{Epoch: 9, MemberIndex: 2, LastClusterTime: bson.Timestamp{T: 50, I: 1}}, // stale epoch ignored
	}
	if got := ComputeSafeHandoffTime(st2, slots); got != t100 {
		t.Fatalf("graceful scale = %v, want %v", got, t100)
	}

	// Hard crash of slot 2 in 4-member epoch -> uses slot 2's last periodic save (t94).
	st4 := &StreamState{Epoch: 11, TotalMembers: 4, HandoffClusterTime: t90}
	slotsCrash := []SlotCheckpoint{
		{Epoch: 11, MemberIndex: 0, LastClusterTime: t100},
		{Epoch: 11, MemberIndex: 1, LastClusterTime: t102},
		{Epoch: 11, MemberIndex: 2, LastClusterTime: t94},
		{Epoch: 11, MemberIndex: 3, LastClusterTime: t100},
	}
	if got := ComputeSafeHandoffTime(st4, slotsCrash); got != t94 {
		t.Fatalf("hard crash = %v, want %v", got, t94)
	}

	// Missing slot (crashed before first checkpoint in epoch) -> falls back to epoch floor (t90).
	slotsMissing := []SlotCheckpoint{
		{Epoch: 11, MemberIndex: 0, LastClusterTime: t100},
		{Epoch: 11, MemberIndex: 1, LastClusterTime: t102},
	}
	if got := ComputeSafeHandoffTime(st4, slotsMissing); got != t90 {
		t.Fatalf("missing slot = %v, want floor %v", got, t90)
	}

	// Monotonicity floor: slot older than floor cannot regress handoff.
	slotsStale := []SlotCheckpoint{
		{Epoch: 11, MemberIndex: 0, LastClusterTime: bson.Timestamp{T: 80, I: 1}},
		{Epoch: 11, MemberIndex: 1, LastClusterTime: t100},
	}
	if got := ComputeSafeHandoffTime(st2, slotsStale); got != t90 {
		t.Fatalf("monotonic clamp = %v, want floor %v", got, t90)
	}
}

func TestManager_StreamStateAndSlotCheckpoints(t *testing.T) {
	coll := &fakeCollection{}
	mgr, db := newTestManager(coll)
	if db.collName != "orders_checkpoints_cg1" {
		t.Fatalf("checkpoint collection name = %q, want orders_checkpoints_cg1", db.collName)
	}

	ctx := context.Background()
	t0 := bson.Timestamp{T: 1700000000, I: 1}
	st, err := mgr.InitStreamState(ctx, t0)
	if err != nil || st.Epoch != 0 || st.HandoffClusterTime != t0 {
		t.Fatalf("InitStreamState = (%+v, %v)", st, err)
	}

	// CAS advance succeeds.
	t1 := bson.Timestamp{T: 1700000010, I: 1}
	adv, won, err := mgr.AdvanceStreamEpoch(ctx, 0, 42, 3, t1)
	if err != nil || !won || adv.Epoch != 42 || adv.TotalMembers != 3 {
		t.Fatalf("AdvanceStreamEpoch win = (%+v, %v, %v)", adv, won, err)
	}

	// CAS race loss returns current winning StreamState.
	coll.updateOneFn = func(_ context.Context, _ any, _ any) (connection.UpdateResult, error) {
		return &fakeUpdateResult{matched: 0}, nil
	}
	coll.findOneFn = func(_ context.Context, _ any) connection.SingleResult {
		return &fakeSingleResult{doc: StreamState{Epoch: 99, TotalMembers: 4, HandoffClusterTime: t1}}
	}
	adv2, won2, err := mgr.AdvanceStreamEpoch(ctx, 0, 42, 3, t1)
	if err != nil || won2 || adv2.Epoch != 99 {
		t.Fatalf("AdvanceStreamEpoch race loss = (%+v, %v, %v)", adv2, won2, err)
	}

	// SaveSlotCheckpoint with token vs clusterTime-only ($unset resumeToken).
	coll.updateOneFn = nil
	coll.updates = nil
	if err := mgr.SaveSlotCheckpoint(ctx, 42, 1, 3, []byte("tok"), &t1); err != nil {
		t.Fatalf("SaveSlotCheckpoint(token): %v", err)
	}
	upd1 := coll.updates[0].update.(bson.M)
	if !bytes.Equal(upd1[opSet].(bson.M)[fieldResumeToken].([]byte), []byte("tok")) {
		t.Errorf("expected resumeToken in $set: %v", upd1)
	}
	if err := mgr.SaveSlotCheckpoint(ctx, 42, 1, 3, nil, &t1); err != nil {
		t.Fatalf("SaveSlotCheckpoint(clusterTime only): %v", err)
	}
	upd2 := coll.updates[1].update.(bson.M)
	if _, ok := upd2[opUnset].(bson.M)[fieldResumeToken]; !ok {
		t.Errorf("expected resumeToken in $unset: %v", upd2)
	}

	// ListEpochSlotCheckpoints decodes returned docs.
	coll.findFn = func(_ context.Context, _ any) (connection.Cursor, error) {
		return &fakeCursor{docs: []any{
			SlotCheckpoint{Epoch: 42, MemberIndex: 0, LastClusterTime: t0},
			SlotCheckpoint{Epoch: 42, MemberIndex: 1, LastClusterTime: t1},
		}}, nil
	}
	listed, err := mgr.ListEpochSlotCheckpoints(ctx, 42)
	if err != nil || len(listed) != 2 {
		t.Fatalf("ListEpochSlotCheckpoints = (%d, %v), want (2, nil)", len(listed), err)
	}
}

func TestManager_BootstrapPlanChunksAndResnapshot(t *testing.T) {
	// Verify diverse BSON _id types round-trip cleanly in BootstrapPlan.
	sampleIDs := []any{
		bson.NewObjectID(),
		"string-id",
		int32(42),
		int64(9876543210),
		bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("0123456789abcdef")},
		bson.D{{Key: "tenant", Value: "t1"}, {Key: "seq", Value: int32(7)}},
	}
	boundaries := make([]bson.RawValue, 0, len(sampleIDs))
	for _, id := range sampleIDs {
		typ, val, err := bson.MarshalValue(id)
		if err != nil {
			t.Fatalf("MarshalValue(%T): %v", id, err)
		}
		boundaries = append(boundaries, bson.RawValue{Type: typ, Value: val})
	}

	origPlan := BootstrapPlan{
		Generation:       1,
		StartClusterTime: bson.Timestamp{T: 1700001234, I: 5},
		Boundaries:       boundaries,
		TotalChunks:      len(boundaries) + 1,
	}
	rawPlan, err := bson.Marshal(origPlan)
	if err != nil {
		t.Fatalf("Marshal BootstrapPlan: %v", err)
	}
	var decodedPlan BootstrapPlan
	if err := bson.Unmarshal(rawPlan, &decodedPlan); err != nil {
		t.Fatalf("Unmarshal BootstrapPlan: %v", err)
	}
	for i := range boundaries {
		if decodedPlan.Boundaries[i].Type != boundaries[i].Type || !bytes.Equal(decodedPlan.Boundaries[i].Value, boundaries[i].Value) {
			t.Errorf("boundary[%d] mismatch after round-trip", i)
		}
	}

	// Duplicate-key race on CreateBootstrapPlan returns existing winning plan.
	winning := BootstrapPlan{
		ID:               "shop_orders_bootstrap_plan",
		Generation:       1,
		StartClusterTime: bson.Timestamp{T: 1700009999, I: 1},
		Boundaries:       boundaries[:2],
		TotalChunks:      3,
	}
	coll := &fakeCollection{
		insertOneFn: func(_ context.Context, _ any) (connection.InsertResult, error) {
			return nil, mongo.WriteException{WriteErrors: []mongo.WriteError{{Code: 11000, Message: "duplicate key"}}}
		},
		findOneFn: func(_ context.Context, _ any) connection.SingleResult {
			return &fakeSingleResult{doc: winning}
		},
	}
	mgr, _ := newTestManager(coll)
	got, err := mgr.CreateBootstrapPlan(context.Background(), origPlan)
	if err != nil || got.TotalChunks != 3 {
		t.Fatalf("CreateBootstrapPlan race = (%+v, %v)", got, err)
	}

	// Chunk lease lifecycle: ensure, claim, save progress, complete, trigger resnapshot.
	if err := mgr.EnsureBootstrapChunks(context.Background(), 1, 3); err != nil {
		t.Fatalf("EnsureBootstrapChunks: %v", err)
	}
	coll.findOneAndUpdateFn = func(_ context.Context, _ any, _ any) connection.SingleResult {
		return &fakeSingleResult{doc: BootstrapChunk{Generation: 1, ChunkID: 0, OwnerWorkerID: "w1"}}
	}
	chunk, err := mgr.ClaimBootstrapChunk(context.Background(), 1, "w1", time.Now().Add(-time.Minute))
	if err != nil || chunk == nil || chunk.ChunkID != 0 {
		t.Fatalf("ClaimBootstrapChunk = (%+v, %v)", chunk, err)
	}
	if err := mgr.SaveBootstrapChunkProgress(context.Background(), 1, 0, "w1", "doc-9"); err != nil {
		t.Fatalf("SaveBootstrapChunkProgress: %v", err)
	}
	if err := mgr.CompleteBootstrapChunk(context.Background(), 1, 0, "w1"); err != nil {
		t.Fatalf("CompleteBootstrapChunk: %v", err)
	}
	deletedStreamState := false
	coll.deleteOneFn = func(_ context.Context, filter any) (connection.DeleteResult, error) {
		if filter.(bson.M)[fieldID] == "shop_orders_stream_state" {
			deletedStreamState = true
		}
		return &fakeDeleteResult{deleted: 1}, nil
	}
	triggered, err := mgr.TriggerResnapshot(context.Background(), 1)
	if err != nil || !triggered || !deletedStreamState {
		t.Fatalf("TriggerResnapshot = (%v, %v, deleted=%v)", triggered, err, deletedStreamState)
	}

	// Canceled context stops retries immediately.
	coll.updateOneFn = func(_ context.Context, _ any, _ any) (connection.UpdateResult, error) {
		return nil, errors.New("transient error")
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := mgr.MarkBootstrapPlanCompleted(cctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled retry err = %v, want context.Canceled", err)
	}
}
