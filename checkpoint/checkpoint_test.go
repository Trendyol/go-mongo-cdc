package checkpoint

import (
	"bytes"
	"context"
	"errors"
	"testing"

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

type fakeUpdateResult struct {
	matched int64
}

func (f *fakeUpdateResult) MatchedCount() int64  { return f.matched }
func (f *fakeUpdateResult) ModifiedCount() int64 { return f.matched }
func (f *fakeUpdateResult) UpsertedCount() int64 { return 0 }
func (f *fakeUpdateResult) UpsertedID() any      { return nil }

type updateCall struct {
	filter any
	update any
}

type fakeCollection struct {
	connection.Collection
	findOneFn          func(ctx context.Context, filter any) connection.SingleResult
	updateOneFn        func(ctx context.Context, filter any, update any) (connection.UpdateResult, error)
	insertOneFn        func(ctx context.Context, document any) (connection.InsertResult, error)
	findOneAndUpdateFn func(ctx context.Context, filter any, update any) connection.SingleResult
	updates            []updateCall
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

func (f *fakeCollection) FindOne(ctx context.Context, filter any, _ ...options.Lister[options.FindOneOptions]) connection.SingleResult {
	if f.findOneFn != nil {
		return f.findOneFn(ctx, filter)
	}
	return &fakeSingleResult{err: mongo.ErrNoDocuments}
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

func TestManager_CollectionNamingAndSaveResumeToken(t *testing.T) {
	coll := &fakeCollection{}
	mgr, db := newTestManager(coll)

	if db.collName != "orders_checkpoints_cg1" {
		t.Fatalf("checkpoint collection name = %q, want orders_checkpoints_cg1", db.collName)
	}

	// Both nil -> no-op.
	if err := mgr.SaveResumeToken(context.Background(), 2, nil, nil); err != nil {
		t.Fatalf("nil save returned error: %v", err)
	}
	if len(coll.updates) != 0 {
		t.Fatalf("expected 0 updates for nil token & clusterTime, got %d", len(coll.updates))
	}

	// Token + clusterTime -> $set both, no $unset.
	ts := bson.Timestamp{T: 1700000001, I: 2}
	tok := []byte{1, 2, 3}
	if err := mgr.SaveResumeToken(context.Background(), 2, tok, &ts); err != nil {
		t.Fatalf("SaveResumeToken with token failed: %v", err)
	}
	if len(coll.updates) != 1 {
		t.Fatalf("expected 1 update, got %d", len(coll.updates))
	}
	upd := coll.updates[0].update.(bson.M)
	setFields := upd["$set"].(bson.M)
	if !bytes.Equal(setFields["resumeToken"].([]byte), tok) {
		t.Errorf("resumeToken mismatch: %v", setFields["resumeToken"])
	}
	if setFields["lastClusterTime"].(bson.Timestamp) != ts {
		t.Errorf("lastClusterTime mismatch: %v", setFields["lastClusterTime"])
	}
	if _, hasUnset := upd["$unset"]; hasUnset {
		t.Errorf("did not expect $unset when token is present: %v", upd)
	}

	// ClusterTime-only highwatermark -> must $unset stale resumeToken.
	ts2 := bson.Timestamp{T: 1700000050, I: 1}
	if err := mgr.SaveResumeToken(context.Background(), 2, nil, &ts2); err != nil {
		t.Fatalf("SaveResumeToken clusterTime-only failed: %v", err)
	}
	upd2 := coll.updates[1].update.(bson.M)
	unsetFields, ok := upd2["$unset"].(bson.M)
	if !ok {
		t.Fatalf("expected $unset for clusterTime-only save, got %v", upd2)
	}
	if _, hasTokenUnset := unsetFields["resumeToken"]; !hasTokenUnset {
		t.Errorf("expected resumeToken in $unset, got %v", unsetFields)
	}
}

func TestManager_GetResumeTokenAndBootstrapProgress(t *testing.T) {
	ts := bson.Timestamp{T: 1700000100, I: 5}
	coll := &fakeCollection{
		findOneFn: func(_ context.Context, _ any) connection.SingleResult {
			return &fakeSingleResult{
				doc: Info{
					ID:              "shop_orders_partition_0",
					PartitionID:     0,
					ResumeToken:     []byte("tok"),
					LastClusterTime: ts,
					BootstrapLastID: "id-42",
					IsBootstrapping: true,
				},
			}
		},
	}
	mgr, _ := newTestManager(coll)

	tok, ct, err := mgr.GetResumeToken(context.Background(), 0)
	if err != nil {
		t.Fatalf("GetResumeToken failed: %v", err)
	}
	if string(tok) != "tok" || ct == nil || *ct != ts {
		t.Errorf("GetResumeToken = (%q, %v), want (tok, %v)", tok, ct, ts)
	}

	lastID, err := mgr.GetBootstrapProgress(context.Background(), 0)
	if err != nil {
		t.Fatalf("GetBootstrapProgress failed: %v", err)
	}
	if lastID != "id-42" {
		t.Errorf("GetBootstrapProgress = %v, want id-42", lastID)
	}

	// Not bootstrapping returns nil lastID.
	coll.findOneFn = func(_ context.Context, _ any) connection.SingleResult {
		return &fakeSingleResult{
			doc: Info{BootstrapLastID: "id-42", IsBootstrapping: false},
		}
	}
	lastID, err = mgr.GetBootstrapProgress(context.Background(), 0)
	if err != nil || lastID != nil {
		t.Errorf("expected (nil, nil) when IsBootstrapping=false, got (%v, %v)", lastID, err)
	}

	// ErrNoDocuments returns (nil, nil, nil) / (nil, nil).
	coll.findOneFn = func(_ context.Context, _ any) connection.SingleResult {
		return &fakeSingleResult{err: mongo.ErrNoDocuments}
	}
	tok, ct, err = mgr.GetResumeToken(context.Background(), 0)
	if err != nil || tok != nil || ct != nil {
		t.Errorf("expected (nil, nil, nil) on ErrNoDocuments, got (%v, %v, %v)", tok, ct, err)
	}
	lastID, err = mgr.GetBootstrapProgress(context.Background(), 0)
	if err != nil || lastID != nil {
		t.Errorf("expected (nil, nil) on ErrNoDocuments, got (%v, %v)", lastID, err)
	}

	// Unexpected DB error is propagated.
	dbErr := errors.New("connection lost")
	coll.findOneFn = func(_ context.Context, _ any) connection.SingleResult {
		return &fakeSingleResult{err: dbErr}
	}
	if _, _, err := mgr.GetResumeToken(context.Background(), 0); !errors.Is(err, dbErr) {
		t.Errorf("GetResumeToken err = %v, want %v", err, dbErr)
	}
	if _, err := mgr.GetBootstrapProgress(context.Background(), 0); !errors.Is(err, dbErr) {
		t.Errorf("GetBootstrapProgress err = %v, want %v", err, dbErr)
	}
}

func TestManager_BootstrapAndClearOperationsAndRetry(t *testing.T) {
	attempts := 0
	transient := errors.New("transient write error")
	coll := &fakeCollection{
		updateOneFn: func(_ context.Context, _ any, _ any) (connection.UpdateResult, error) {
			attempts++
			if attempts == 1 {
				return nil, transient
			}
			return &fakeUpdateResult{matched: 1}, nil
		},
	}
	mgr, _ := newTestManager(coll)

	if err := mgr.SaveBootstrapProgress(context.Background(), 1, "doc-10"); err != nil {
		t.Fatalf("SaveBootstrapProgress retry failed: %v", err)
	}
	if attempts != 2 {
		t.Errorf("expected 2 attempts on transient error, got %d", attempts)
	}

	if err := mgr.ClearBootstrapProgress(context.Background(), 1); err != nil {
		t.Fatalf("ClearBootstrapProgress failed: %v", err)
	}
	if err := mgr.ClearResumeToken(context.Background(), 1); err != nil {
		t.Fatalf("ClearResumeToken failed: %v", err)
	}
	if err := mgr.SaveBootstrapClusterTime(context.Background(), 1, bson.Timestamp{T: 42, I: 1}); err != nil {
		t.Fatalf("SaveBootstrapClusterTime failed: %v", err)
	}
	lastUpd := coll.updates[len(coll.updates)-1].update.(bson.M)
	if lastUpd[opSet].(bson.M)[fieldIsBootstrapping] != true {
		t.Errorf("SaveBootstrapClusterTime must set isBootstrapping=true, got %v", lastUpd)
	}

	// Canceled context stops retries immediately.
	coll.updateOneFn = func(_ context.Context, _ any, _ any) (connection.UpdateResult, error) {
		return nil, transient
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := mgr.ClearResumeToken(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled retry error = %v, want context.Canceled", err)
	}
}

func TestManager_BootstrapPlanLifecycleAndBSONRoundTrip(t *testing.T) {
	// Verify BootstrapPlan preserves diverse BSON _id types bit-for-bit across BSON round-trip.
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
		Strategy:         "range",
		StartClusterTime: bson.Timestamp{T: 1700001234, I: 5},
		Boundaries:       boundaries,
	}
	rawPlan, err := bson.Marshal(origPlan)
	if err != nil {
		t.Fatalf("Marshal BootstrapPlan: %v", err)
	}
	var decodedPlan BootstrapPlan
	if err := bson.Unmarshal(rawPlan, &decodedPlan); err != nil {
		t.Fatalf("Unmarshal BootstrapPlan: %v", err)
	}
	if len(decodedPlan.Boundaries) != len(boundaries) {
		t.Fatalf("decoded boundaries len = %d, want %d", len(decodedPlan.Boundaries), len(boundaries))
	}
	for i := range boundaries {
		if decodedPlan.Boundaries[i].Type != boundaries[i].Type || !bytes.Equal(decodedPlan.Boundaries[i].Value, boundaries[i].Value) {
			t.Errorf("boundary[%d] mismatch after round-trip: got (%v, %x), want (%v, %x)",
				i, decodedPlan.Boundaries[i].Type, decodedPlan.Boundaries[i].Value, boundaries[i].Type, boundaries[i].Value)
		}
	}

	// CreateBootstrapPlan handles concurrent duplicate-key insert by returning winning plan.
	winning := BootstrapPlan{
		ID:               "shop_orders_bootstrap_plan",
		Strategy:         "range",
		StartClusterTime: bson.Timestamp{T: 1700009999, I: 1},
		Boundaries:       boundaries[:2],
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
	gotPlan, err := mgr.CreateBootstrapPlan(context.Background(), origPlan)
	if err != nil {
		t.Fatalf("CreateBootstrapPlan duplicate-key race failed: %v", err)
	}
	if gotPlan.StartClusterTime != winning.StartClusterTime || len(gotPlan.Boundaries) != 2 {
		t.Fatalf("expected winning plan %+v, got %+v", winning, gotPlan)
	}

	// MarkBootstrapPartitionCompleted tracks partitions and marks plan completed at threshold.
	completedSet := map[int]bool{}
	coll.findOneAndUpdateFn = func(_ context.Context, _ any, update any) connection.SingleResult {
		pid := update.(bson.M)["$addToSet"].(bson.M)["completedPartitions"].(int)
		completedSet[pid] = true
		list := make([]int, 0, len(completedSet))
		for p := range completedSet {
			list = append(list, p)
		}
		return &fakeSingleResult{doc: BootstrapPlan{
			ID:                  "shop_orders_bootstrap_plan",
			Strategy:            "range",
			CompletedPartitions: list,
		}}
	}

	done, err := mgr.MarkBootstrapPartitionCompleted(context.Background(), 0, 2)
	if err != nil || done {
		t.Fatalf("partition 0 completion = (%v, %v), want (false, nil)", done, err)
	}
	done, err = mgr.MarkBootstrapPartitionCompleted(context.Background(), 1, 2)
	if err != nil || !done {
		t.Fatalf("partition 1 completion = (%v, %v), want (true, nil)", done, err)
	}
	if len(coll.updates) == 0 {
		t.Fatal("expected MarkBootstrapPlanCompleted UpdateOne after final partition completed")
	}

	// EnsureBootstrapPlanCompleted upserts completed=true.
	coll.updates = nil
	if err := mgr.EnsureBootstrapPlanCompleted(context.Background()); err != nil {
		t.Fatalf("EnsureBootstrapPlanCompleted failed: %v", err)
	}
	if len(coll.updates) != 1 || coll.updates[0].update.(bson.M)[opSet].(bson.M)["completed"] != true {
		t.Fatalf("unexpected EnsureBootstrapPlanCompleted update: %+v", coll.updates)
	}

	// HasActiveStreamCheckpoints returns true when resumeToken exists, false on ErrNoDocuments.
	coll.findOneFn = func(_ context.Context, _ any) connection.SingleResult {
		return &fakeSingleResult{doc: bson.M{"_id": "shop_orders_partition_0"}}
	}
	hasActive, err := mgr.HasActiveStreamCheckpoints(context.Background())
	if err != nil || !hasActive {
		t.Fatalf("HasActiveStreamCheckpoints = (%v, %v), want (true, nil)", hasActive, err)
	}
	coll.findOneFn = func(_ context.Context, _ any) connection.SingleResult {
		return &fakeSingleResult{err: mongo.ErrNoDocuments}
	}
	hasActive, err = mgr.HasActiveStreamCheckpoints(context.Background())
	if err != nil || hasActive {
		t.Fatalf("HasActiveStreamCheckpoints (empty) = (%v, %v), want (false, nil)", hasActive, err)
	}
}
