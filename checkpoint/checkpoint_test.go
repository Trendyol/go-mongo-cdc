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
	findOneFn   func(ctx context.Context, filter any) connection.SingleResult
	updateOneFn func(ctx context.Context, filter any, update any) (connection.UpdateResult, error)
	updates     []updateCall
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
