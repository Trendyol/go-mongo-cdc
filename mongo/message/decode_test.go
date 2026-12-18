package message

import (
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestUnmarshalDocument_MatchesDriverBSONTypes(t *testing.T) {
	dec128, err := bson.ParseDecimal128("12345.6789")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	oid := bson.NewObjectID()
	now := bson.NewDateTimeFromTime(time.Now().UTC().Truncate(time.Millisecond))

	src := bson.D{
		{Key: "_id", Value: oid},
		{Key: "str", Value: "hello world"},
		{Key: "int32", Value: int32(42)},
		{Key: "int64", Value: int64(9876543210)},
		{Key: "double", Value: 3.14159},
		{Key: "boolTrue", Value: true},
		{Key: "boolFalse", Value: false},
		{Key: "nullVal", Value: nil},
		{Key: "date", Value: now},
		{Key: "ts", Value: bson.Timestamp{T: 1700000001, I: 7}},
		{Key: "bin", Value: bson.Binary{Subtype: bson.TypeBinaryGeneric, Data: []byte{1, 2, 3, 4}}},
		{Key: "binOld", Value: bson.Binary{Subtype: bson.TypeBinaryBinaryOld, Data: []byte{5, 6, 7}}},
		{Key: "dec", Value: dec128},
		{Key: "regex", Value: bson.Regex{Pattern: "^foo.*", Options: "i"}},
		{Key: "js", Value: bson.JavaScript("function(){return 1;}")},
		{Key: "sym", Value: bson.Symbol("sym1")},
		{Key: "undef", Value: bson.Undefined{}},
		{Key: "min", Value: bson.MinKey{}},
		{Key: "max", Value: bson.MaxKey{}},
		{Key: "nested", Value: bson.D{{Key: "k1", Value: "v1"}, {Key: "k2", Value: int32(99)}}},
		{Key: "arr", Value: bson.A{"a", int32(1), bson.D{{Key: "x", Value: true}}, nil}},
	}

	raw, err := bson.Marshal(src)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}

	var want bson.M
	if err := bson.Unmarshal(raw, &want); err != nil {
		t.Fatalf("bson.Unmarshal: %v", err)
	}

	var got bson.M
	if err := UnmarshalDocument(raw, &got); err != nil {
		t.Fatalf("UnmarshalDocument: %v", err)
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("UnmarshalDocument mismatch:\ngot:  %#v\nwant: %#v", got, want)
	}
}

func TestChangeEvent_UnmarshalBSON_AllEventShapes(t *testing.T) {
	oid := bson.NewObjectID()
	wireEvent := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "8265000001"}}},
		{Key: "operationType", Value: "update"},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1700000123, I: 4}},
		{Key: "wallTime", Value: bson.NewDateTimeFromTime(time.Now().UTC())},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: oid}}},
		{Key: "fullDocument", Value: bson.D{
			{Key: "_id", Value: oid},
			{Key: "status", Value: "paid"},
			{Key: "items", Value: bson.A{bson.D{{Key: "sku", Value: "A1"}, {Key: "qty", Value: int32(2)}}}},
		}},
		{Key: "updateDescription", Value: bson.D{
			{Key: "updatedFields", Value: bson.D{{Key: "status", Value: "paid"}}},
			{Key: "removedFields", Value: bson.A{"tempFlag", "oldNote"}},
			{Key: "truncatedArrays", Value: bson.A{bson.D{{Key: "field", Value: "history"}, {Key: "newSize", Value: int32(5)}}}},
		}},
	}

	raw, err := bson.Marshal(wireEvent)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}

	var got ChangeEvent
	if err := bson.Unmarshal(raw, &got); err != nil {
		t.Fatalf("bson.Unmarshal(ChangeEvent): %v", err)
	}

	if got.OperationType != "update" {
		t.Fatalf("OperationType = %q, want update", got.OperationType)
	}
	if got.Namespace.Database != "shop" || got.Namespace.Collection != "orders" {
		t.Fatalf("Namespace = %+v", got.Namespace)
	}
	if got.DocumentKey.ID != oid {
		t.Fatalf("DocumentKey.ID = %v, want %v", got.DocumentKey.ID, oid)
	}
	if got.ClusterTime != (bson.Timestamp{T: 1700000123, I: 4}) {
		t.Fatalf("ClusterTime = %+v", got.ClusterTime)
	}
	if got.FullDocument["status"] != "paid" {
		t.Fatalf("FullDocument = %#v", got.FullDocument)
	}
	if got.UpdateDescription == nil ||
		got.UpdateDescription.UpdatedFields["status"] != "paid" ||
		!reflect.DeepEqual(got.UpdateDescription.RemovedFields, []string{"tempFlag", "oldNote"}) ||
		len(got.UpdateDescription.TruncatedArrays) != 1 ||
		got.UpdateDescription.TruncatedArrays[0]["field"] != "history" {
		t.Fatalf("UpdateDescription = %#v", got.UpdateDescription)
	}

	// Verify reusing the same ChangeEvent resets previous fields (e.g. delete event without fullDocument/updateDescription).
	deleteWire, err := bson.Marshal(bson.D{
		{Key: "operationType", Value: "delete"},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "doc-9"}}},
		{Key: "fullDocument", Value: nil},
		{Key: "updateDescription", Value: nil},
	})
	if err != nil {
		t.Fatalf("bson.Marshal delete: %v", err)
	}
	if err := got.UnmarshalBSON(deleteWire); err != nil {
		t.Fatalf("UnmarshalBSON delete: %v", err)
	}
	if got.OperationType != "delete" || got.DocumentKey.ID != "doc-9" || got.FullDocument != nil || got.UpdateDescription != nil {
		t.Fatalf("reused ChangeEvent retained stale fields: %+v", got)
	}
}

func TestUnmarshalDocument_ErrorCases(t *testing.T) {
	if err := UnmarshalDocument([]byte{5, 0, 0, 0, 0}, nil); err == nil {
		t.Fatal("expected error for nil dst")
	}
	var e *ChangeEvent
	if err := e.UnmarshalBSON([]byte{5, 0, 0, 0, 0}); err == nil {
		t.Fatal("expected error for nil ChangeEvent receiver")
	}

	badInputs := [][]byte{
		{},
		{1, 2, 3},
		{10, 0, 0, 0, 0},       // declared length mismatch
		{5, 0, 0, 0, 1},        // missing trailing NUL
		{7, 0, 0, 0, 0x02, 65}, // unterminated key / truncated
		{8, 0, 0, 0, 0x08, 'a', 0, 2},
	}
	for i, raw := range badInputs {
		var m bson.M
		if err := UnmarshalDocument(raw, &m); err == nil {
			t.Errorf("case %d: expected UnmarshalDocument error for %x", i, raw)
		}
		var ev ChangeEvent
		if err := ev.UnmarshalBSON(raw); err == nil {
			t.Errorf("case %d: expected UnmarshalBSON error for %x", i, raw)
		}
	}
}
