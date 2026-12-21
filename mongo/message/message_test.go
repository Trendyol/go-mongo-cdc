package message

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestNewMessage_SupportedOperations(t *testing.T) {
	ts := bson.Timestamp{T: 1700000000, I: 4}
	doc := bson.M{"_id": "doc-1", "name": "widget"}
	upd := &UpdateDescription{
		UpdatedFields: bson.M{"name": "widget-v2"},
		RemovedFields: []string{"legacy"},
	}

	tests := []struct {
		op           string
		wantInsert   bool
		wantUpdate   bool
		wantReplace  bool
		wantDelete   bool
		expectDoc    bool
		expectUpdate bool
	}{
		{op: "insert", wantInsert: true, expectDoc: true},
		{op: "update", wantUpdate: true, expectDoc: true, expectUpdate: true},
		{op: "replace", wantReplace: true, expectDoc: true},
		{op: "delete", wantDelete: true, expectDoc: false},
	}

	for _, tc := range tests {
		ev := ChangeEvent{
			OperationType: tc.op,
			DocumentKey:   DocumentKey{ID: "doc-1"},
			FullDocument:  doc,
			Namespace:     Namespace{Database: "shop", Collection: "items"},
			ClusterTime:   ts,
		}
		if tc.expectUpdate {
			ev.UpdateDescription = upd
		}

		msg, err := NewMessage(ev)
		if err != nil {
			t.Fatalf("NewMessage(%s) unexpected error: %v", tc.op, err)
		}
		if msg.IsInsert() != tc.wantInsert ||
			msg.IsUpdate() != tc.wantUpdate ||
			msg.IsReplace() != tc.wantReplace ||
			msg.IsDelete() != tc.wantDelete {
			t.Errorf("operation predicates mismatch for %s: %+v", tc.op, msg)
		}
		if msg.GetDocumentID() != "doc-1" {
			t.Errorf("GetDocumentID() = %v, want doc-1", msg.GetDocumentID())
		}
		if tc.expectDoc && msg.GetFullDocument()["name"] != "widget" {
			t.Errorf("expected FullDocument for %s, got %v", tc.op, msg.GetFullDocument())
		}
		if !tc.expectDoc && msg.GetFullDocument() != nil {
			t.Errorf("expected nil FullDocument for %s, got %v", tc.op, msg.GetFullDocument())
		}
		if tc.expectUpdate && (msg.UpdateDescription == nil || msg.UpdateDescription.UpdatedFields["name"] != "widget-v2") {
			t.Errorf("expected UpdateDescription to be preserved, got %+v", msg.UpdateDescription)
		}
		if !msg.EventTime.Equal(time.Unix(1700000000, 0)) {
			t.Errorf("EventTime = %v, want %v", msg.EventTime, time.Unix(1700000000, 0))
		}
		if msg.Database != "shop" || msg.Collection != "items" || msg.ClusterTime != ts {
			t.Errorf("metadata mismatch: %+v", msg)
		}
	}
}

func TestNewMessage_UnsupportedOperation(t *testing.T) {
	_, err := NewMessage(ChangeEvent{OperationType: "drop"})
	if err == nil {
		t.Fatal("expected error for unsupported operation type")
	}
}
