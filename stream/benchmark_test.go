package stream

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-mongo-cdc/checkpoint"
	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/metric"
	"github.com/Trendyol/go-mongo-cdc/mongo/message"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type noopCheckpointManager struct{}

func (noopCheckpointManager) GetCheckpoint(context.Context, int) (*checkpoint.Info, error) {
	return nil, nil
}

func (noopCheckpointManager) SaveResumeToken(context.Context, int, []byte, *bson.Timestamp) error {
	return nil
}

func (noopCheckpointManager) GetResumeToken(context.Context, int) ([]byte, *bson.Timestamp, error) {
	return nil, nil, nil
}

func (noopCheckpointManager) ClearResumeToken(context.Context, int) error {
	return nil
}

func (noopCheckpointManager) SaveBootstrapProgress(context.Context, int, any) error {
	return nil
}

func (noopCheckpointManager) GetBootstrapProgress(context.Context, int) (any, error) {
	return nil, nil
}

func (noopCheckpointManager) ClearBootstrapProgress(context.Context, int) error {
	return nil
}

func (noopCheckpointManager) SaveBootstrapClusterTime(context.Context, int, bson.Timestamp) error {
	return nil
}

func (noopCheckpointManager) GetBootstrapPlan(context.Context) (*checkpoint.BootstrapPlan, error) {
	return nil, nil
}

func (noopCheckpointManager) CreateBootstrapPlan(_ context.Context, plan checkpoint.BootstrapPlan) (*checkpoint.BootstrapPlan, error) {
	return &plan, nil
}

func (noopCheckpointManager) MarkBootstrapPartitionCompleted(context.Context, int, int) (bool, error) {
	return true, nil
}

func (noopCheckpointManager) MarkBootstrapPlanCompleted(context.Context) error {
	return nil
}

func (noopCheckpointManager) EnsureBootstrapPlanCompleted(context.Context) error {
	return nil
}

func (noopCheckpointManager) HasActiveStreamCheckpoints(context.Context) (bool, error) {
	return false, nil
}

type rawBSONCursor struct {
	raw       []byte
	remaining int
}

func (c *rawBSONCursor) Next(context.Context) bool {
	if c.remaining <= 0 {
		return false
	}
	c.remaining--
	return true
}

func (c *rawBSONCursor) Decode(val any) error {
	if dst, ok := val.(*bson.M); ok {
		return message.UnmarshalDocument(c.raw, dst)
	}
	return bson.Unmarshal(c.raw, val)
}

func (c *rawBSONCursor) Close(context.Context) error { return nil }
func (c *rawBSONCursor) Err() error                  { return nil }

type rawBSONChangeStream struct {
	raw       []byte
	token     []byte
	remaining int
}

func (cs *rawBSONChangeStream) Next(ctx context.Context) bool {
	return cs.TryNext(ctx)
}

func (cs *rawBSONChangeStream) TryNext(context.Context) bool {
	if cs.remaining <= 0 {
		return false
	}
	cs.remaining--
	return true
}

func (cs *rawBSONChangeStream) Decode(val any) error {
	if u, ok := val.(bson.Unmarshaler); ok {
		return u.UnmarshalBSON(cs.raw)
	}
	return bson.Unmarshal(cs.raw, val)
}

func (cs *rawBSONChangeStream) Err() error                  { return nil }
func (cs *rawBSONChangeStream) ID() int64                   { return 0 }
func (cs *rawBSONChangeStream) Close(context.Context) error { return nil }
func (cs *rawBSONChangeStream) ResumeToken() []byte         { return cs.token }

func newBenchmarkDocument() bson.M {
	return bson.M{
		"_id":         bson.NewObjectID(),
		"name":        "benchmark-product-item",
		"category":    "electronics",
		"price":       149.99,
		"stock":       42,
		"active":      true,
		"tags":        bson.A{"featured", "popular", "sale", "new-arrival"},
		"description": strings.Repeat("MongoDB CDC benchmark payload data. ", 20),
		"metadata": bson.M{
			"region":  "eu-west-1",
			"version": 3,
			"sku":     "SKU-99887766",
		},
	}
}

func newBenchmarkPartitionStream(checkpointType string, listener ListenerFunc) (*partitionStream, *streamWorker) {
	cfg := config.Config{
		MongoDB: config.MongoDB{
			Connection: config.Connection{
				URI:        "mongodb://localhost:27017",
				Database:   "benchdb",
				Collection: "benchcol",
			},
		},
		Partition: config.PartitionConfig{
			ConsumerGroup:  "bench",
			TotalPartition: 15,
		},
		Checkpoint: config.CheckpointConfig{
			Type:                  checkpointType,
			ChangeStreamSaveCount: 500,
			BootstrapSaveCount:    2500,
			TokenSaveTimeout:      5 * time.Second,
			IdleHeartbeatInterval: 3 * time.Minute,
			MaxIdleTime:           15 * time.Minute,
		},
	}
	cfg.SetDefault()

	ps := &partitionStream{
		cfg:               cfg,
		metric:            metric.NewMetric("benchdb", "benchcol"),
		listener:          listener,
		checkpointManager: noopCheckpointManager{},
		activeStreams:     make(map[int]*streamWorker),
	}
	worker := &streamWorker{
		partitionID:   0,
		lastEventTime: time.Now(),
		ctx:           context.Background(),
	}
	return ps, worker
}

func BenchmarkProcessChangeEvent_AutoAck(b *testing.B) {
	doc := newBenchmarkDocument()
	ev := message.ChangeEvent{
		OperationType: string(message.OperationInsert),
		DocumentKey:   message.DocumentKey{ID: doc["_id"]},
		FullDocument:  doc,
		Namespace:     message.Namespace{Database: "benchdb", Collection: "benchcol"},
		ClusterTime:   bson.Timestamp{T: uint32(time.Now().Unix()), I: 1},
	}
	resumeToken := []byte{
		0x82, 0x65, 0x00, 0x00, 0x01, 0x2b, 0x02, 0x2c, 0x01, 0x00, 0x29, 0x6e,
		0x5a, 0x10, 0x04, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
		0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0x46, 0x64, 0x5f, 0x69, 0x64,
	}

	ps, worker := newBenchmarkPartitionStream(config.CheckpointTypeAuto, func(lc *ListenerContext) error {
		lc.Ack()
		return nil
	})

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := ps.processEvent(worker, ev, resumeToken); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProcessChangeEvent_ManualAck(b *testing.B) {
	doc := newBenchmarkDocument()
	ev := message.ChangeEvent{
		OperationType: string(message.OperationInsert),
		DocumentKey:   message.DocumentKey{ID: doc["_id"]},
		FullDocument:  doc,
		Namespace:     message.Namespace{Database: "benchdb", Collection: "benchcol"},
		ClusterTime:   bson.Timestamp{T: uint32(time.Now().Unix()), I: 1},
	}
	resumeToken := []byte{
		0x82, 0x65, 0x00, 0x00, 0x01, 0x2b, 0x02, 0x2c, 0x01, 0x00, 0x29, 0x6e,
		0x5a, 0x10, 0x04, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
		0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0x46, 0x64, 0x5f, 0x69, 0x64,
	}

	ps, worker := newBenchmarkPartitionStream(config.CheckpointTypeManual, func(lc *ListenerContext) error {
		lc.Ack()
		return nil
	})

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := ps.processEvent(worker, ev, resumeToken); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProcessBootstrapEvent_AutoAck(b *testing.B) {
	doc := newBenchmarkDocument()
	ps, worker := newBenchmarkPartitionStream(config.CheckpointTypeAuto, func(lc *ListenerContext) error {
		lc.Ack()
		return nil
	})
	state := &bootstrapProcessState{}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		now := time.Now()
		ev := ps.createInsertEventFromDocument(doc, now)
		if err := ps.processBootstrapEvent(worker, ev, state, now); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConsumeChangeStreamEvents_BSONDecode(b *testing.B) {
	doc := newBenchmarkDocument()
	ev := message.ChangeEvent{
		OperationType: string(message.OperationInsert),
		DocumentKey:   message.DocumentKey{ID: doc["_id"]},
		FullDocument:  doc,
		Namespace:     message.Namespace{Database: "benchdb", Collection: "benchcol"},
		ClusterTime:   bson.Timestamp{T: uint32(time.Now().Unix()), I: 1},
	}
	raw, err := bson.Marshal(ev)
	if err != nil {
		b.Fatal(err)
	}
	resumeToken := []byte{
		0x82, 0x65, 0x00, 0x00, 0x01, 0x2b, 0x02, 0x2c, 0x01, 0x00, 0x29, 0x6e,
		0x5a, 0x10, 0x04, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
		0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0x46, 0x64, 0x5f, 0x69, 0x64,
	}

	ps, worker := newBenchmarkPartitionStream(config.CheckpointTypeAuto, func(lc *ListenerContext) error {
		lc.Ack()
		return nil
	})

	cs := &rawBSONChangeStream{raw: raw, token: resumeToken, remaining: b.N}
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	_ = ps.consumeChangeStreamEvents(worker, cs)
}

func BenchmarkBootstrapDocumentDispatch_BSONDecode(b *testing.B) {
	doc := newBenchmarkDocument()
	raw, err := bson.Marshal(doc)
	if err != nil {
		b.Fatal(err)
	}

	ps, worker := newBenchmarkPartitionStream(config.CheckpointTypeAuto, func(lc *ListenerContext) error {
		lc.Ack()
		return nil
	})
	state := &bootstrapProcessState{}
	cursor := &rawBSONCursor{raw: raw, remaining: b.N}

	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for cursor.Next(worker.ctx) {
		if err := ps.dispatchBootstrapDocumentToListener(worker, cursor, state); err != nil {
			b.Fatal(err)
		}
	}
}
