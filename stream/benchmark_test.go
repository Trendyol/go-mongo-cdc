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
	"github.com/Trendyol/go-mongo-cdc/partition"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type noopCheckpointManager struct{}

func (noopCheckpointManager) GetStreamState(context.Context) (*checkpoint.StreamState, error) {
	return nil, nil
}

func (noopCheckpointManager) InitStreamState(_ context.Context, ts bson.Timestamp) (*checkpoint.StreamState, error) {
	return &checkpoint.StreamState{HandoffClusterTime: ts}, nil
}

func (noopCheckpointManager) AdvanceStreamEpoch(
	_ context.Context, _ uint64, newEpoch uint64, newTotal int, ts bson.Timestamp,
) (*checkpoint.StreamState, bool, error) {
	return &checkpoint.StreamState{Epoch: newEpoch, TotalMembers: newTotal, HandoffClusterTime: ts}, true, nil
}

func (noopCheckpointManager) SaveSlotCheckpoint(context.Context, uint64, int, int, []byte, *bson.Timestamp) error {
	return nil
}

func (noopCheckpointManager) GetSlotCheckpoint(context.Context, int) (*checkpoint.SlotCheckpoint, error) {
	return nil, nil
}

func (noopCheckpointManager) ListEpochSlotCheckpoints(context.Context, uint64) ([]checkpoint.SlotCheckpoint, error) {
	return nil, nil
}

func (noopCheckpointManager) GetBootstrapPlan(context.Context) (*checkpoint.BootstrapPlan, error) {
	return nil, nil
}

func (noopCheckpointManager) CreateBootstrapPlan(_ context.Context, plan checkpoint.BootstrapPlan) (*checkpoint.BootstrapPlan, error) {
	return &plan, nil
}

func (noopCheckpointManager) PopulateBootstrapPlan(_ context.Context, plan checkpoint.BootstrapPlan) (*checkpoint.BootstrapPlan, error) {
	return &plan, nil
}

func (noopCheckpointManager) EnsureBootstrapChunks(context.Context, uint64, int) error {
	return nil
}

func (noopCheckpointManager) ClaimBootstrapChunk(context.Context, uint64, string, time.Time) (*checkpoint.BootstrapChunk, error) {
	return nil, nil
}

func (noopCheckpointManager) RenewBootstrapChunkLease(context.Context, uint64, int, string) error {
	return nil
}

func (noopCheckpointManager) SaveBootstrapChunkProgress(context.Context, uint64, int, string, any) error {
	return nil
}

func (noopCheckpointManager) CompleteBootstrapChunk(context.Context, uint64, int, string) error {
	return nil
}

func (noopCheckpointManager) ReleaseBootstrapChunk(context.Context, uint64, int, string) error {
	return nil
}

func (noopCheckpointManager) CountIncompleteBootstrapChunks(context.Context, uint64) (int64, error) {
	return 0, nil
}

func (noopCheckpointManager) MarkBootstrapPlanCompleted(context.Context, uint64) error {
	return nil
}

func (noopCheckpointManager) TriggerResnapshot(context.Context, uint64) (bool, error) {
	return true, nil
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
			ConsumerGroup: "bench",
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
		cfg:                   cfg,
		metric:                metric.NewMetric("benchdb", "benchcol"),
		listener:              listener,
		checkpointManager:     noopCheckpointManager{},
		activeBootstrapChunks: make(map[int]*bootstrapChunkWorker),
	}
	worker := &streamWorker{
		topology:        partition.Topology{Epoch: 1, MemberID: "w0", MemberIndex: 0, TotalMembers: 1},
		partitionID:     0,
		totalPartitions: 1,
		lastEventTime:   time.Now(),
		ctx:             context.Background(),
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
	ps, _ := newBenchmarkPartitionStream(config.CheckpointTypeAuto, func(lc *ListenerContext) error {
		lc.Ack()
		return nil
	})
	cw := &bootstrapChunkWorker{ctx: context.Background(), generation: 1, chunkID: 0, leaseOwner: "w0#b0"}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		now := time.Now()
		ev := ps.createInsertEventFromDocument(doc, now)
		if err := ps.processBootstrapEvent(cw, ev, now); err != nil {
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

	ps, _ := newBenchmarkPartitionStream(config.CheckpointTypeAuto, func(lc *ListenerContext) error {
		lc.Ack()
		return nil
	})
	cw := &bootstrapChunkWorker{ctx: context.Background(), generation: 1, chunkID: 0, leaseOwner: "w0#b0"}
	cursor := &rawBSONCursor{raw: raw, remaining: b.N}

	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for cursor.Next(cw.ctx) {
		if err := ps.dispatchBootstrapChunkDocument(cw, cursor); err != nil {
			b.Fatal(err)
		}
	}
}
