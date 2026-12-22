//go:build integration

package cdc_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	cdc "github.com/Trendyol/go-mongo-cdc"
	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/mongo/message"
	"github.com/Trendyol/go-mongo-cdc/stream"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func integrationMongoURI() string {
	if uri := os.Getenv("MONGO_URI"); uri != "" {
		return uri
	}
	return "mongodb://localhost:27017/?replicaSet=rs0"
}

func setupIntegrationDB(t *testing.T) (*mongo.Client, string, *mongo.Collection) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, err := mongo.Connect(options.Client().ApplyURI(integrationMongoURI()))
	if err != nil {
		t.Fatalf("connect mongodb: %v", err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		t.Fatalf("ping mongodb (%s): %v", config.SanitizeURI(integrationMongoURI()), err)
	}

	dbName := fmt.Sprintf("cdc_it_%d", time.Now().UnixNano())
	collName := "items"

	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dropCancel()
		_ = client.Database(dbName).Drop(dropCtx)
		_ = client.Disconnect(dropCtx)
	})

	return client, dbName, client.Database(dbName).Collection(collName)
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	return port
}

func baseIntegrationConfig(t *testing.T, dbName, collName, consumerGroup string, totalPartitions int) config.Config {
	t.Helper()
	return config.Config{
		MongoDB: config.MongoDB{
			Connection: config.Connection{
				URI:        integrationMongoURI(),
				Database:   dbName,
				Collection: collName,
			},
			Timeouts: config.Timeouts{
				ConnectTimeoutMS:         10000,
				ServerSelectionTimeoutMS: 10000,
				PingTimeoutMS:            5000,
			},
		},
		Partition: config.PartitionConfig{
			ConsumerGroup:          consumerGroup,
			TotalPartition:         totalPartitions,
			HeartbeatInterval:      1 * time.Second,
			WorkerTimeout:          5 * time.Second,
			RebalanceCheckInterval: 1 * time.Second,
			StartupDelay:           0,
		},
		Checkpoint: config.CheckpointConfig{
			Type:                    config.CheckpointTypeAuto,
			TokenSaveTimeout:        5 * time.Second,
			TokenSaveInterval:       500 * time.Millisecond,
			ChangeStreamSaveCount:   1,
			BootstrapSaveCount:      5,
			BootstrapSaveInterval:   500 * time.Millisecond,
			BootstrapQueryBatchSize: 100,
			IdleHeartbeatInterval:   10 * time.Second,
			MaxIdleTime:             30 * time.Second,
		},
		Metric: config.MetricConfig{
			BindAddress: "127.0.0.1",
			Port:        freePort(t),
			Path:        "/metrics",
		},
		Logger:                  config.LoggerConfig{LogLevel: "info"},
		GracefulShutdownTimeout: 5 * time.Second,
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func waitForReady(t *testing.T, conn cdc.Connector) string {
	t.Helper()
	httpClient := &http.Client{Timeout: 2 * time.Second}
	var addr string
	waitForCondition(t, 20*time.Second, "connector /ready == 200", func() bool {
		addr = conn.MetricsAddr()
		if addr == "" {
			return false
		}
		resp, err := httpClient.Get("http://" + addr + "/ready")
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	return addr
}

func scrapeMetrics(t *testing.T, addr string) string {
	t.Helper()
	httpClient := &http.Client{Timeout: 3 * time.Second}
	resp, err := httpClient.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics status = %d", resp.StatusCode)
	}
	return string(body)
}

func TestIntegration_BootstrapAndLiveChangeStream(t *testing.T) {
	_, dbName, coll := setupIntegrationDB(t)

	const seedCount = 30
	seedDocs := make([]any, 0, seedCount)
	for i := range seedCount {
		seedDocs = append(seedDocs, bson.M{"_id": fmt.Sprintf("seed-%02d", i), "seq": i, "tag": "initial"})
	}
	if _, err := coll.InsertMany(context.Background(), seedDocs); err != nil {
		t.Fatalf("seed InsertMany failed: %v", err)
	}

	var (
		mu           sync.Mutex
		bootstrapIDs = make(map[string]int)
		liveInserts  = make(map[string]int)
		liveUpdates  = make(map[string]message.Message)
		liveReplaces = make(map[string]message.Message)
		liveDeletes  = make(map[string]int)
	)

	listener := func(lc *stream.ListenerContext) error {
		id := fmt.Sprint(lc.Message.DocumentID)
		mu.Lock()
		if lc.IsBootstrap {
			bootstrapIDs[id]++
		} else {
			switch lc.Message.OperationType {
			case message.OperationInsert:
				liveInserts[id]++
			case message.OperationUpdate:
				liveUpdates[id] = lc.Message
			case message.OperationReplace:
				liveReplaces[id] = lc.Message
			case message.OperationDelete:
				liveDeletes[id]++
			}
		}
		mu.Unlock()
		lc.Ack()
		return nil
	}

	cfg := baseIntegrationConfig(t, dbName, "items", "it-bootstrap-live", 4)
	conn, err := cdc.NewConnector(cfg, listener)
	if err != nil {
		t.Fatalf("NewConnector failed: %v", err)
	}
	defer conn.Close()

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- conn.Start(runCtx)
	}()

	metricsAddr := waitForReady(t, conn)

	// Wait for all 30 seeded documents to arrive via bootstrap.
	waitForCondition(t, 20*time.Second, "all 30 bootstrap documents", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(bootstrapIDs) == seedCount
	})

	// Give change streams a brief moment to attach across all 4 partitions after bootstrap finishes.
	time.Sleep(1 * time.Second)

	// Perform live inserts, updates (with $set + $unset), replaces, and deletes.
	const liveInsertCount = 10
	for i := range liveInsertCount {
		if _, err := coll.InsertOne(context.Background(), bson.M{"_id": fmt.Sprintf("live-%02d", i), "v": i, "dropMe": true}); err != nil {
			t.Fatalf("live InsertOne %d failed: %v", i, err)
		}
	}

	for i := range 5 {
		id := fmt.Sprintf("live-%02d", i)
		if _, err := coll.UpdateOne(
			context.Background(),
			bson.M{"_id": id},
			bson.M{"$set": bson.M{"v": i + 100}, "$unset": bson.M{"dropMe": ""}},
		); err != nil {
			t.Fatalf("live UpdateOne %s failed: %v", id, err)
		}
	}

	for i := 5; i < 7; i++ {
		id := fmt.Sprintf("live-%02d", i)
		if _, err := coll.ReplaceOne(
			context.Background(),
			bson.M{"_id": id},
			bson.M{"_id": id, "replaced": true},
		); err != nil {
			t.Fatalf("live ReplaceOne %s failed: %v", id, err)
		}
	}

	for i := 7; i < 10; i++ {
		id := fmt.Sprintf("live-%02d", i)
		if _, err := coll.DeleteOne(context.Background(), bson.M{"_id": id}); err != nil {
			t.Fatalf("live DeleteOne %s failed: %v", id, err)
		}
	}

	waitForCondition(t, 20*time.Second, "all live insert/update/replace/delete events", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(liveInserts) == liveInsertCount &&
			len(liveUpdates) == 5 &&
			len(liveReplaces) == 2 &&
			len(liveDeletes) == 3
	})

	mu.Lock()
	for id, count := range bootstrapIDs {
		if count != 1 {
			t.Errorf("bootstrap doc %s delivered %d times, want 1", id, count)
		}
	}
	for id, msg := range liveUpdates {
		if msg.UpdateDescription == nil {
			t.Errorf("update event %s missing UpdateDescription", id)
			continue
		}
		if _, ok := msg.UpdateDescription.UpdatedFields["v"]; !ok {
			t.Errorf("update event %s missing updated field 'v': %+v", id, msg.UpdateDescription.UpdatedFields)
		}
		if len(msg.UpdateDescription.RemovedFields) != 1 || msg.UpdateDescription.RemovedFields[0] != "dropMe" {
			t.Errorf("update event %s removedFields = %v, want [dropMe]", id, msg.UpdateDescription.RemovedFields)
		}
	}
	for id, msg := range liveReplaces {
		if msg.FullDocument["replaced"] != true {
			t.Errorf("replace event %s missing replaced=true: %+v", id, msg.FullDocument)
		}
	}
	mu.Unlock()

	metricsBody := scrapeMetrics(t, metricsAddr)
	expectedSubstrings := []string{
		fmt.Sprintf(`go_mongo_cdc_bootstrap_document_total{collection="items",database="%s"} 30`, dbName),
		fmt.Sprintf(`go_mongo_cdc_bootstrap_active{collection="items",database="%s"} 0`, dbName),
		fmt.Sprintf(`go_mongo_cdc_insert_total{collection="items",database="%s"} 40`, dbName),
		fmt.Sprintf(`go_mongo_cdc_update_total{collection="items",database="%s"} 5`, dbName),
		fmt.Sprintf(`go_mongo_cdc_replace_total{collection="items",database="%s"} 2`, dbName),
		fmt.Sprintf(`go_mongo_cdc_delete_total{collection="items",database="%s"} 3`, dbName),
		fmt.Sprintf(`go_mongo_cdc_active_partitions{collection="items",database="%s"} 4`, dbName),
	}
	for _, want := range expectedSubstrings {
		if !strings.Contains(metricsBody, want) {
			t.Errorf("/metrics missing %q", want)
		}
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("connector Start returned error on shutdown: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("connector did not shut down within 15s")
	}
}

func TestIntegration_CheckpointPersistenceAndRestartRecovery(t *testing.T) {
	_, dbName, coll := setupIntegrationDB(t)

	const seedCount = 12
	for i := range seedCount {
		if _, err := coll.InsertOne(context.Background(), bson.M{"_id": fmt.Sprintf("seed-%02d", i)}); err != nil {
			t.Fatalf("seed insert: %v", err)
		}
	}

	var (
		mu       sync.Mutex
		run1Boot = make(map[string]bool)
		run1Live = make(map[string]bool)
	)
	cfg1 := baseIntegrationConfig(t, dbName, "items", "it-restart-cg", 4)
	conn1, err := cdc.NewConnector(cfg1, func(lc *stream.ListenerContext) error {
		mu.Lock()
		if lc.IsBootstrap {
			run1Boot[fmt.Sprint(lc.Message.DocumentID)] = true
		} else {
			run1Live[fmt.Sprint(lc.Message.DocumentID)] = true
		}
		mu.Unlock()
		lc.Ack()
		return nil
	})
	if err != nil {
		t.Fatalf("NewConnector(1) failed: %v", err)
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	errCh1 := make(chan error, 1)
	go func() { errCh1 <- conn1.Start(ctx1) }()

	waitForReady(t, conn1)
	waitForCondition(t, 20*time.Second, "run1 bootstrap complete", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(run1Boot) == seedCount
	})
	time.Sleep(1 * time.Second)

	// Write 8 live docs so partitions record resume tokens before shutdown.
	for i := range 8 {
		if _, err := coll.InsertOne(context.Background(), bson.M{"_id": fmt.Sprintf("pre-stop-%02d", i)}); err != nil {
			t.Fatalf("pre-stop insert: %v", err)
		}
	}
	waitForCondition(t, 15*time.Second, "run1 pre-stop live events", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(run1Live) == 8
	})

	// Stop connector 1 cleanly (flushing final checkpoints).
	cancel1()
	if err := <-errCh1; err != nil {
		t.Fatalf("conn1 shutdown error: %v", err)
	}
	conn1.Close()

	// Insert 8 documents while no worker is running.
	const offlineCount = 8
	for i := range offlineCount {
		if _, err := coll.InsertOne(context.Background(), bson.M{"_id": fmt.Sprintf("offline-%02d", i)}); err != nil {
			t.Fatalf("offline insert: %v", err)
		}
	}

	// Start connector 2 with the same consumer group; it must resume from checkpoints without re-bootstrapping!
	var (
		mu2      sync.Mutex
		run2Boot = make(map[string]bool)
		run2Live = make(map[string]bool)
	)
	cfg2 := baseIntegrationConfig(t, dbName, "items", "it-restart-cg", 4)
	conn2, err := cdc.NewConnector(cfg2, func(lc *stream.ListenerContext) error {
		mu2.Lock()
		if lc.IsBootstrap {
			run2Boot[fmt.Sprint(lc.Message.DocumentID)] = true
		} else {
			run2Live[fmt.Sprint(lc.Message.DocumentID)] = true
		}
		mu2.Unlock()
		lc.Ack()
		return nil
	})
	if err != nil {
		t.Fatalf("NewConnector(2) failed: %v", err)
	}
	defer conn2.Close()

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	errCh2 := make(chan error, 1)
	go func() { errCh2 <- conn2.Start(ctx2) }()

	waitForReady(t, conn2)
	waitForCondition(t, 20*time.Second, "run2 catches up all 8 offline docs", func() bool {
		mu2.Lock()
		defer mu2.Unlock()
		for i := range offlineCount {
			if !run2Live[fmt.Sprintf("offline-%02d", i)] {
				return false
			}
		}
		return true
	})

	mu2.Lock()
	bootCount := len(run2Boot)
	mu2.Unlock()
	if bootCount != 0 {
		t.Errorf("expected 0 bootstrap events on restart recovery, got %d", bootCount)
	}

	cancel2()
	if err := <-errCh2; err != nil {
		t.Fatalf("conn2 shutdown error: %v", err)
	}
}

func TestIntegration_MultiWorkerRebalanceAndFailover(t *testing.T) {
	_, dbName, coll := setupIntegrationDB(t)

	for i := range 8 {
		if _, err := coll.InsertOne(context.Background(), bson.M{"_id": fmt.Sprintf("init-%02d", i)}); err != nil {
			t.Fatalf("init insert: %v", err)
		}
	}

	var (
		mu       sync.Mutex
		w1Boot   = make(map[string]bool)
		w1Events = make(map[string]int)
		w2Events = make(map[string]int)
	)

	cfg1 := baseIntegrationConfig(t, dbName, "items", "it-rebalance-cg", 4)
	conn1, err := cdc.NewConnector(cfg1, func(lc *stream.ListenerContext) error {
		id := fmt.Sprint(lc.Message.DocumentID)
		mu.Lock()
		if lc.IsBootstrap {
			w1Boot[id] = true
		} else {
			w1Events[id]++
		}
		mu.Unlock()
		lc.Ack()
		return nil
	})
	if err != nil {
		t.Fatalf("NewConnector(w1) failed: %v", err)
	}
	defer conn1.Close()

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	errCh1 := make(chan error, 1)
	go func() { errCh1 <- conn1.Start(ctx1) }()

	addr1 := waitForReady(t, conn1)
	waitForCondition(t, 20*time.Second, "w1 finishes initial bootstrap", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(w1Boot) == 8
	})
	waitForCondition(t, 15*time.Second, "w1 owns all 4 partitions", func() bool {
		return strings.Contains(scrapeMetrics(t, addr1), fmt.Sprintf(`go_mongo_cdc_active_partitions{collection="items",database="%s"} 4`, dbName))
	})

	// Start worker 2 in the same consumer group; partitions must rebalance 2 / 2 cleanly.
	cfg2 := baseIntegrationConfig(t, dbName, "items", "it-rebalance-cg", 4)
	conn2, err := cdc.NewConnector(cfg2, func(lc *stream.ListenerContext) error {
		if !lc.IsBootstrap {
			id := fmt.Sprint(lc.Message.DocumentID)
			mu.Lock()
			w2Events[id]++
			mu.Unlock()
		}
		lc.Ack()
		return nil
	})
	if err != nil {
		t.Fatalf("NewConnector(w2) failed: %v", err)
	}
	defer conn2.Close()

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	errCh2 := make(chan error, 1)
	go func() { errCh2 <- conn2.Start(ctx2) }()

	addr2 := waitForReady(t, conn2)
	wantTwo := fmt.Sprintf(`go_mongo_cdc_active_partitions{collection="items",database="%s"} 2`, dbName)
	waitForCondition(t, 25*time.Second, "rebalance to 2 partitions each", func() bool {
		return strings.Contains(scrapeMetrics(t, addr1), wantTwo) &&
			strings.Contains(scrapeMetrics(t, addr2), wantTwo)
	})
	time.Sleep(1 * time.Second)

	// Insert 24 documents across all 4 partitions; verify union receives every doc exactly once with both workers active.
	const batchCount = 24
	for i := range batchCount {
		if _, err := coll.InsertOne(context.Background(), bson.M{"_id": fmt.Sprintf("shared-%02d", i)}); err != nil {
			t.Fatalf("shared insert %d: %v", i, err)
		}
	}

	waitForCondition(t, 20*time.Second, "all 24 shared docs delivered across w1+w2", func() bool {
		mu.Lock()
		defer mu.Unlock()
		for i := range batchCount {
			id := fmt.Sprintf("shared-%02d", i)
			if w1Events[id]+w2Events[id] == 0 {
				return false
			}
		}
		return true
	})

	mu.Lock()
	var w1Shared, w2Shared int
	for i := range batchCount {
		id := fmt.Sprintf("shared-%02d", i)
		total := w1Events[id] + w2Events[id]
		if total != 1 {
			t.Errorf("split-brain or duplicate delivery for %s: w1=%d w2=%d", id, w1Events[id], w2Events[id])
		}
		w1Shared += w1Events[id]
		w2Shared += w2Events[id]
	}
	mu.Unlock()
	if w1Shared == 0 || w2Shared == 0 {
		t.Errorf("expected both workers to process shared events, got w1=%d w2=%d", w1Shared, w2Shared)
	}

	// Stop worker 2 and verify worker 1 reclaims all 4 partitions and consumes subsequent writes.
	cancel2()
	if err := <-errCh2; err != nil {
		t.Fatalf("w2 shutdown error: %v", err)
	}
	conn2.Close()

	wantFour := fmt.Sprintf(`go_mongo_cdc_active_partitions{collection="items",database="%s"} 4`, dbName)
	waitForCondition(t, 25*time.Second, "w1 reclaims all 4 partitions after w2 leaves", func() bool {
		return strings.Contains(scrapeMetrics(t, addr1), wantFour)
	})
	time.Sleep(1 * time.Second)

	for i := range 8 {
		if _, err := coll.InsertOne(context.Background(), bson.M{"_id": fmt.Sprintf("after-failover-%02d", i)}); err != nil {
			t.Fatalf("after-failover insert %d: %v", i, err)
		}
	}
	waitForCondition(t, 20*time.Second, "w1 receives all 8 post-failover docs", func() bool {
		mu.Lock()
		defer mu.Unlock()
		for i := range 8 {
			if w1Events[fmt.Sprintf("after-failover-%02d", i)] != 1 {
				return false
			}
		}
		return true
	})

	cancel1()
	if err := <-errCh1; err != nil {
		t.Fatalf("w1 shutdown error: %v", err)
	}
}

func TestIntegration_ManualCheckpointMode(t *testing.T) {
	client, dbName, coll := setupIntegrationDB(t)

	if _, err := coll.InsertOne(context.Background(), bson.M{"_id": "manual-seed-1"}); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	var (
		mu      sync.Mutex
		gotBoot bool
		gotLive bool
	)

	cfg := baseIntegrationConfig(t, dbName, "items", "it-manual-cg", 2)
	cfg.Checkpoint.Type = config.CheckpointTypeManual
	conn, err := cdc.NewConnector(cfg, func(lc *stream.ListenerContext) error {
		// Call Ack() before signaling gotBoot/gotLive so Commit() observes the pending token immediately.
		lc.Ack()
		mu.Lock()
		if lc.IsBootstrap {
			gotBoot = true
		} else if fmt.Sprint(lc.Message.DocumentID) == "manual-live-1" {
			gotLive = true
		}
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("NewConnector(manual) failed: %v", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- conn.Start(ctx) }()

	waitForReady(t, conn)
	waitForCondition(t, 15*time.Second, "manual bootstrap doc received", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return gotBoot
	})
	time.Sleep(1 * time.Second)

	if _, err := coll.InsertOne(context.Background(), bson.M{"_id": "manual-live-1"}); err != nil {
		t.Fatalf("manual live insert: %v", err)
	}
	waitForCondition(t, 15*time.Second, "manual live doc received", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return gotLive
	})

	conn.Commit()

	// Verify at least one checkpoint document with a resumeToken was saved to MongoDB.
	cpColl := client.Database(dbName).Collection("items_checkpoints_it-manual-cg")
	count, err := cpColl.CountDocuments(context.Background(), bson.M{"resumeToken": bson.M{"$exists": true}})
	if err != nil {
		t.Fatalf("CountDocuments checkpoints failed: %v", err)
	}
	if count == 0 {
		t.Fatal("expected manual Commit() to persist at least one resumeToken checkpoint")
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("manual connector shutdown error: %v", err)
	}
}

func TestIntegration_RangeBootstrapFullDocumentDefaultAndReadPreference(t *testing.T) {
	client, dbName, coll := setupIntegrationDB(t)

	const seedCount = 60
	seedDocs := make([]any, 0, seedCount)
	for i := range seedCount {
		seedDocs = append(seedDocs, bson.M{"_id": fmt.Sprintf("range-%03d", i), "v": i})
	}
	if _, err := coll.InsertMany(context.Background(), seedDocs); err != nil {
		t.Fatalf("seed InsertMany failed: %v", err)
	}

	var (
		mu           sync.Mutex
		bootstrapIDs = make(map[string]int)
		liveUpdates  = make(map[string]message.Message)
		liveInserts  = make(map[string]int)
	)

	cfg := baseIntegrationConfig(t, dbName, "items", "it-range-opt", 6)
	cfg.MongoDB.Connection.ReadPreference = config.ReadPreferenceSecondaryPreferred
	cfg.Bootstrap.Strategy = config.BootstrapStrategyRange
	cfg.Bootstrap.MaxConcurrency = 2
	cfg.Bootstrap.BatchDelay = 2 * time.Millisecond
	cfg.Checkpoint.BootstrapQueryBatchSize = 10
	cfg.ChangeStream.FullDocument = config.FullDocumentDefault
	cfg.ChangeStream.MaxAwaitTime = 5 * time.Second

	conn, err := cdc.NewConnector(cfg, func(lc *stream.ListenerContext) error {
		id := fmt.Sprint(lc.Message.DocumentID)
		mu.Lock()
		if lc.IsBootstrap {
			bootstrapIDs[id]++
		} else {
			switch lc.Message.OperationType {
			case message.OperationInsert:
				liveInserts[id]++
			case message.OperationUpdate:
				liveUpdates[id] = lc.Message
			default:
			}
		}
		mu.Unlock()
		lc.Ack()
		return nil
	})
	if err != nil {
		t.Fatalf("NewConnector failed: %v", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- conn.Start(ctx) }()

	waitForReady(t, conn)
	waitForCondition(t, 20*time.Second, "all 60 range-bootstrapped docs", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(bootstrapIDs) == seedCount
	})

	// Verify shared range bootstrap plan persisted and completed across all 6 partitions.
	cpColl := client.Database(dbName).Collection("items_checkpoints_it-range-opt")
	var plan struct {
		Strategy            string          `bson:"strategy"`
		Boundaries          []bson.RawValue `bson:"boundaries"`
		CompletedPartitions []int           `bson:"completedPartitions"`
		Completed           bool            `bson:"completed"`
	}
	waitForCondition(t, 10*time.Second, "shared bootstrap plan marked completed", func() bool {
		err := cpColl.FindOne(context.Background(), bson.M{"_id": dbName + "_items_bootstrap_plan"}).Decode(&plan)
		return err == nil && plan.Completed
	})
	if plan.Strategy != config.BootstrapStrategyRange {
		t.Errorf("plan.Strategy = %q, want %q", plan.Strategy, config.BootstrapStrategyRange)
	}
	if len(plan.Boundaries) != 5 {
		t.Errorf("plan.Boundaries len = %d, want 5", len(plan.Boundaries))
	}
	if len(plan.CompletedPartitions) != 6 {
		t.Errorf("plan.CompletedPartitions len = %d, want 6", len(plan.CompletedPartitions))
	}

	// Give change streams a brief moment to attach after barrier lift, then issue live insert & update.
	time.Sleep(1 * time.Second)
	if _, err := coll.InsertOne(context.Background(), bson.M{"_id": "range-live-1", "v": 1}); err != nil {
		t.Fatalf("live insert failed: %v", err)
	}
	if _, err := coll.UpdateOne(context.Background(), bson.M{"_id": "range-005"}, bson.M{"$set": bson.M{"v": 999}}); err != nil {
		t.Fatalf("live update failed: %v", err)
	}

	waitForCondition(t, 15*time.Second, "live insert and delta-only update received", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return liveInserts["range-live-1"] == 1 && len(liveUpdates) == 1
	})

	mu.Lock()
	for id, count := range bootstrapIDs {
		if count != 1 {
			t.Errorf("bootstrap doc %s delivered %d times, want 1", id, count)
		}
	}
	upd := liveUpdates["range-005"]
	if upd.FullDocument != nil {
		t.Errorf("expected FullDocument == nil when fullDocument=default, got %+v", upd.FullDocument)
	}
	if upd.UpdateDescription == nil || upd.UpdateDescription.UpdatedFields["v"] != int32(999) {
		t.Errorf("unexpected UpdateDescription for default fullDocument mode: %+v", upd.UpdateDescription)
	}
	mu.Unlock()

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("range connector shutdown error: %v", err)
	}
}

func TestIntegration_RangeBootstrapEmptyCollectionAndHashStrategy(t *testing.T) {
	_, dbName, coll := setupIntegrationDB(t)

	// 1) Empty collection with range bootstrap across 4 partitions must lift barrier and stream live writes.
	var (
		mu       sync.Mutex
		gotRange = make(map[string]int)
	)
	cfgRange := baseIntegrationConfig(t, dbName, "items", "it-empty-range", 4)
	cfgRange.Bootstrap.Strategy = config.BootstrapStrategyRange
	connRange, err := cdc.NewConnector(cfgRange, func(lc *stream.ListenerContext) error {
		if !lc.IsBootstrap {
			mu.Lock()
			gotRange[fmt.Sprint(lc.Message.DocumentID)]++
			mu.Unlock()
		}
		lc.Ack()
		return nil
	})
	if err != nil {
		t.Fatalf("NewConnector(empty range) failed: %v", err)
	}
	defer connRange.Close()

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	errCh1 := make(chan error, 1)
	go func() { errCh1 <- connRange.Start(ctx1) }()

	waitForReady(t, connRange)
	time.Sleep(1 * time.Second)

	for i := range 8 {
		if _, err := coll.InsertOne(context.Background(), bson.M{"_id": fmt.Sprintf("empty-live-%d", i)}); err != nil {
			t.Fatalf("insert %d failed: %v", i, err)
		}
	}
	waitForCondition(t, 15*time.Second, "all 8 docs received after empty range bootstrap", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(gotRange) == 8
	})

	cancel1()
	if err := <-errCh1; err != nil {
		t.Fatalf("empty range connector shutdown error: %v", err)
	}

	// 2) Explicit hash bootstrap strategy still snapshots all 8 docs cleanly.
	var (
		muHash   sync.Mutex
		hashBoot = make(map[string]int)
	)
	cfgHash := baseIntegrationConfig(t, dbName, "items", "it-hash-strategy", 4)
	cfgHash.Bootstrap.Strategy = config.BootstrapStrategyHash
	connHash, err := cdc.NewConnector(cfgHash, func(lc *stream.ListenerContext) error {
		if lc.IsBootstrap {
			muHash.Lock()
			hashBoot[fmt.Sprint(lc.Message.DocumentID)]++
			muHash.Unlock()
		}
		lc.Ack()
		return nil
	})
	if err != nil {
		t.Fatalf("NewConnector(hash) failed: %v", err)
	}
	defer connHash.Close()

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	errCh2 := make(chan error, 1)
	go func() { errCh2 <- connHash.Start(ctx2) }()

	waitForReady(t, connHash)
	waitForCondition(t, 15*time.Second, "all 8 docs received via hash bootstrap", func() bool {
		muHash.Lock()
		defer muHash.Unlock()
		return len(hashBoot) == 8
	})

	cancel2()
	if err := <-errCh2; err != nil {
		t.Fatalf("hash connector shutdown error: %v", err)
	}
}
