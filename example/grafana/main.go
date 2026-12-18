package main

import (
	"context"
	"fmt"
	"log"
	"time"

	cdc "github.com/Trendyol/go-mongo-cdc"
	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/Trendyol/go-mongo-cdc/mongo/message"
	"github.com/Trendyol/go-mongo-cdc/stream"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	mongoURI     = "mongodb://mongodb:27017/?replicaSet=rs0"
	database     = "exampleDB"
	collection   = "exampleCollection"
	fieldID      = "_id"
	fieldMessage = "message"
	fieldStatus  = "status"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	time.Sleep(15 * time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Seed initial data BEFORE starting CDC connector so bootstrap processes existing documents.
	log.Println("Seeding initial data before CDC starts...")
	if err := seedInitialData(ctx); err != nil {
		return err
	}
	log.Println("Initial data seeding completed, starting CDC connector...")

	go continuousSeedMongoDB(ctx)

	cfg := config.Config{
		MongoDB: config.MongoDB{
			Connection: config.Connection{
				URI:        mongoURI,
				Database:   database,
				Collection: collection,
			},
			ConnectionPool: config.ConnectionPool{
				MaxPoolSize:   100,
				MinPoolSize:   5,
				MaxIdleTimeMS: 300000,
			},
			Timeouts: config.Timeouts{
				ConnectTimeoutMS:         30000,
				ServerSelectionTimeoutMS: 60000,
				PingTimeoutMS:            10000,
			},
		},
		Metric: config.MetricConfig{
			Port: 8080,
		},
		Checkpoint: config.CheckpointConfig{
			TokenSaveInterval:       5 * time.Second,
			ChangeStreamSaveCount:   100,
			BootstrapSaveCount:      1000,
			BootstrapSaveInterval:   10 * time.Second,
			BootstrapQueryBatchSize: 1000,
		},
		Partition: config.PartitionConfig{
			ConsumerGroup:          "example-grafana",
			HeartbeatInterval:      10 * time.Second,
			WorkerTimeout:          90 * time.Second,
			RebalanceCheckInterval: 10 * time.Second,
			TotalPartition:         10,
		},
		Logger: config.LoggerConfig{LogLevel: "debug"},
	}

	connector, err := cdc.NewConnector(cfg, ProcessChangeEvent)
	if err != nil {
		return fmt.Errorf("create connector: %w", err)
	}
	defer connector.Close()

	return connector.Start(ctx)
}

func seedInitialData(ctx context.Context) error {
	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	if err != nil {
		return fmt.Errorf("connect to MongoDB: %w", err)
	}
	defer func() {
		_ = client.Disconnect(context.Background())
	}()

	if err := client.Ping(ctx, nil); err != nil {
		return fmt.Errorf("ping MongoDB: %w", err)
	}

	coll := client.Database(database).Collection(collection)

	count, err := coll.CountDocuments(ctx, bson.M{})
	if err != nil {
		log.Printf("Error counting documents: %v", err)
	}
	if count > 0 {
		log.Printf("Collection already has %d documents, skipping initial seeding", count)
		return nil
	}

	const (
		initialDocCount = 20000
		batchSize       = 1000
	)
	log.Printf("Starting initial data seeding: %d documents...", initialDocCount)

	for i := 0; i < initialDocCount; i += batchSize {
		docs := make([]any, 0, batchSize)
		for j := 0; j < batchSize && (i+j) < initialDocCount; j++ {
			docNum := i + j + 1
			docs = append(docs, bson.M{
				fieldID:      fmt.Sprintf("doc-%d", docNum),
				"counter":    docNum,
				fieldMessage: "Initial Bootstrap Data",
				"category":   fmt.Sprintf("category-%d", docNum%10),
				fieldStatus:  "active",
				"timestamp":  time.Now(),
			})
		}

		if _, err := coll.InsertMany(ctx, docs, options.InsertMany().SetOrdered(false)); err != nil {
			log.Printf("Error inserting batch starting at %d: %v", i, err)
		} else {
			log.Printf("Inserted batch: %d-%d documents", i+1, i+len(docs))
		}
	}

	log.Printf("Initial data seeding completed: %d documents inserted", initialDocCount)
	return nil
}

func continuousSeedMongoDB(ctx context.Context) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(5 * time.Second):
	}

	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	if err != nil {
		log.Printf("failed to connect seeder to MongoDB: %v", err)
		return
	}
	defer func() {
		_ = client.Disconnect(context.Background())
	}()

	if err := client.Ping(ctx, nil); err != nil {
		log.Printf("failed to ping MongoDB from seeder: %v", err)
		return
	}

	coll := client.Database(database).Collection(collection)
	log.Println("Starting continuous data operations...")

	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()

	counter := 20000
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		counter++
		documentID := fmt.Sprintf("doc-%d", counter)
		document := bson.M{
			fieldID:      documentID,
			"counter":    counter,
			fieldMessage: "Continuous Operation",
			"category":   fmt.Sprintf("category-%d", counter%10),
			fieldStatus:  "active",
			"timestamp":  time.Now(),
		}

		opts := options.UpdateOne().SetUpsert(true)
		if _, err := coll.UpdateOne(ctx, bson.M{fieldID: documentID}, bson.M{"$set": document}, opts); err != nil {
			log.Printf("Error upserting document: %v", err)
		}

		if counter%10 == 0 {
			deleteID := fmt.Sprintf("doc-%d", counter-5)
			if _, err := coll.DeleteOne(ctx, bson.M{fieldID: deleteID}); err != nil {
				log.Printf("Error deleting document: %v", err)
			}
		}

		if counter%20 == 0 {
			updateID := fmt.Sprintf("doc-%d", counter-14)
			updateDoc := bson.M{
				"$set": bson.M{
					fieldMessage:   "Updated Document",
					fieldStatus:    "updated",
					"last_updated": time.Now(),
				},
			}
			if _, err := coll.UpdateOne(ctx, bson.M{fieldID: updateID}, updateDoc); err != nil {
				log.Printf("Error updating document: %v", err)
			}
		}
	}
}

func ProcessChangeEvent(lc *stream.ListenerContext) error {
	select {
	case <-lc.Context.Done():
		logger.Log.Info("Shutdown signal received, stopping event processing")
		return lc.Context.Err()
	default:
	}

	switch lc.Message.OperationType {
	case message.OperationInsert, message.OperationUpdate, message.OperationReplace:
		if lc.Message.FullDocument != nil {
			logger.Log.Info(
				"Document changed - operation: %s, document: %v, partitionId: %d",
				string(lc.Message.OperationType),
				lc.Message.DocumentID,
				lc.PartitionID,
			)
		}
	case message.OperationDelete:
		logger.Log.Info("Document deleted - documentId: %v, partitionId: %d", lc.Message.DocumentID, lc.PartitionID)
	}

	lc.Ack()
	return nil
}
