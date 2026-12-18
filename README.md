# Go MongoDB CDC [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-mongo-cdc.svg)](https://pkg.go.dev/github.com/Trendyol/go-mongo-cdc) [![Go Report Card](https://goreportcard.com/badge/github.com/Trendyol/go-mongo-cdc)](https://goreportcard.com/report/github.com/Trendyol/go-mongo-cdc) [![Build](https://github.com/Trendyol/go-mongo-cdc/actions/workflows/build.yml/badge.svg)](https://github.com/Trendyol/go-mongo-cdc/actions/workflows/build.yml) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-mongo-cdc/badges/coverage.json)](https://github.com/Trendyol/go-mongo-cdc/actions/workflows/build.yml) [![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-mongo-cdc/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-mongo-cdc)

**Go MongoDB CDC** captures and processes real-time changes from MongoDB replica sets and sharded clusters using MongoDB Change Streams and `go.mongodb.org/mongo-driver/v2`.

## Features

* **Real-time Data Capture** - Captures `insert`, `update` (with `UpdateDescription`), `replace`, and `delete` operations using MongoDB Change Streams
* **Scalable Partitioning** - Deterministic `$toHashedIndexKey` partitioning distributes workload cleanly across multiple workers in a consumer group
* **Split-Brain-Free Rebalancing & Failover** - Stops surrendered streams and flushes checkpoints before releasing MongoDB locks, with automatic dead-worker recovery
* **Oplog Rollover Protection** - Automatically clears expired checkpoints and re-bootstraps affected partitions when oplog history is lost
* **Bootstrap Mode** - Full collection snapshot with resumable progress checkpoints and seamless transition into live Change Streams
* **Flexible Checkpointing** - Supports both `auto` (periodic + batch-threshold) and `manual` (`Commit()` / `CommitBootstrap()`) checkpoint modes
* **Observability Built In** - Per-connector Prometheus registry with `/metrics`, `/health`, and `/ready` endpoints, plus structured JSON `log/slog` logging
* **TLS & SRV Support** - Supports `mongodb://` and `mongodb+srv://` URIs, custom `authSource`, and TLS/mTLS configuration
* **YAML & JSON Config** - Strict schema decoding with Go duration support (`"10s"`, `"5m"`) and credential redaction on startup logging

## Installation

```bash
go get github.com/Trendyol/go-mongo-cdc
```

## Quick Start

```go
package main

import (
	"context"
	"log"
	"time"

	cdc "github.com/Trendyol/go-mongo-cdc"
	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/logger"
	"github.com/Trendyol/go-mongo-cdc/mongo/message"
	"github.com/Trendyol/go-mongo-cdc/stream"
)

func main() {
	cfg := config.Config{
		MongoDB: config.MongoDB{
			Connection: config.Connection{
				URI:        "mongodb://localhost:27017/?replicaSet=rs0",
				Database:   "exampleDB",
				Collection: "exampleCollection",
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
			TokenSaveInterval:       10 * time.Second,
			ChangeStreamSaveCount:   500,
			BootstrapSaveCount:      5000,
			BootstrapSaveInterval:   10 * time.Second,
			BootstrapQueryBatchSize: 5000,
		},
		Partition: config.PartitionConfig{
			ConsumerGroup:          "myapp",
			HeartbeatInterval:      10 * time.Second,
			WorkerTimeout:          90 * time.Second,
			RebalanceCheckInterval: 10 * time.Second,
			TotalPartition:         15,
		},
		Logger: config.LoggerConfig{LogLevel: "info"},
	}

	connector, err := cdc.NewConnector(cfg, ProcessChangeEvent)
	if err != nil {
		log.Fatal("failed to create connector:", err)
	}
	defer connector.Close()

	if err := connector.Start(context.Background()); err != nil {
		log.Fatal("connector exited with error:", err)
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
```

## Configuration

### MongoDB Configuration

#### Connection Settings (`mongodb.connection`)

| Variable                                  | Type   | Required | Default | Description                                                     |
|-------------------------------------------|--------|----------|---------|-----------------------------------------------------------------|
| `mongodb.connection.uri`                  | string | yes      |         | MongoDB URI (`mongodb://...`, `mongodb+srv://...`, or `host:port`). SRV URIs preserve DNS SRV/TXT discovery and default TLS behavior. |
| `mongodb.connection.database`             | string | yes      |         | MongoDB database name                                           |
| `mongodb.connection.collection`           | string | yes      |         | MongoDB collection name                                         |
| `mongodb.connection.username`             | string | no       |         | MongoDB username for authentication                             |
| `mongodb.connection.password`             | string | no       |         | MongoDB password for authentication                             |
| `mongodb.connection.authSource`           | string | no       | `admin` | Authentication database (defaults to `admin` when username set) |
| `mongodb.connection.tls.enabled`          | bool   | no       | `false` | Enable TLS (TLS 1.2+)                                           |
| `mongodb.connection.tls.caFile`           | string | no       |         | Path to PEM CA certificate bundle                               |
| `mongodb.connection.tls.certKeyFile`      | string | no       |         | Path to combined client certificate & private key PEM file      |
| `mongodb.connection.tls.insecureSkipVerify` | bool | no       | `false` | Skip TLS server certificate verification                        |

#### Connection Pool Settings (`mongodb.connectionPool`)

| Variable                               | Type   | Required | Default | Description                                       |
|----------------------------------------|--------|----------|---------|---------------------------------------------------|
| `mongodb.connectionPool.maxPoolSize`   | uint64 | no       | `100`   | Maximum number of connections in the pool         |
| `mongodb.connectionPool.minPoolSize`   | uint64 | no       | `5`     | Minimum number of connections to maintain         |
| `mongodb.connectionPool.maxIdleTimeMS` | int64  | no       | `300000`| Maximum time a connection can remain idle (5 min) |

#### Timeout Settings (`mongodb.timeouts`)

| Variable                                    | Type  | Required | Default | Description                                |
|---------------------------------------------|-------|----------|---------|--------------------------------------------|
| `mongodb.timeouts.connectTimeoutMS`         | int64 | no       | `30000` | Connection timeout in milliseconds         |
| `mongodb.timeouts.serverSelectionTimeoutMS` | int64 | no       | `60000` | Server selection timeout in milliseconds   |
| `mongodb.timeouts.pingTimeoutMS`            | int64 | no       | `10000` | Initial primary ping timeout in ms         |

### Metric Configuration (`metric`)

**Note:** Monitoring the MongoDB oplog window is critical for Change Streams. Use MongoDB Exporter or MongoDB's built-in monitoring tools to track oplog size and retention alongside the connector metrics below.

| Variable             | Type   | Required | Default    | Description                                          |
|----------------------|--------|----------|------------|------------------------------------------------------|
| `metric.disabled`    | bool   | no       | `false`    | Disable the HTTP metrics/health/readiness server     |
| `metric.bindAddress` | string | no       | `""`       | Bind address (empty binds all interfaces `0.0.0.0`)  |
| `metric.port`        | int    | no       | `8080`     | HTTP port for `/metrics`, `/health`, and `/ready`    |
| `metric.path`        | string | no       | `/metrics` | HTTP path for Prometheus scrape endpoint             |

### Checkpoint Configuration (`checkpoint`)

| Variable                             | Type          | Required | Default | Description                                                                      |
|--------------------------------------|---------------|----------|---------|----------------------------------------------------------------------------------|
| `checkpoint.type`                    | string        | no       | `auto`  | Checkpoint mode: `auto` (periodic + count) or `manual` (explicit `Commit()` call)|
| `checkpoint.tokenSaveInterval`       | time.Duration | no       | `10s`   | Token save interval (auto mode)                                                  |
| `checkpoint.tokenSaveTimeout`        | time.Duration | no       | `10s`   | Timeout for checkpoint MongoDB writes                                            |
| `checkpoint.changeStreamSaveCount`   | int           | no       | `500`   | Acked events threshold before flushing resume token (auto mode)                  |
| `checkpoint.bootstrapSaveCount`      | int           | no       | `2500`  | Acked bootstrap documents before flushing progress (auto mode)                   |
| `checkpoint.bootstrapSaveInterval`   | time.Duration | no       | `10s`   | Bootstrap checkpoint save interval (auto mode)                                   |
| `checkpoint.bootstrapQueryBatchSize` | int32         | no       | `2500`  | MongoDB cursor batch size during bootstrap                                       |
| `checkpoint.idleHeartbeatInterval`   | time.Duration | no       | `3m`    | Interval to check whether idle partitions need a highwatermark advance           |
| `checkpoint.maxIdleTime`             | time.Duration | no       | `15m`   | Maximum idle time before advancing checkpoint highwatermark                      |

### Partition Configuration (`partition`)

| Variable                           | Type          | Required | Default                 | Description                                                                                                                                                              |
|------------------------------------|---------------|----------|-------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `partition.consumerGroup`          | string        | **yes**  |                         | Unique consumer group name. Internal state collections are suffixed with this group (e.g. `workers_<group>`, `partition_assignments_<group>`).                           |
| `partition.totalPartition`         | int           | no       | `15`                    | Total partition count. Stored on first initialization and immutable afterwards for a given consumer group.                                                               |
| `partition.heartbeatInterval`      | time.Duration | no       | `10s`                   | Worker & partition heartbeat interval                                                                                                                                    |
| `partition.workerTimeout`          | time.Duration | no       | `90s`                   | Duration after which silent workers are evicted (must exceed `heartbeatInterval`)                                                                                        |
| `partition.rebalanceCheckInterval` | time.Duration | no       | `10s`                   | Interval for detecting worker topology changes and rebalancing partitions                                                                                                |
| `partition.startupDelay`           | time.Duration | no       | `0s`                    | Optional delay before initial partition acquisition during rolling deploys                                                                                               |
| `partition.workersCollection`      | string        | no       | `workers`               | Base collection name for worker heartbeats                                                                                                                               |
| `partition.partitionsCollection`   | string        | no       | `partition_assignments` | Base collection name for partition ownership locks                                                                                                                       |

### Logger & Shutdown Configuration

| Variable                  | Type          | Required | Default | Description                                                               |
|---------------------------|---------------|----------|---------|---------------------------------------------------------------------------|
| `logger.logLevel`         | string        | no       | `info`  | Structured JSON log level: `trace`, `debug`, `info`, `warn`, `error`      |
| `gracefulShutdownTimeout` | time.Duration | no       | `10s`   | Maximum time to wait for in-flight listener calls to complete on shutdown |

### YAML Configuration Example

```yaml
mongodb:
  connection:
    uri: "mongodb://localhost:27017/?replicaSet=rs0"
    database: exampleDB
    collection: exampleCollection
    authSource: admin
  connectionPool:
    maxPoolSize: 100
    minPoolSize: 5
    maxIdleTimeMS: 300000
  timeouts:
    connectTimeoutMS: 30000
    serverSelectionTimeoutMS: 60000
    pingTimeoutMS: 10000

metric:
  port: 8080
  path: /metrics

checkpoint:
  type: auto
  bootstrapSaveCount: 5000
  bootstrapQueryBatchSize: 5000
  bootstrapSaveInterval: 10s
  tokenSaveInterval: 10s
  changeStreamSaveCount: 500

partition:
  consumerGroup: "myapp"
  heartbeatInterval: 10s
  workerTimeout: 90s
  rebalanceCheckInterval: 10s
  totalPartition: 15
  workersCollection: "workers"
  partitionsCollection: "partition_assignments"

logger:
  logLevel: "info"

gracefulShutdownTimeout: 10s
```

## Exposed Metrics

All metrics include constant `database` and `collection` labels.

| Metric Name                                       | Type    | Description                                                     | Extra Labels          |
|---------------------------------------------------|---------|-----------------------------------------------------------------|-----------------------|
| `go_mongo_cdc_insert_total`                       | Counter | Total number of INSERT operations processed                     |                       |
| `go_mongo_cdc_update_total`                       | Counter | Total number of UPDATE operations processed                     |                       |
| `go_mongo_cdc_delete_total`                       | Counter | Total number of DELETE operations processed                     |                       |
| `go_mongo_cdc_replace_total`                      | Counter | Total number of REPLACE operations processed                    |                       |
| `go_mongo_cdc_cdc_latency_seconds`                | Gauge   | Current CDC event latency in seconds                            |                       |
| `go_mongo_cdc_checkpoint_save_total`              | Counter | Total number of successful checkpoint saves                     |                       |
| `go_mongo_cdc_checkpoint_save_error_total`        | Counter | Total number of checkpoint save errors                          |                       |
| `go_mongo_cdc_checkpoint_save_latency_seconds`    | Gauge   | Latest checkpoint save latency in seconds                       |                       |
| `go_mongo_cdc_bootstrap_document_total`           | Counter | Total number of documents processed during bootstrap            |                       |
| `go_mongo_cdc_bootstrap_active`                   | Gauge   | Bootstrap active status (`1` = active, `0` = inactive)          |                       |
| `go_mongo_cdc_active_partitions`                  | Gauge   | Number of currently active partitions assigned to this worker   |                       |
| `go_mongo_cdc_partition_acquire_total`            | Counter | Total number of partition acquisitions                          |                       |
| `go_mongo_cdc_partition_release_total`            | Counter | Total number of partition releases                              |                       |
| `go_mongo_cdc_resume_token_expired_total`         | Counter | Total number of expired resume token recoveries                 |                       |
| `go_mongo_cdc_change_stream_error_total`          | Counter | Total number of change stream errors                            |                       |
| `go_mongo_cdc_change_stream_restart_total`        | Counter | Total number of change stream restarts                          |                       |
| `go_mongo_cdc_last_event_time_seconds`            | Gauge   | Unix timestamp of the last processed event                      |                       |
| `go_mongo_cdc_event_lag_seconds`                  | Gauge   | Duration in seconds since the last event was processed          |                       |
| `go_mongo_cdc_listener_latency_seconds`           | Gauge   | Latest listener callback execution latency in seconds           |                       |
| `go_mongo_cdc_time_since_last_checkpoint_seconds` | Gauge   | Seconds since last checkpoint was saved (`-1` if none saved yet)|                       |
| `go_mongo_cdc_listener_error_total`               | Counter | Total number of listener callback errors                        |                       |
| `go_mongo_cdc_partition_rebalance_total`          | Counter | Total number of partition rebalance operations                  |                       |
| `go_mongo_cdc_build_info`                         | Gauge   | Build information                                               | `version`, `go_version` |

## Development & Testing

```bash
# Format, vet, lint, and run race-enabled unit tests
make all

# Run only race-enabled unit tests with coverage
make coverage

# Run live MongoDB replica set integration tests via Docker (default MongoDB 8.0)
make test-integration
MONGO_VERSION=7.0 make test-integration

# Run Kubernetes E2E pod lifecycle tests via kind (scale up/down, restart, crash, rolling update, blue/green)
make test-k8s-e2e
MONGO_VERSION=7.0 make test-k8s-e2e
```

## Examples

- [Simple Example](example/simple/main.go)
- [Grafana Dashboard Example](example/grafana/main.go)

## Contributing

Go MongoDB CDC is always open for direct contributions. Please check our [Contribution Guidelines](./CONTRIBUTING.md).

## License

Released under the [MIT License](LICENSE).
