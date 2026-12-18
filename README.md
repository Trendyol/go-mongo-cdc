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

## Benchmarks

**50,000** BSON docs (`1,055 B` avg, `50.3 MiB` total), MongoDB `8.0` single-node replica set, Ryzen 9 7945HX 16 vCPU, `Go 1.27.5`, non-`-race`. All rows are 5-run medians comparing unmodified `main` (`8ae3cde`, `mongo-driver v1.17.4`) against this release (`mongo-driver/v2 v2.11.0`). **Active Time** measures from `BeforePartitionStart` to the 50,000th acked event (excluding `main`'s hardcoded 30s startup sleep); **Cold-Start** measures end-to-end from `connector.Start()`.

### Bootstrap Snapshot (`50,000` docs)

| Configuration (`partitions` / `batch` / `cp`) | Active Time | Cold-Start | Throughput | Speedup vs. `main` (`8ae3cde`) | Peak Heap | Total Alloc |
|:---|:---:|:---:|:---:|:---:|:---:|:---:|
| Unmodified `main` (`p=15` / `2500` / `auto`) | 0.871s | 30.973s | 57,415 /s | 1.00× | 80.7 MiB | 252.5 MiB |
| Unmodified `main` (`p=1` / `2500` / `auto`) | 0.821s | 30.877s | 60,940 /s | 1.06× | 12.5 MiB | 247.3 MiB |
| Unmodified `main` (`p=4` / `2500` / `auto`) | 0.435s | 30.547s | 115,017 /s | 2.00× | 30.1 MiB | 248.2 MiB |
| **Default (`p=15` / `2500` / `auto`)** | **0.793s** | **0.863s** | **63,056 /s** | **1.10× (35.9× cold)** | **73.2 MiB** | **177.9 MiB** |
| Single-partition (`p=1` / `2500` / `auto`) | 0.490s | 0.526s | 101,988 /s | **1.78×** (`1.67×` vs. `main p=1`) | **11.7 MiB** | **176.1 MiB** |
| **Tuned (`p=4` / `5000` / `auto`)** | **0.399s** | **0.425s** | **125,183 /s** | **2.18× (72.9× cold)** | **65.0 MiB** | **176.3 MiB** |

### Change Stream Replay (`50,000` oplog events)

| Configuration (`partitions` / `saveCount` / `cp`) | Active Time | Cold-Start | Throughput | Speedup vs. `main` (`8ae3cde`) | Peak Heap | Total Alloc |
|:---|:---:|:---:|:---:|:---:|:---:|:---:|
| Unmodified `main` (`p=15` / `500` / `auto`) | 2.803s | 32.918s | 17,839 /s | 1.00× | 131.8 MiB | 326.3 MiB |
| Unmodified `main` (`p=1` / `500` / `auto`) | 2.059s | 32.092s | 24,283 /s | 1.36× | 64.1 MiB | 323.2 MiB |
| Unmodified `main` (`p=4` / `500` / `auto`) | 1.213s | 31.257s | 41,237 /s | 2.31× | 129.2 MiB | 324.1 MiB |
| **Default (`p=15` / `500` / `auto`)** | **2.922s** | **2.987s** | **17,112 /s** | **0.96× (11.0× cold)** | **120.6 MiB** | **228.3 MiB** |
| Single-partition (`p=1` / `500` / `auto`) | 1.506s | 1.522s | 33,197 /s | **1.86×** (`1.37×` vs. `main p=1`) | **63.7 MiB** | **228.4 MiB** |
| Single-partition (`p=1` / `manual`) | 1.129s | 1.148s | 44,295 /s | **2.48×** (`1.82×` vs. `main p=1`) | **62.8 MiB** | **227.4 MiB** |
| **Tuned (`p=4` / `500` / `auto`)** | **1.072s** | **1.152s** | **46,647 /s** | **2.61× (`1.13×` vs. `main p=4`)** | **127.6 MiB** | **228.6 MiB** |

> Direct zero-reflection `bson.Raw` decoding eliminates `mongo-driver/v2`'s per-document 4 KiB `bufio.Reader` and reflection overhead, cutting total heap allocations by **~30%** across every configuration (`176–178 MiB` vs. `247–253 MiB` on bootstrap; `227–229 MiB` vs. `323–326 MiB` on Change Streams) and accelerating in-process BSON event decoding **3.0–3.2×** (`277–287 MB/s`, `45–49 allocs/op` via `make bench`). Replacing `main`'s hardcoded 30s startup sleep with configurable `startupDelay` (default `0s`) reduces cold-start completion time by **11–73×**, while the `$expr`-free `totalPartition: 1` fast path speeds up single-partition bootstrap by **1.67×** (`101,988 /s`, `11.7 MiB` peak heap) and Change Streams by **1.37×** (`33,197 /s`). On a single worker, sizing `totalPartition` to match worker concurrency (`p=4`) avoids 15 redundant MongoDB `$expr` scans, reaching **125,183 /s** on bootstrap (**2.18×**) and **46,647 /s** on Change Streams (**2.61×**).

<details>
<summary>Additional tuning matrix &amp; in-process microbenchmarks</summary>

| Workload &amp; Configuration | Active Time | Cold-Start | Throughput | Peak Heap | Total Alloc |
|:---|:---:|:---:|:---:|:---:|:---:|
| Bootstrap (`p=8` / `2500` / `auto`) | 0.489s | 0.534s | 102,213 /s | 45.3 MiB | 176.8 MiB |
| Bootstrap (`p=4` / `2500` / `auto`) | 0.442s | 0.472s | 113,186 /s | 30.3 MiB | 176.4 MiB |
| Bootstrap (`p=1` / `5000` / `auto`) | 0.493s | 0.512s | 101,420 /s | 21.4 MiB | 176.1 MiB |
| Change Stream (`p=8` / `500` / `auto`) | 1.647s | 1.684s | 30,354 /s | 121.3 MiB | 227.6 MiB |
| Change Stream (`p=4` / `2500` / `auto`) | 1.072s | 1.105s | 46,630 /s | 127.2 MiB | 227.8 MiB |
| Change Stream (`p=1` / `2500` / `auto`) | 1.302s | 1.333s | 38,417 /s | 63.5 MiB | 227.7 MiB |

In-process stream hot-path microbenchmarks (`go test -run=^$ -bench=. -benchmem -count=5 ./stream`, 5-run medians):

| Benchmark | ns/op | MB/s | B/op | allocs/op |
|:---|---:|---:|---:|---:|
| `BenchmarkProcessChangeEvent_AutoAck` | 605.9 | — | 292 | 4 |
| `BenchmarkProcessChangeEvent_ManualAck` | 598.7 | — | 292 | 4 |
| `BenchmarkProcessBootstrapEvent_AutoAck` | 538.2 | — | 228 | 3 |
| `BenchmarkConsumeChangeStreamEvents_BSONDecode` | 4,124 | 277.4 | 2,736 | 49 |
| `BenchmarkBootstrapDocumentDispatch_BSONDecode` | 3,482 | 286.9 | 2,536 | 45 |

</details>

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

# Run in-process stream microbenchmarks
make bench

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
