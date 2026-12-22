# Go MongoDB CDC [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-mongo-cdc.svg)](https://pkg.go.dev/github.com/Trendyol/go-mongo-cdc) [![Go Report Card](https://goreportcard.com/badge/github.com/Trendyol/go-mongo-cdc)](https://goreportcard.com/report/github.com/Trendyol/go-mongo-cdc) [![Build](https://github.com/Trendyol/go-mongo-cdc/actions/workflows/build.yml/badge.svg)](https://github.com/Trendyol/go-mongo-cdc/actions/workflows/build.yml) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-mongo-cdc/badges/coverage.json)](https://github.com/Trendyol/go-mongo-cdc/actions/workflows/build.yml) [![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-mongo-cdc/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-mongo-cdc)

**Go MongoDB CDC** captures and processes real-time changes from MongoDB replica sets and sharded clusters using MongoDB Change Streams and `go.mongodb.org/mongo-driver/v2`.

## Features

* **Real-time Data Capture** - Captures `insert`, `update` (with `UpdateDescription`), `replace`, and `delete` operations using MongoDB Change Streams with configurable `fullDocument` mode (`updateLookup`, `default`, `whenAvailable`, `required`) and `readPreference`
* **Scalable Partitioning & 1× Range Bootstrap** - Samples `_id` quantile boundaries to scan each document once across parallel workers during initial snapshot (with optional concurrency cap and batch pacing), then transitions seamlessly to `$toHashedIndexKey`-partitioned Change Streams
* **Split-Brain-Free Rebalancing & Failover** - Stops surrendered streams and flushes checkpoints before releasing MongoDB locks, with automatic dead-worker recovery
* **Oplog Rollover Protection** - Automatically clears expired checkpoints and re-bootstraps affected partitions when oplog history is lost
* **Bootstrap Mode** - Full collection snapshot with resumable progress checkpoints and seamless transition into live Change Streams
* **Flexible Checkpointing** - Supports both `auto` (periodic + batch-threshold) and `manual` (`Commit()` / `CommitBootstrap()`) checkpoint modes
* **Observability Built In** - Per-connector Prometheus registry with `/metrics`, `/health`, and `/ready` endpoints, plus structured JSON `log/slog` logging
* **TLS & SRV Support** - Supports `mongodb://` and `mongodb+srv://` URIs, custom `authSource`, and TLS/mTLS configuration
* **YAML & JSON Config** - Strict schema decoding with Go duration support (`"10s"`, `"5m"`) and credential redaction on startup logging

## Benchmarks (vs. Debezium)

All benchmarks compare **`go-mongo-cdc`** (`Go 1.27.5`, `mongo-driver/v2 v2.11.0`, `auto` MongoDB checkpointing) against **Debezium `3.8.0.Final`** (`debezium-embedded` + `debezium-connector-mongodb` on `OpenJDK 25`, `Connect` record format, `FileOffsetBackingStore` with `10s` flush, `snapshot.fetch.size=2500`, `max.batch.size=2500`, `max.queue.size=8192`, `slf4j-nop` — no Kafka broker or JSON serialization overhead).

**Environment:** MongoDB `8.0` replica set (Docker), Ryzen 9 7945HX (16 vCPU), ~`1 KiB` documents (`50.3 MiB` per 50,000 docs), 5-run medians in fresh OS processes. **Active Time** measures from the 1st delivered event to the final event; **Cold-Start** measures end-to-end from connector start to the final event; **Peak RSS** is OS `VmHWM`; **MongoDB CPU** is measured via MongoDB container cgroup `cpu.stat`.

### Initial Snapshot (`50,000` docs)

| Connector &amp; Configuration | Active Time | Cold-Start | Throughput (Active) | Speedup vs. Debezium | Peak RSS | MongoDB CPU | Docs Examined |
|:---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| Debezium `3.8.0.Final` (Embedded, 1 thread) | 1.858s | 4.176s | 26,911 /s | 1.0× | 543.9 MiB | 181 ms | 50,000 |
| **`go-mongo-cdc` (`p=1`, `range`, `batch=2500`)** | **0.435s** | **0.561s** | **114,850 /s** | **4.3×** (`7.4×` cold) | **29.5 MiB** (`18.4×` less) | 200 ms | 50,027 |
| **`go-mongo-cdc` (`p=4`, `range`, `batch=2500`)** | **0.241s** | **0.409s** | **207,502 /s** | **7.7×** (`10.2×` cold) | **53.2 MiB** (`10.2×` less) | 272 ms | 50,044 |
| **`go-mongo-cdc` (`p=15`, `range`, `batch=2500`)** | **0.080s** | **0.279s** | **623,807 /s** | **23.2×** (`15.0×` cold) | **106.3 MiB** (`5.1×` less) | 660 ms | 50,135 |

### Change Stream Replay (`50,000` inserts)

| Connector &amp; Configuration | Active Time | Cold-Start | Throughput (Active) | Speedup vs. Debezium | Peak RSS | MongoDB CPU |
|:---|:---:|:---:|:---:|:---:|:---:|:---:|
| Debezium `3.8.0.Final` (Embedded, 1 stream) | 3.311s | 4.566s | 15,103 /s | 1.0× | 688.9 MiB | 1,197 ms |
| **`go-mongo-cdc` (`p=1`, `auto` checkpoint)** | **1.383s** | **1.476s** | **36,148 /s** | **2.4×** (`3.1×` cold) | **94.0 MiB** (`7.3×` less) | **1,003 ms** |
| **`go-mongo-cdc` (`p=4`, `auto` checkpoint)** | **1.048s** | **1.191s** | **47,729 /s** | **3.2×** (`3.8×` cold) | **152.2 MiB** (`4.5×` less) | 3,629 ms |
| **`go-mongo-cdc` (`p=15`, `auto` checkpoint)** | **2.595s** | **2.815s** | **19,269 /s** | **1.3×** (`1.6×` cold) | **142.6 MiB** (`4.8×` less) | 28,114 ms |

### Change Stream Replay (`10,000` updates on `1,000` docs)

| Connector &amp; Configuration | Capture Mode | Active Time | Cold-Start | Throughput (Active) | Speedup vs. Debezium | Peak RSS | MongoDB CPU |
|:---|:---|:---:|:---:|:---:|:---:|:---:|:---:|
| Debezium `3.8.0.Final` | `change_streams_update_full` | 1.493s | 2.725s | 6,699 /s | 1.0× | 485.7 MiB | 702 ms |
| **`go-mongo-cdc` (`p=1`)** | `updateLookup` | **0.615s** | **0.724s** | **16,248 /s** | **2.4×** (`3.8×` cold) | **47.5 MiB** (`10.2×` less) | **602 ms** |
| **`go-mongo-cdc` (`p=4`)** | `updateLookup` | **0.453s** | **0.616s** | **22,073 /s** | **3.3×** (`4.4×` cold) | **47.3 MiB** (`10.3×` less) | 1,877 ms |
| Debezium `3.8.0.Final` | `change_streams` (delta) | 0.801s | 2.038s | 12,486 /s | 1.0× (delta) | 328.4 MiB | 325 ms |
| **`go-mongo-cdc` (`p=1`)** | `default` (delta) | **0.264s** | **0.364s** | **37,833 /s** | **3.0×** (`5.6×` cold) | **28.4 MiB** (`11.6×` less) | 371 ms |
| **`go-mongo-cdc` (`p=4`)** | `default` (delta) | **0.432s** | **0.583s** | **23,143 /s** | **1.9×** (`3.5×` cold) | **28.0 MiB** (`11.7×` less) | 1,853 ms |

> **Key takeaways:**
> - **1-to-1 (`p=1`) vs. Debezium:** `go-mongo-cdc` delivers **2.4–4.3×** higher active throughput (**3.1–7.4×** faster cold-start), **7–18×** lower peak RSS memory (`28–94 MiB` vs. `328–689 MiB`), and comparable or lower MongoDB server CPU.
> - **Parallel `range` snapshots:** Unlike Debezium's single-threaded per-collection snapshot, `go-mongo-cdc`'s default `bootstrap.strategy: range` splits a single collection across `N` workers with a **`1×` collection scan** (`~50k` docs examined at `p=15` vs. `750k` under legacy `hash`), scaling snapshot throughput up to **23×** faster than Debezium.
> - **Tuning MongoDB CPU in stream mode:** Each partition runs its own Change Stream cursor, so size `partition.totalPartition` to match actual consumer concurrency (e.g., `1–4` instead of `15` for modest throughput), use `changeStream.fullDocument: default` when deltas suffice (cutting MongoDB CPU ~40–50% on update-heavy workloads), and set `mongodb.connection.readPreference: secondaryPreferred` to offload snapshot and Change Stream CPU off the primary.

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
| `mongodb.connection.readPreference`       | string | no       | `primary` | Read preference for bootstrap scans and Change Streams (`primary`, `primaryPreferred`, `secondary`, `secondaryPreferred`, `nearest`). Honors URI `readPreference` when unset; internal lock/checkpoint collections remain pinned to `primary`. Non-primary bootstrap reads use `readConcern: majority` with causal `afterClusterTime` sessions to prevent secondary-lag skips. |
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

### Bootstrap Configuration (`bootstrap`)

| Variable                   | Type          | Required | Default | Description                                                                                                                                                              |
|----------------------------|---------------|----------|---------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `bootstrap.strategy`       | string        | no       | `range` | Initial snapshot partitioning strategy: `range` (samples `_id` boundaries for a `1×` bounded index scan across partitions) or `hash` (`$expr` `$toHashedIndexKey` modulo scan). Single-partition oplog-loss recoveries always use `hash`. |
| `bootstrap.batchDelay`     | time.Duration | no       | `0s`    | Optional pause between bootstrap batches (`bootstrapQueryBatchSize` docs) per partition to throttle MongoDB read/CPU impact                                               |
| `bootstrap.maxConcurrency` | int           | no       | `0`     | Maximum number of partitions bootstrapping concurrently per worker (`0` = unlimited)                                                                                     |
| `bootstrap.sampleSize`     | int           | no       | `0`     | `$sample` size used to estimate `_id` range split points (`0` = auto: `max(totalPartition * 32, 256)`)                                                                    |

### Change Stream Configuration (`changeStream`)

| Variable                    | Type          | Required | Default        | Description                                                                                                                                      |
|-----------------------------|---------------|----------|----------------|--------------------------------------------------------------------------------------------------------------------------------------------------|
| `changeStream.fullDocument` | string        | no       | `updateLookup` | Change Stream `fullDocument` option: `updateLookup` (point lookup on updates), `default` (delta-only updates, no lookup), `whenAvailable`, or `required` (MongoDB 6.0+ post-images) |
| `changeStream.maxAwaitTime` | time.Duration | no       | `5s`           | Maximum server wait time for idle Change Stream `getMore` calls (clamped to `checkpoint.idleHeartbeatInterval`)                                   |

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
    readPreference: secondaryPreferred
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

bootstrap:
  strategy: range
  batchDelay: 0s
  maxConcurrency: 0

changeStream:
  fullDocument: updateLookup
  maxAwaitTime: 5s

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
