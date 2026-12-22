# Go MongoDB CDC [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-mongo-cdc.svg)](https://pkg.go.dev/github.com/Trendyol/go-mongo-cdc) [![Go Report Card](https://goreportcard.com/badge/github.com/Trendyol/go-mongo-cdc)](https://goreportcard.com/report/github.com/Trendyol/go-mongo-cdc) [![Build](https://github.com/Trendyol/go-mongo-cdc/actions/workflows/build.yml/badge.svg)](https://github.com/Trendyol/go-mongo-cdc/actions/workflows/build.yml) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-mongo-cdc/badges/coverage.json)](https://github.com/Trendyol/go-mongo-cdc/actions/workflows/build.yml) [![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-mongo-cdc/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-mongo-cdc)

**Go MongoDB CDC** captures and processes real-time changes from MongoDB replica sets and sharded clusters using MongoDB Change Streams and `go.mongodb.org/mongo-driver/v2`.

## Features

* **Real-time Data Capture** - Captures `insert`, `update` (with `UpdateDescription`), `replace`, and `delete` operations using MongoDB Change Streams with configurable `fullDocument` mode (`updateLookup`, `default`, `whenAvailable`, `required`) and `readPreference`
* **Dynamic Horizontal Scaling (1 Stream per Pod)** - Scales Change Streams automatically (`1 ↔ N` pods) with zero fixed partition limits using MongoDB-backed membership, deterministic topology epochs, two-phase release barriers, and global `clusterTime` handoff checkpoints (zero `$expr` overhead when running a single pod)
* **1× Chunked Range Bootstrap** - Samples `_id` quantile boundaries into a shared chunk queue scanned collaboratively across workers (`1×` total collection scan, resumable per chunk, optional concurrency cap and batch pacing)
* **Split-Brain-Free Rebalancing & Failover** - Proactive heartbeat fencing, dead-worker pruning, and two-phase release-before-acquire barriers prevent duplicate ownership across scale-up, scale-down, crashes, rolling updates, and blue/green deployments
* **Oplog Rollover Protection** - Automatically clears expired checkpoints and re-bootstraps affected partitions when oplog history is lost
* **Bootstrap Mode** - Full collection snapshot with resumable progress checkpoints and seamless transition into live Change Streams
* **Flexible Checkpointing** - Supports both `auto` (periodic + batch-threshold) and `manual` (`Commit()` / `CommitBootstrap()`) checkpoint modes
* **Observability Built In** - Per-connector Prometheus registry with `/metrics`, `/health`, and `/ready` endpoints, plus structured JSON `log/slog` logging
* **TLS & SRV Support** - Supports `mongodb://` and `mongodb+srv://` URIs, custom `authSource`, and TLS/mTLS configuration
* **YAML & JSON Config** - Strict schema decoding with Go duration support (`"10s"`, `"5m"`) and credential redaction on startup logging

## Benchmarks (vs. Debezium)

All benchmarks compare **`go-mongo-cdc`** (`Go 1.27.5`, `mongo-driver/v2 v2.11.0`, dynamic 1-stream-per-pod membership, `auto` MongoDB checkpointing) against **Debezium `3.8.0.Final`** (`debezium-embedded` + `debezium-connector-mongodb` on `OpenJDK 25`, `Connect` record format, `FileOffsetBackingStore` with `10s` flush, `snapshot.fetch.size=2500`, `max.batch.size=2500`, `max.queue.size=8192`, `slf4j-nop` — no Kafka broker or JSON serialization overhead).

**Environment:** MongoDB `8.0.40` replica set (Docker), Ryzen 9 7945HX (16 vCPU), ~`1 KiB` documents (`50.3 MiB` per 50,000 docs), 5-run medians in fresh OS processes (`4 pods` runs 4 separate OS processes in the same consumer group; Change Stream 4-pod runs use `startupDelay: 250ms`, included in Cold-Start). **Active Time** measures from the 1st delivered event to the final event; **Cold-Start** measures end-to-end from process launch to the final event; **Peak RSS** is OS `VmHWM` (sum across pods for multi-pod runs); **MongoDB CPU** is measured via MongoDB container cgroup `cpu.stat`.

### Initial Snapshot (`50,000` docs, `batch=2500`)

| Connector &amp; Configuration | Active Time | Cold-Start | Throughput (Active) | Speedup vs. Debezium | Peak RSS | MongoDB CPU | Docs Examined |
|:---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| Debezium `3.8.0.Final` (Embedded, 1 thread) | 1.856s | 4.044s | 26,947 /s | 1.0× | 532.0 MiB | 175 ms | 50,000 |
| **`go-mongo-cdc` (`1` pod, `chunks=1`, `maxConcurrency=1`)** | **0.379s** | **0.440s** | **132,021 /s** | **4.9×** (`9.2×` cold) | **29.0 MiB** (`18.3×` less) | 180 ms | 50,024 |
| **`go-mongo-cdc` (`1` pod, default `chunks=16`, `maxConcurrency=4`)** | **0.153s** | **0.344s** | **326,832 /s** | **12.1×** (`11.8×` cold) | **40.6 MiB** (`13.1×` less) | 255 ms | 50,409 |
| **`go-mongo-cdc` (`1` pod, `chunks=16`, `maxConcurrency=16`)** | **0.090s** | **0.210s** | **558,061 /s** | **20.7×** (`19.3×` cold) | **105.2 MiB** (`5.1×` less) | 669 ms | 50,827 |
| **`go-mongo-cdc` (`4` pods, default `chunks=16`, `maxConcurrency=4`/pod)** | **0.078s** | **0.273s** | **637,848 /s** | **23.7×** (`14.8×` cold) | **156.5 MiB** (`40.6 MiB`/pod; `3.4×` less) | 673 ms | 50,881 |

### Change Stream Replay (`50,000` inserts)

| Connector &amp; Configuration | Active Time | Cold-Start | Throughput (Active) | Speedup vs. Debezium | Peak RSS | MongoDB CPU |
|:---|:---:|:---:|:---:|:---:|:---:|:---:|
| Debezium `3.8.0.Final` (Embedded, 1 stream) | 3.252s | 4.483s | 15,377 /s | 1.0× | 549.5 MiB | 1,199 ms |
| **`go-mongo-cdc` (`1` pod, 1 stream, zero `$expr`)** | **1.290s** | **1.343s** | **38,769 /s** | **2.5×** (`3.3×` cold) | **94.4 MiB** (`5.8×` less) | **949 ms** |
| **`go-mongo-cdc` (`4` pods, 4 dynamic streams)** | **1.100s** | **1.474s** | **45,440 /s** | **3.0×** (`3.0×` cold) | **206.8 MiB** (`52.1 MiB`/pod; `2.7×` less) | 3,686 ms |

### Change Stream Replay (`10,000` updates on `1,000` docs)

| Connector &amp; Configuration | Capture Mode | Active Time | Cold-Start | Throughput (Active) | Speedup vs. Debezium | Peak RSS | MongoDB CPU |
|:---|:---|:---:|:---:|:---:|:---:|:---:|:---:|
| Debezium `3.8.0.Final` | `change_streams_update_full` | 1.394s | 2.575s | 7,176 /s | 1.0× | 411.6 MiB | 673 ms |
| **`go-mongo-cdc` (`1` pod)** | `updateLookup` | **0.587s** | **0.634s** | **17,040 /s** | **2.4×** (`4.1×` cold) | **47.2 MiB** (`8.7×` less) | **572 ms** |
| **`go-mongo-cdc` (`4` pods)** | `updateLookup` | **0.549s** | **0.951s** | **18,221 /s** | **2.5×** (`2.7×` cold) | **104.7 MiB** (`26.6 MiB`/pod; `3.9×` less) | 1,805 ms |
| Debezium `3.8.0.Final` | `change_streams` (delta) | 0.826s | 2.013s | 12,102 /s | 1.0× (delta) | 314.9 MiB | 318 ms |
| **`go-mongo-cdc` (`1` pod)** | `default` (delta) | **0.264s** | **0.327s** | **37,871 /s** | **3.1×** (`6.2×` cold) | **28.2 MiB** (`11.2×` less) | 336 ms |
| **`go-mongo-cdc` (`4` pods)** | `default` (delta) | **0.475s** | **0.876s** | **21,063 /s** | **1.7×** (`2.3×` cold) | **82.9 MiB** (`20.9 MiB`/pod; `3.8×` less) | 1,523 ms |

> **Key takeaways:**
> - **1-to-1 (`1` pod) vs. Debezium:** Out of the box, `go-mongo-cdc` delivers **2.4–12.1×** higher active throughput (**3.3–11.8×** faster cold-start), **5.8–13.1×** lower peak RSS memory (`28–94 MiB` vs. `315–550 MiB`), and **15–21% lower MongoDB server CPU** on `updateLookup` and insert Change Streams. Even restricted to a single snapshot cursor (`chunks=1`, `maxConcurrency=1`), it is **4.9×** faster than Debezium at **18.3×** lower memory.
> - **Collaborative `1×` chunked range snapshots:** Unlike Debezium's single-threaded per-collection snapshot, `go-mongo-cdc`'s default chunked `_id`-range bootstrap (`chunks: 16`, `maxConcurrency: 4`) hits **326.8k docs/s** on 1 pod (**12.1×** Debezium) and scales collaboratively across 4 pods to **637.8k docs/s** (**23.7×** Debezium, `40.6 MiB`/pod) while keeping a **`1×` collection scan** (`~50k` docs examined).
> - **Minimal MongoDB CPU in stream mode:** Dynamic 1-stream-per-pod membership opens only **1 Change Stream per running pod** (zero `$expr` overhead at 1 pod; scales automatically as pods scale for downstream-bound workloads). Pair with `changeStream.fullDocument: default` when deltas suffice (~41% lower MongoDB CPU on updates) and `mongodb.connection.readPreference: secondaryPreferred` to offload snapshot and Change Stream CPU off the primary.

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
			RebalanceCheckInterval: 2 * time.Second,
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

| Variable                   | Type          | Required | Default | Description                                                                                                                |
|----------------------------|---------------|----------|---------|----------------------------------------------------------------------------------------------------------------------------|
| `bootstrap.chunks`         | int           | no       | `16`    | Number of `_id`-range chunks to split the initial collection snapshot into (`1×` total collection scan across workers)     |
| `bootstrap.maxConcurrency` | int           | no       | `4`     | Maximum number of bootstrap chunks scanned concurrently per worker pod                                                     |
| `bootstrap.batchDelay`     | time.Duration | no       | `0s`    | Optional pause between bootstrap batches (`bootstrapQueryBatchSize` docs) per chunk to throttle MongoDB read/CPU impact    |
| `bootstrap.sampleSize`     | int           | no       | `0`     | `$sample` size used to estimate `_id` range split points (`0` = auto: `max(chunks * 32, 256)`)                             |

### Change Stream Configuration (`changeStream`)

| Variable                    | Type          | Required | Default        | Description                                                                                                                                      |
|-----------------------------|---------------|----------|----------------|--------------------------------------------------------------------------------------------------------------------------------------------------|
| `changeStream.fullDocument` | string        | no       | `updateLookup` | Change Stream `fullDocument` option: `updateLookup` (point lookup on updates), `default` (delta-only updates, no lookup), `whenAvailable`, or `required` (MongoDB 6.0+ post-images) |
| `changeStream.maxAwaitTime` | time.Duration | no       | `5s`           | Maximum server wait time for idle Change Stream `getMore` calls (clamped to `checkpoint.idleHeartbeatInterval`)                                   |

### Partition &amp; Membership Configuration (`partition`)

Each active worker pod dynamically owns **1 Change Stream slot** (`0 .. totalMembers-1`), scaling automatically as pods join or leave via two-phase release barriers and global `clusterTime` checkpoint handoff.

| Variable                           | Type          | Required | Default   | Description                                                                                                                |
|------------------------------------|---------------|----------|-----------|----------------------------------------------------------------------------------------------------------------------------|
| `partition.consumerGroup`          | string        | **yes**  |           | Unique consumer group name. Internal state collections are suffixed with this group (e.g. `workers_<group>`).              |
| `partition.heartbeatInterval`      | time.Duration | no       | `10s`     | Worker heartbeat interval                                                                                                  |
| `partition.workerTimeout`          | time.Duration | no       | `90s`     | Duration after which silent workers are pruned and proactively fenced (must exceed `heartbeatInterval`)                    |
| `partition.rebalanceCheckInterval` | time.Duration | no       | `2s`      | Interval for detecting membership topology changes and triggering two-phase rebalances                                     |
| `partition.rebalanceDelay`         | time.Duration | no       | `0s`      | Optional safety grace delay after a peer departure before opening new-epoch streams                                        |
| `partition.startupDelay`           | time.Duration | no       | `0s`      | Optional delay before starting during rolling deploys                                                                      |
| `partition.workersCollection`      | string        | no       | `workers` | Base collection name for active worker membership and release-barrier coordination                                         |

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
  chunks: 16
  maxConcurrency: 4
  batchDelay: 0s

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
  rebalanceCheckInterval: 2s
  rebalanceDelay: 0s
  workersCollection: "workers"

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
