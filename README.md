# QuorumLens

A strictly **read-only**, multi-cluster Apache Kafka observability and waste-optimization web UI built with **Kotlin + http4k** and the official Apache Kafka `AdminClient`.

## Capabilities

- **Multi-Cluster Fleet Overview** — Compare health, KRaft quorum status, URP/offline counts, AZ spread violations, hot brokers, and reclaimable storage spend across all clusters in one view.
- **KRaft Metadata Quorum Visibility** — Uses `AdminClient.describeMetadataQuorum()` to visualize controller leader, epoch, high watermark, voters, observers, and replication lag (with graceful fallback for legacy ZooKeeper clusters).
- **URP, Offline & ISR Auditing** — Highlights under-replicated partitions, offline partitions, and preferred leader imbalances with `kafka-topics.sh` / `kafka-leader-election.sh` diagnostics.
- **Availability Zone (`broker.rack`) Spread Audits** — Detects topics and partitions whose replicas do not span all cluster AZs and generates valid, rack-diverse `kafka-reassign-partitions.json` plans.
- **Broker Disk Skew & Hot-Broker Analysis** — Queries `AdminClient.describeLogDirs()` for exact per-broker, per-log-dir, and per-partition byte footprints, flags skewed/hot brokers, and generates AZ-safe disk rebalance plans.
- **Unused Topics & Waste Reduction** — Inspects consumer groups, committed offsets, earliest/latest partition offsets, and topic configs to identify unused/idle/empty topics, excessive `retention.ms`, uncompressed high-volume topics, and over-partitioned topics—complete with storage cost estimates and copyable CLI commands.

---

## 1. Zero-Install Preview (Works Immediately on Any OS)

Want to explore the full interactive UI without installing Java, Gradle, or Docker?

Simply open [`src/main/resources/public/index.html`](src/main/resources/public/index.html) directly in Chrome, Edge, Firefox, or Safari.

The UI automatically detects whether the `http4k` backend is reachable:
- **No backend running / `file://`** → runs in **Standalone Demo Mode** with a 4-cluster simulation engine (including live storage cost $/GB-mo and hot-disk threshold sliders, plus downloadable reassignment JSON plans).
- **Backend running (`http://localhost:8080`)** → switches automatically to **Live http4k API Mode**.

---

## 2. Running Locally on Mac / Linux (JDK 21 + Gradle)

```bash
# Run unit tests & in-memory http4k HttpHandler tests
gradle test

# Launch http4k server in built-in 4-cluster Demo mode (http://localhost:8080)
gradle run --args="--demo --port=8080"

# Connect to real Kafka clusters (read-only)
cp config/clusters.example.yaml config/clusters.yaml
# Edit config/clusters.yaml with your bootstrap servers & SASL/TLS settings
gradle run --args="--config=config/clusters.yaml --port=8080"
```

---

## 3. Running with a Live 3-Broker Multi-AZ KRaft Sandbox (Docker)

```bash
docker compose up --build
```

This starts:
- 3 Kafka 4.3.2 KRaft nodes (`kafka-1` in `us-east-1a`, `kafka-2` in `us-east-1b`, `kafka-3` in `us-east-1c`)
- A topic seeder creating healthy, AZ-imbalanced, unused/high-retention, and over-partitioned topics
- **QuorumLens** on `http://localhost:8080` connected live to the 3-broker KRaft cluster

---

## Read-Only Guarantee & API Endpoints

`KafkaAdminClusterInspector` exclusively invokes read-only Kafka 4.3.x `AdminClient` methods (`describeCluster`, `describeMetadataQuorum`, `listTopics`, `describeTopics`, `describeLogDirs`, `describeConfigs`, `listGroups`, `describeConsumerGroups`, `listConsumerGroupOffsets`, `listOffsets`). It never creates, alters, reassigns, or deletes topics.

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/api/health` | Service status, mode (`LIVE`/`DEMO`), `readOnly: true` |
| `GET` | `/api/overview` | Fleet-wide KPIs and summaries across all clusters |
| `GET` | `/api/clusters` | List of cluster summaries |
| `GET` | `/api/clusters/{id}` | Full analyzed cluster snapshot (quorum, brokers, topics, recommendations) |
| `GET` | `/api/clusters/{id}/quorum` | KRaft quorum leader, voters, observers, lag |
| `GET` | `/api/clusters/{id}/brokers` | Broker disk usage, skew ratios, log dirs, top topics |
| `GET` | `/api/clusters/{id}/topics` | Topics with optional `?search=`, `?status=`, `?urpOnly=true`, `?azIssue=true` |
| `GET` | `/api/clusters/{id}/recommendations` | Prioritized findings with optional `?category=`, `?severity=` |
| `GET` | `/api/clusters/{id}/reassignment-plan` | On-demand JSON plan (`?type=az-fix&topic=...` or `?type=disk-balance&brokerId=...`) |
| `POST` | `/api/clusters/{id}/refresh` | Invalidate cache and re-inspect cluster immediately |
