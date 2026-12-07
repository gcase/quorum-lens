/**
 * QuorumLens Standalone Demo & Analysis Engine.
 * Mirrors the Kotlin `DemoClusters` + `WasteAndHealthAnalyzer` + `ReassignmentPlanner`
 * 1:1 so the Web UI works immediately with zero installs (file:// or offline) and
 * produces identical JSON structures to the http4k backend.
 */
(function (global) {
  const MB = 1024 * 1024;
  const GB = 1024 * MB;
  const DAY_MS = 86_400_000;

  function round2(v) {
    return Math.round(v * 100) / 100;
  }

  function formatBytes(bytes) {
    if (bytes >= 1024 * GB) return (bytes / (1024 * GB)).toFixed(2) + " TB";
    if (bytes >= GB) return (bytes / GB).toFixed(1) + " GB";
    if (bytes >= MB) return (bytes / MB).toFixed(1) + " MB";
    if (bytes >= 1024) return (bytes / 1024).toFixed(1) + " KB";
    return bytes + " B";
  }

  function buildBrokersFromTopics(brokerRacks, capacityBytes, topics, sizePerReplicaByTopic) {
    const replicaMapByBroker = {};
    Object.keys(brokerRacks).forEach((id) => { replicaMapByBroker[id] = {}; });

    topics.forEach((topic) => {
      const baseSize = sizePerReplicaByTopic[topic.name] ?? (100 * MB);
      topic.partitions.forEach((part) => {
        const variance = 0.88 + ((part.partition % 5) * 0.06);
        const size = Math.round(baseSize * variance);
        part.replicas.forEach((bId) => {
          if (replicaMapByBroker[bId]) {
            replicaMapByBroker[bId][topic.name + "::" + part.partition] = size;
          }
        });
      });
    });

    return Object.keys(brokerRacks)
      .map(Number)
      .sort((a, b) => a - b)
      .map((id) => {
        const rack = brokerRacks[id];
        const replicaSizes = replicaMapByBroker[id];
        const used = Object.values(replicaSizes).reduce((a, b) => a + b, 0);
        return {
          id,
          host: `broker-${id}.${rack}.internal`,
          port: 9092,
          rack,
          logDirs: [
            {
              path: "/var/lib/kafka/data-0",
              totalBytes: capacityBytes,
              usableBytes: Math.max(0, capacityBytes - used),
              error: null,
              replicaSizes
            }
          ]
        };
      });
  }

  function rawDemoClusters() {
    const nowIso = new Date().toISOString();

    // 1. Prod US-East Orders
    const prodOrdersTopics = [
      {
        name: "orders.events.v2",
        minInSyncReplicas: 2,
        retentionMs: 7 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "zstd",
        partitions: Array.from({ length: 12 }, (_, p) => {
          const r0 = (p % 6) + 1, r1 = ((p + 1) % 6) + 1, r2 = ((p + 2) % 6) + 1;
          return { partition: p, leaderId: r0, replicas: [r0, r1, r2], isr: [r0, r1, r2], earliestOffset: 1_200_000, latestOffset: 48_500_000 };
        }),
        consumerGroups: [
          { groupId: "fulfillment-service", state: "STABLE", memberCount: 12, totalLag: 142 },
          { groupId: "billing-projector", state: "STABLE", memberCount: 6, totalLag: 18 },
          { groupId: "fraud-scorer", state: "STABLE", memberCount: 12, totalLag: 64 }
        ]
      },
      {
        name: "clickstream.raw.ingested",
        minInSyncReplicas: 2,
        retentionMs: 90 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "uncompressed",
        partitions: Array.from({ length: 8 }, (_, p) => {
          const replicas = p < 5 ? [1, 2, 3] : [1, 5, 6];
          const isr = (p === 2 || p === 5) ? [1, replicas[1]] : replicas.slice();
          return { partition: p, leaderId: 1, replicas, isr, earliestOffset: 5_000_000, latestOffset: 320_000_000 };
        }),
        consumerGroups: [
          { groupId: "clickstream-lakehouse-sink", state: "STABLE", memberCount: 8, totalLag: 12400 }
        ]
      },
      {
        name: "inventory.reservations.v1",
        minInSyncReplicas: 2,
        retentionMs: 14 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "lz4",
        partitions: Array.from({ length: 6 }, (_, p) => {
          const replicas = p % 2 === 0 ? [1, 4, 2] : [2, 5, 1]; // Missing us-east-1c!
          return { partition: p, leaderId: replicas[0], replicas, isr: replicas.slice(), earliestOffset: 100_000, latestOffset: 4_200_000 };
        }),
        consumerGroups: [
          { groupId: "warehouse-allocator", state: "STABLE", memberCount: 6, totalLag: 0 }
        ]
      },
      {
        name: "orders.legacy.v1.deprecated",
        minInSyncReplicas: 2,
        retentionMs: 60 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "gzip",
        partitions: Array.from({ length: 6 }, (_, p) => ({
          partition: p, leaderId: 1, replicas: [1, 2, 3], isr: [1, 2, 3], earliestOffset: 0, latestOffset: 84_000_000
        })),
        consumerGroups: []
      },
      {
        name: "promo.campaign.audit.2025",
        minInSyncReplicas: 2,
        retentionMs: 30 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "lz4",
        partitions: Array.from({ length: 4 }, (_, p) => {
          const replicas = [(p % 3) + 1, ((p + 1) % 3) + 1, ((p + 2) % 3) + 1];
          return { partition: p, leaderId: replicas[0], replicas, isr: replicas.slice(), earliestOffset: 0, latestOffset: 19_000_000 };
        }),
        consumerGroups: [
          { groupId: "promo-backfill-job", state: "EMPTY", memberCount: 0, totalLag: 812000 }
        ]
      },
      {
        name: "shipping.carrier.rates",
        minInSyncReplicas: 2,
        retentionMs: 7 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "compact",
        compressionType: "lz4",
        partitions: Array.from({ length: 24 }, (_, p) => {
          const r0 = (p % 6) + 1, r1 = ((p + 1) % 6) + 1, r2 = ((p + 2) % 6) + 1;
          return { partition: p, leaderId: r0, replicas: [r0, r1, r2], isr: [r0, r1, r2], earliestOffset: 0, latestOffset: 4500 };
        }),
        consumerGroups: [
          { groupId: "checkout-rate-cache", state: "STABLE", memberCount: 4, totalLag: 0 }
        ]
      }
    ];

    const prodOrders = {
      clusterId: "prod-us-east-orders",
      clusterName: "Prod US-East Orders",
      environment: "PROD",
      region: "us-east-1",
      bootstrapServers: "b-1.orders.kafka.internal:9096,b-2.orders.kafka.internal:9096",
      fetchedAt: nowIso,
      defaultBrokerDiskCapacityBytes: 2000 * GB,
      controllerId: 101,
      brokers: buildBrokersFromTopics(
        { 1: "us-east-1a", 2: "us-east-1b", 3: "us-east-1c", 4: "us-east-1a", 5: "us-east-1b", 6: "us-east-1c" },
        2000 * GB,
        prodOrdersTopics,
        {
          "orders.events.v2": 22 * GB,
          "clickstream.raw.ingested": 118 * GB,
          "inventory.reservations.v1": 14 * GB,
          "orders.legacy.v1.deprecated": 68 * GB,
          "promo.campaign.audit.2025": 24 * GB,
          "shipping.carrier.rates": 1 * MB
        }
      ),
      quorum: {
        status: "HEALTHY",
        mode: "KRAFT",
        leaderId: 101,
        leaderEpoch: 14,
        highWatermark: 9_482_110,
        voters: [
          { replicaId: 101, role: "LEADER", rack: "us-east-1a", logEndOffset: 9_482_110, lag: 0, lastFetchAgoMs: 0, lastCaughtUpAgoMs: 0, healthy: true },
          { replicaId: 102, role: "VOTER", rack: "us-east-1b", logEndOffset: 9_482_110, lag: 0, lastFetchAgoMs: 110, lastCaughtUpAgoMs: 145, healthy: true },
          { replicaId: 103, role: "VOTER", rack: "us-east-1c", logEndOffset: 9_482_108, lag: 2, lastFetchAgoMs: 125, lastCaughtUpAgoMs: 180, healthy: true }
        ],
        observers: [
          { replicaId: 1, role: "OBSERVER", rack: "us-east-1a", logEndOffset: 9_482_105, lag: 5, lastFetchAgoMs: 210, lastCaughtUpAgoMs: 260, healthy: true },
          { replicaId: 2, role: "OBSERVER", rack: "us-east-1b", logEndOffset: 9_482_107, lag: 3, lastFetchAgoMs: 190, lastCaughtUpAgoMs: 220, healthy: true },
          { replicaId: 3, role: "OBSERVER", rack: "us-east-1c", logEndOffset: 9_482_100, lag: 10, lastFetchAgoMs: 240, lastCaughtUpAgoMs: 310, healthy: true },
          { replicaId: 4, role: "OBSERVER", rack: "us-east-1a", logEndOffset: 9_482_109, lag: 1, lastFetchAgoMs: 175, lastCaughtUpAgoMs: 195, healthy: true },
          { replicaId: 5, role: "OBSERVER", rack: "us-east-1b", logEndOffset: 9_482_106, lag: 4, lastFetchAgoMs: 200, lastCaughtUpAgoMs: 240, healthy: true },
          { replicaId: 6, role: "OBSERVER", rack: "us-east-1c", logEndOffset: 9_482_104, lag: 6, lastFetchAgoMs: 220, lastCaughtUpAgoMs: 275, healthy: true }
        ],
        maxVoterLag: 2,
        notes: []
      },
      topics: prodOrdersTopics
    };

    // 2. Prod EU-West Payments (Healthy reference cluster)
    const prodPaymentsTopics = [
      {
        name: "payments.ledger.entries",
        minInSyncReplicas: 2,
        retentionMs: 30 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "zstd",
        partitions: Array.from({ length: 9 }, (_, p) => {
          const r0 = (p % 3) + 1, r1 = ((p + 1) % 3) + 1, r2 = ((p + 2) % 3) + 1;
          return { partition: p, leaderId: r0, replicas: [r0, r1, r2], isr: [r0, r1, r2], earliestOffset: 500_000, latestOffset: 22_000_000 };
        }),
        consumerGroups: [
          { groupId: "ledger-settlement-worker", state: "STABLE", memberCount: 9, totalLag: 4 },
          { groupId: "regulatory-archiver", state: "STABLE", memberCount: 3, totalLag: 0 }
        ]
      },
      {
        name: "payments.webhooks.outbound",
        minInSyncReplicas: 2,
        retentionMs: 7 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "lz4",
        partitions: Array.from({ length: 6 }, (_, p) => {
          const r0 = (p % 3) + 1, r1 = ((p + 1) % 3) + 1, r2 = ((p + 2) % 3) + 1;
          return { partition: p, leaderId: r0, replicas: [r0, r1, r2], isr: [r0, r1, r2], earliestOffset: 200_000, latestOffset: 8_400_000 };
        }),
        consumerGroups: [
          { groupId: "webhook-dispatcher", state: "STABLE", memberCount: 6, totalLag: 12 }
        ]
      },
      {
        name: "payments.fx.quotes",
        minInSyncReplicas: 2,
        retentionMs: 3 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "compact",
        compressionType: "lz4",
        partitions: Array.from({ length: 3 }, (_, p) => {
          const r0 = (p % 3) + 1, r1 = ((p + 1) % 3) + 1, r2 = ((p + 2) % 3) + 1;
          return { partition: p, leaderId: r0, replicas: [r0, r1, r2], isr: [r0, r1, r2], earliestOffset: 0, latestOffset: 1_100_000 };
        }),
        consumerGroups: [
          { groupId: "pricing-engine", state: "STABLE", memberCount: 3, totalLag: 0 }
        ]
      }
    ];

    const prodPayments = {
      clusterId: "prod-eu-west-payments",
      clusterName: "Prod EU-West Payments",
      environment: "PROD",
      region: "eu-west-1",
      bootstrapServers: "b-1.payments.eu.kafka.internal:9096,b-2.payments.eu.kafka.internal:9096",
      fetchedAt: nowIso,
      defaultBrokerDiskCapacityBytes: 1000 * GB,
      controllerId: 201,
      brokers: buildBrokersFromTopics(
        { 1: "eu-west-1a", 2: "eu-west-1b", 3: "eu-west-1c" },
        1000 * GB,
        prodPaymentsTopics,
        { "payments.ledger.entries": 38 * GB, "payments.webhooks.outbound": 12 * GB, "payments.fx.quotes": 4 * GB }
      ),
      quorum: {
        status: "HEALTHY",
        mode: "KRAFT",
        leaderId: 201,
        leaderEpoch: 7,
        highWatermark: 4_120_880,
        voters: [
          { replicaId: 201, role: "LEADER", rack: "eu-west-1a", logEndOffset: 4_120_880, lag: 0, lastFetchAgoMs: 0, lastCaughtUpAgoMs: 0, healthy: true },
          { replicaId: 202, role: "VOTER", rack: "eu-west-1b", logEndOffset: 4_120_880, lag: 0, lastFetchAgoMs: 95, lastCaughtUpAgoMs: 110, healthy: true },
          { replicaId: 203, role: "VOTER", rack: "eu-west-1c", logEndOffset: 4_120_879, lag: 1, lastFetchAgoMs: 105, lastCaughtUpAgoMs: 130, healthy: true }
        ],
        observers: [
          { replicaId: 1, role: "OBSERVER", rack: "eu-west-1a", logEndOffset: 4_120_878, lag: 2, lastFetchAgoMs: 160, lastCaughtUpAgoMs: 185, healthy: true },
          { replicaId: 2, role: "OBSERVER", rack: "eu-west-1b", logEndOffset: 4_120_880, lag: 0, lastFetchAgoMs: 140, lastCaughtUpAgoMs: 160, healthy: true },
          { replicaId: 3, role: "OBSERVER", rack: "eu-west-1c", logEndOffset: 4_120_877, lag: 3, lastFetchAgoMs: 170, lastCaughtUpAgoMs: 195, healthy: true }
        ],
        maxVoterLag: 1,
        notes: []
      },
      topics: prodPaymentsTopics
    };

    // 3. Staging Analytics (Degraded quorum, offline partition, URPs, single-AZ topic, heavy waste)
    const stagingTopics = [
      {
        name: "telemetry.app.spans",
        minInSyncReplicas: 2,
        retentionMs: 45 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "lz4",
        partitions: Array.from({ length: 6 }, (_, p) => {
          if (p === 0) return { partition: p, leaderId: null, replicas: [1, 2, 3], isr: [], earliestOffset: 100, latestOffset: 45_000_000 };
          if (p <= 3) return { partition: p, leaderId: 1, replicas: [1, 2, 3], isr: [1], earliestOffset: 100, latestOffset: 45_000_000 };
          return { partition: p, leaderId: 2, replicas: [1, 2, 3], isr: [1, 2, 3], earliestOffset: 100, latestOffset: 45_000_000 };
        }),
        consumerGroups: [
          { groupId: "otel-collector-stg", state: "STABLE", memberCount: 4, totalLag: 240500 }
        ]
      },
      {
        name: "ml.feature.snapshots",
        minInSyncReplicas: 1,
        retentionMs: -1,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "uncompressed",
        partitions: Array.from({ length: 4 }, (_, p) => ({
          partition: p, leaderId: 1, replicas: [1, 4], isr: [1, 4], earliestOffset: 0, latestOffset: 12_000_000
        })),
        consumerGroups: []
      },
      {
        name: "loadtest.q3.replay.scratch",
        minInSyncReplicas: 1,
        retentionMs: 60 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "none",
        partitions: Array.from({ length: 8 }, (_, p) => ({
          partition: p, leaderId: 1, replicas: [1, 2], isr: [1, 2], earliestOffset: 0, latestOffset: 95_000_000
        })),
        consumerGroups: []
      },
      {
        name: "experiments.abtest.v0",
        minInSyncReplicas: 1,
        retentionMs: 7 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "lz4",
        partitions: Array.from({ length: 16 }, (_, p) => {
          const r0 = (p % 4) + 1, r1 = ((p + 1) % 4) + 1;
          return { partition: p, leaderId: r0, replicas: [r0, r1], isr: [r0, r1], earliestOffset: 0, latestOffset: 0 };
        }),
        consumerGroups: []
      }
    ];

    const stagingAnalytics = {
      clusterId: "staging-analytics",
      clusterName: "Staging Analytics",
      environment: "STAGING",
      region: "us-west-2",
      bootstrapServers: "b-1.analytics.stg.kafka.internal:9094,b-2.analytics.stg.kafka.internal:9094",
      fetchedAt: nowIso,
      defaultBrokerDiskCapacityBytes: 500 * GB,
      controllerId: 301,
      brokers: buildBrokersFromTopics(
        { 1: "us-west-2a", 2: "us-west-2b", 3: "us-west-2c", 4: "us-west-2a" },
        500 * GB,
        stagingTopics,
        { "telemetry.app.spans": 32 * GB, "ml.feature.snapshots": 34 * GB, "loadtest.q3.replay.scratch": 22 * GB, "experiments.abtest.v0": 0 }
      ),
      quorum: {
        status: "DEGRADED",
        mode: "KRAFT",
        leaderId: 301,
        leaderEpoch: 29,
        highWatermark: 2_890_440,
        voters: [
          { replicaId: 301, role: "LEADER", rack: "us-west-2a", logEndOffset: 2_890_440, lag: 0, lastFetchAgoMs: 0, lastCaughtUpAgoMs: 0, healthy: true },
          { replicaId: 302, role: "VOTER", rack: "us-west-2b", logEndOffset: 2_890_438, lag: 2, lastFetchAgoMs: 140, lastCaughtUpAgoMs: 190, healthy: true },
          { replicaId: 303, role: "VOTER", rack: "us-west-2c", logEndOffset: 2_887_190, lag: 3250, lastFetchAgoMs: 18400, lastCaughtUpAgoMs: 42100, healthy: false }
        ],
        observers: [
          { replicaId: 1, role: "OBSERVER", rack: "us-west-2a", logEndOffset: 2_890_435, lag: 5, lastFetchAgoMs: 220, lastCaughtUpAgoMs: 310, healthy: true },
          { replicaId: 2, role: "OBSERVER", rack: "us-west-2b", logEndOffset: 2_890_430, lag: 10, lastFetchAgoMs: 290, lastCaughtUpAgoMs: 400, healthy: true },
          { replicaId: 3, role: "OBSERVER", rack: "us-west-2c", logEndOffset: 2_889_100, lag: 1340, lastFetchAgoMs: 4200, lastCaughtUpAgoMs: 9500, healthy: false },
          { replicaId: 4, role: "OBSERVER", rack: "us-west-2a", logEndOffset: 2_890_437, lag: 3, lastFetchAgoMs: 200, lastCaughtUpAgoMs: 260, healthy: true }
        ],
        maxVoterLag: 3250,
        notes: ["Controller voter-303 in us-west-2c is lagging by 3,250 records (last caught up 42s ago)."]
      },
      topics: stagingTopics
    };

    // 4. Dev Sandbox
    const devTopics = [
      {
        name: "dev.orders.smoke",
        minInSyncReplicas: 1,
        retentionMs: 3 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "lz4",
        partitions: Array.from({ length: 3 }, (_, p) => {
          const r0 = (p % 3) + 1, r1 = ((p + 1) % 3) + 1;
          return { partition: p, leaderId: r0, replicas: [r0, r1], isr: [r0, r1], earliestOffset: 0, latestOffset: 45_000 };
        }),
        consumerGroups: [
          { groupId: "dev-smoke-consumer", state: "STABLE", memberCount: 1, totalLag: 0 }
        ]
      },
      {
        name: "dev.john.temp.debug",
        minInSyncReplicas: 1,
        retentionMs: 7 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "producer",
        partitions: Array.from({ length: 12 }, (_, p) => ({
          partition: p, leaderId: 1, replicas: [1, 2], isr: [1, 2], earliestOffset: 0, latestOffset: 0
        })),
        consumerGroups: []
      }
    ];

    const devSandbox = {
      clusterId: "dev-sandbox",
      clusterName: "Dev Sandbox",
      environment: "DEV",
      region: "us-east-1",
      bootstrapServers: "localhost:19092,localhost:29092,localhost:39092",
      fetchedAt: nowIso,
      defaultBrokerDiskCapacityBytes: 250 * GB,
      controllerId: 1,
      brokers: buildBrokersFromTopics(
        { 1: "us-east-1a", 2: "us-east-1b", 3: "us-east-1c" },
        250 * GB,
        devTopics,
        { "dev.orders.smoke": 2 * GB, "dev.john.temp.debug": 0 }
      ),
      quorum: {
        status: "HEALTHY",
        mode: "KRAFT",
        leaderId: 1,
        leaderEpoch: 3,
        highWatermark: 148_920,
        voters: [
          { replicaId: 1, role: "LEADER", rack: "us-east-1a", logEndOffset: 148_920, lag: 0, lastFetchAgoMs: 0, lastCaughtUpAgoMs: 0, healthy: true },
          { replicaId: 2, role: "VOTER", rack: "us-east-1b", logEndOffset: 148_920, lag: 0, lastFetchAgoMs: 80, lastCaughtUpAgoMs: 95, healthy: true },
          { replicaId: 3, role: "VOTER", rack: "us-east-1c", logEndOffset: 148_920, lag: 0, lastFetchAgoMs: 85, lastCaughtUpAgoMs: 100, healthy: true }
        ],
        observers: [],
        maxVoterLag: 0,
        notes: []
      },
      topics: devTopics
    };

    // 5. Prod US-West Billing
    const prodBillingTopics = [
      {
        name: "billing.invoices.generated",
        minInSyncReplicas: 2,
        retentionMs: 30 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "zstd",
        partitions: Array.from({ length: 6 }, (_, p) => {
          const r0 = (p % 3) + 1, r1 = ((p + 1) % 3) + 1, r2 = ((p + 2) % 3) + 1;
          return { partition: p, leaderId: r0, replicas: [r0, r1, r2], isr: [r0, r1, r2], earliestOffset: 100_000, latestOffset: 14_200_000 };
        }),
        consumerGroups: [{ groupId: "invoice-pdf-renderer", state: "STABLE", memberCount: 6, totalLag: 8 }]
      },
      {
        name: "billing.legacy.exports.2024",
        minInSyncReplicas: 2,
        retentionMs: 120 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "uncompressed",
        partitions: Array.from({ length: 6 }, (_, p) => ({
          partition: p, leaderId: 1, replicas: [1, 2, 3], isr: [1, 2, 3], earliestOffset: 0, latestOffset: 52_000_000
        })),
        consumerGroups: []
      }
    ];
    const prodBilling = {
      clusterId: "prod-us-west-billing",
      clusterName: "Prod US-West Billing (3.9 ZK)",
      environment: "PROD",
      region: "us-west-2",
      bootstrapServers: "b-1.billing.kafka.internal:9096,b-2.billing.kafka.internal:9096",
      fetchedAt: nowIso,
      defaultBrokerDiskCapacityBytes: 1500 * GB,
      controllerId: 1,
      brokers: buildBrokersFromTopics(
        { 1: "us-west-2a", 2: "us-west-2b", 3: "us-west-2c" },
        1500 * GB,
        prodBillingTopics,
        { "billing.invoices.generated": 28 * GB, "billing.legacy.exports.2024": 74 * GB }
      ),
      quorum: {
        status: "HEALTHY",
        mode: "ZOOKEEPER",
        leaderId: 1,
        leaderEpoch: 0,
        highWatermark: 0,
        voters: [
          { replicaId: 1, role: "CONTROLLER", rack: "us-west-2a", logEndOffset: 0, lag: 0, lastFetchAgoMs: null, lastCaughtUpAgoMs: null, healthy: true }
        ],
        observers: [
          { replicaId: 2, role: "BROKER", rack: "us-west-2b", logEndOffset: 0, lag: 0, lastFetchAgoMs: null, lastCaughtUpAgoMs: null, healthy: true },
          { replicaId: 3, role: "BROKER", rack: "us-west-2c", logEndOffset: 0, lag: 0, lastFetchAgoMs: null, lastCaughtUpAgoMs: null, healthy: true }
        ],
        maxVoterLag: 0,
        notes: ["Kafka 3.9 ZooKeeper mode — ensemble quorum healthy (3/3 nodes, active controller: Broker-1)."],
        zookeeperEnsemble: [
          { host: "zk-1.billing.internal", port: 2181, mode: "LEADER", zxid: "0x1200048a2c", avgLatencyMs: 1, syncedFollowers: 2, pendingSyncs: 0, healthy: true },
          { host: "zk-2.billing.internal", port: 2181, mode: "FOLLOWER", zxid: "0x1200048a2c", avgLatencyMs: 2, syncedFollowers: null, pendingSyncs: null, healthy: true },
          { host: "zk-3.billing.internal", port: 2181, mode: "FOLLOWER", zxid: "0x1200048a2c", avgLatencyMs: 2, syncedFollowers: null, pendingSyncs: null, healthy: true }
        ]
      },
      topics: prodBillingTopics
    };

    // 6. Prod AP-SE Search
    const prodSearchTopics = [
      {
        name: "search.catalog.updates",
        minInSyncReplicas: 2,
        retentionMs: 7 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "lz4",
        partitions: Array.from({ length: 6 }, (_, p) => {
          const r0 = (p % 3) + 1, r1 = ((p + 1) % 3) + 1, r2 = ((p + 2) % 3) + 1;
          return { partition: p, leaderId: r0, replicas: [r0, r1, r2], isr: [r0, r1, r2], earliestOffset: 200_000, latestOffset: 31_000_000 };
        }),
        consumerGroups: [{ groupId: "opensearch-indexer", state: "STABLE", memberCount: 6, totalLag: 320 }]
      },
      {
        name: "search.suggestions.v1",
        minInSyncReplicas: 2,
        retentionMs: 14 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "lz4",
        partitions: Array.from({ length: 4 }, (_, p) => ({
          partition: p, leaderId: 1, replicas: [1, 2], isr: [1, 2], earliestOffset: 0, latestOffset: 9_500_000
        })),
        consumerGroups: [{ groupId: "autocomplete-builder", state: "STABLE", memberCount: 4, totalLag: 0 }]
      }
    ];
    const prodSearch = {
      clusterId: "prod-ap-southeast-search",
      clusterName: "Prod AP-SE Search",
      environment: "PROD",
      region: "ap-southeast-1",
      bootstrapServers: "b-1.search.ap.kafka.internal:9096,b-2.search.ap.kafka.internal:9096",
      fetchedAt: nowIso,
      defaultBrokerDiskCapacityBytes: 1200 * GB,
      controllerId: 501,
      brokers: buildBrokersFromTopics(
        { 1: "ap-southeast-1a", 2: "ap-southeast-1b", 3: "ap-southeast-1c" },
        1200 * GB,
        prodSearchTopics,
        { "search.catalog.updates": 42 * GB, "search.suggestions.v1": 19 * GB }
      ),
      quorum: {
        status: "HEALTHY", mode: "KRAFT", leaderId: 501, leaderEpoch: 9, highWatermark: 5_002_440,
        voters: [
          { replicaId: 501, role: "LEADER", rack: "ap-southeast-1a", logEndOffset: 5_002_440, lag: 0, lastFetchAgoMs: 0, lastCaughtUpAgoMs: 0, healthy: true },
          { replicaId: 502, role: "VOTER", rack: "ap-southeast-1b", logEndOffset: 5_002_439, lag: 1, lastFetchAgoMs: 110, lastCaughtUpAgoMs: 140, healthy: true },
          { replicaId: 503, role: "VOTER", rack: "ap-southeast-1c", logEndOffset: 5_002_437, lag: 3, lastFetchAgoMs: 120, lastCaughtUpAgoMs: 165, healthy: true }
        ],
        observers: [], maxVoterLag: 3, notes: []
      },
      topics: prodSearchTopics
    };

    // 7. Staging Notifications
    const stagingNotifyTopics = [
      {
        name: "notifications.email.dispatch",
        minInSyncReplicas: 2,
        retentionMs: 7 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "lz4",
        partitions: Array.from({ length: 6 }, (_, p) => {
          const r0 = (p % 3) + 1, r1 = ((p + 1) % 3) + 1, r2 = ((p + 2) % 3) + 1;
          return { partition: p, leaderId: r0, replicas: [r0, r1, r2], isr: [r0, r1, r2], earliestOffset: 10_000, latestOffset: 1_800_000 };
        }),
        consumerGroups: [{ groupId: "ses-mailer-stg", state: "STABLE", memberCount: 3, totalLag: 0 }]
      },
      {
        name: "notifications.sms.retry.old",
        minInSyncReplicas: 1,
        retentionMs: 60 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "producer",
        partitions: Array.from({ length: 3 }, (_, p) => ({
          partition: p, leaderId: 1, replicas: [1, 2, 3], isr: [1, 2, 3], earliestOffset: 0, latestOffset: 6_400_000
        })),
        consumerGroups: [{ groupId: "twilio-relay-v1", state: "DEAD", memberCount: 0, totalLag: 120_000 }]
      }
    ];
    const stagingNotifications = {
      clusterId: "staging-notifications",
      clusterName: "Staging Notifications (3.9 ZK)",
      environment: "STAGING",
      region: "us-east-1",
      bootstrapServers: "b-1.notify.stg.kafka.internal:9094,b-2.notify.stg.kafka.internal:9094",
      fetchedAt: nowIso,
      defaultBrokerDiskCapacityBytes: 400 * GB,
      controllerId: 1,
      brokers: buildBrokersFromTopics(
        { 1: "us-east-1a", 2: "us-east-1b", 3: "us-east-1c" },
        400 * GB,
        stagingNotifyTopics,
        { "notifications.email.dispatch": 8 * GB, "notifications.sms.retry.old": 15 * GB }
      ),
      quorum: {
        status: "ZOOKEEPER_LEGACY",
        mode: "ZOOKEEPER",
        leaderId: 1,
        leaderEpoch: 0,
        highWatermark: 0,
        voters: [
          { replicaId: 1, role: "CONTROLLER", rack: "us-east-1a", logEndOffset: 0, lag: 0, lastFetchAgoMs: null, lastCaughtUpAgoMs: null, healthy: true }
        ],
        observers: [
          { replicaId: 2, role: "BROKER", rack: "us-east-1b", logEndOffset: 0, lag: 0, lastFetchAgoMs: null, lastCaughtUpAgoMs: null, healthy: true },
          { replicaId: 3, role: "BROKER", rack: "us-east-1c", logEndOffset: 0, lag: 0, lastFetchAgoMs: null, lastCaughtUpAgoMs: null, healthy: true }
        ],
        maxVoterLag: 0,
        notes: [
          "Kafka 3.9 ZooKeeper mode (active broker controller: Broker-1).",
          "Configure optional 'zookeeperConnect' in clusters.yaml to enable live ZooKeeper ensemble quorum metrics."
        ],
        zookeeperEnsemble: []
      },
      topics: stagingNotifyTopics
    };

    // 8. Dev ML Pipelines
    const devMlTopics = [
      {
        name: "ml.embeddings.training.v2",
        minInSyncReplicas: 1,
        retentionMs: 90 * DAY_MS,
        retentionBytes: -1,
        cleanupPolicy: "delete",
        compressionType: "uncompressed",
        partitions: Array.from({ length: 6 }, (_, p) => ({
          partition: p, leaderId: 1, replicas: [1, 2], isr: [1, 2], earliestOffset: 0, latestOffset: 28_000_000
        })),
        consumerGroups: []
      }
    ];
    const devMlPipelines = {
      clusterId: "dev-ml-pipelines",
      clusterName: "Dev ML Pipelines",
      environment: "DEV",
      region: "us-west-2",
      bootstrapServers: "b-1.ml.dev.kafka.internal:9092,b-2.ml.dev.kafka.internal:9092",
      fetchedAt: nowIso,
      defaultBrokerDiskCapacityBytes: 300 * GB,
      controllerId: 1,
      brokers: buildBrokersFromTopics(
        { 1: "us-west-2a", 2: "us-west-2b", 3: "us-west-2c" },
        300 * GB,
        devMlTopics,
        { "ml.embeddings.training.v2": 26 * GB }
      ),
      quorum: {
        status: "HEALTHY", mode: "KRAFT", leaderId: 1, leaderEpoch: 2, highWatermark: 220_510,
        voters: [
          { replicaId: 1, role: "LEADER", rack: "us-west-2a", logEndOffset: 220_510, lag: 0, lastFetchAgoMs: 0, lastCaughtUpAgoMs: 0, healthy: true },
          { replicaId: 2, role: "VOTER", rack: "us-west-2b", logEndOffset: 220_510, lag: 0, lastFetchAgoMs: 70, lastCaughtUpAgoMs: 85, healthy: true },
          { replicaId: 3, role: "VOTER", rack: "us-west-2c", logEndOffset: 220_510, lag: 0, lastFetchAgoMs: 75, lastCaughtUpAgoMs: 90, healthy: true }
        ],
        observers: [], maxVoterLag: 0, notes: []
      },
      topics: devMlTopics
    };

    const DEMO_WRITE_AGE_DAYS = {
      "orders.events.v2": 0,
      "clickstream.raw.ingested": 0,
      "inventory.reservations.v1": 0,
      "orders.legacy.v1.deprecated": 215,
      "promo.campaign.audit.2025": 47,
      "shipping.carrier.rates": 39,
      "payments.ledger.entries": 0,
      "payments.webhooks.outbound": 0,
      "payments.fx.quotes": 0,
      "billing.invoices.generated": 0,
      "billing.legacy.exports.2024": 412,
      "search.catalog.updates": 0,
      "search.suggestions.v1": 1,
      "telemetry.app.spans": 0,
      "ml.feature.snapshots": 198,
      "loadtest.q3.replay.scratch": 385,
      "notifications.email.dispatch": 0,
      "notifications.sms.retry.old": 240,
      "dev.orders.smoke": 2,
      "ml.embeddings.training.v2": 62
    };

    const nowMs = Date.now();
    const allClusters = [
      prodOrders,
      prodPayments,
      prodBilling,
      prodSearch,
      stagingAnalytics,
      stagingNotifications,
      devSandbox,
      devMlPipelines
    ];

    allClusters.forEach((c) => {
      c.topics.forEach((t) => {
        const ageDays = DEMO_WRITE_AGE_DAYS[t.name];
        t.partitions.forEach((p) => {
          if (p.latestOffset > p.earliestOffset && p.lastWrittenTimestampMs == null) {
            const baseMs = (ageDays ?? 0) * DAY_MS;
            const partOffsetMs = !ageDays ? (p.partition + 1) * 120_000 : p.partition * 3_600_000;
            p.lastWrittenTimestampMs = nowMs - baseMs - partOffsetMs;
          }
        });
      });
    });

    return allClusters;
  }

  function planAzSpread(topic, brokers) {
    const byRack = {};
    brokers.forEach((b) => {
      if (!byRack[b.rack]) byRack[b.rack] = [];
      byRack[b.rack].push(b);
    });
    const racks = Object.keys(byRack).sort();
    const simBytes = {};
    brokers.forEach((b) => { simBytes[b.id] = b.diskUsedBytes; });

    const targetParts = topic.partitions.filter((p) => !p.isAzBalanced);
    const list = targetParts.length ? targetParts : topic.partitions;

    const entries = list.map((part, idx) => {
      const rf = Math.min(brokers.length, Math.max(1, part.replicas.length));
      const chosen = [];
      for (let offset = 0; offset < racks.length && chosen.length < rf; offset++) {
        const rack = racks[(idx + offset) % racks.length];
        const cand = (byRack[rack] || [])
          .filter((b) => !chosen.includes(b.id))
          .sort((a, b) => simBytes[a.id] - simBytes[b.id])[0];
        if (cand) chosen.push(cand.id);
      }
      if (chosen.length < rf) {
        brokers
          .filter((b) => !chosen.includes(b.id))
          .sort((a, b) => simBytes[a.id] - simBytes[b.id])
          .slice(0, rf - chosen.length)
          .forEach((b) => chosen.push(b.id));
      }
      const perRep = part.sizeBytes / Math.max(1, part.replicas.length);
      chosen.forEach((id) => {
        if (!part.replicas.includes(id)) simBytes[id] += perRep;
      });
      return { topic: topic.name, partition: part.partition, replicas: chosen, log_dirs: chosen.map(() => "any") };
    });

    return JSON.stringify({ version: 1, partitions: entries }, null, 2);
  }

  function planDiskRebalance(hotBroker, allBrokers, topics, maxMoves = 8) {
    const brokerById = {};
    const simBytes = {};
    allBrokers.forEach((b) => {
      brokerById[b.id] = b;
      simBytes[b.id] = b.diskUsedBytes;
    });
    const meanBytes = allBrokers.reduce((a, b) => a + b.diskUsedBytes, 0) / Math.max(1, allBrokers.length);

    const candidates = [];
    topics.forEach((t) => {
      t.partitions.forEach((p) => {
        if (p.replicas.includes(hotBroker.id)) {
          candidates.push({
            topic: t.name,
            partition: p.partition,
            replicas: p.replicas,
            replicaSizeBytes: Math.round(p.sizeBytes / Math.max(1, p.replicas.length))
          });
        }
      });
    });
    candidates.sort((a, b) => b.replicaSizeBytes - a.replicaSizeBytes);

    const entries = [];
    let bytesMoved = 0;

    for (const c of candidates) {
      if (entries.length >= maxMoves) break;
      const curHot = simBytes[hotBroker.id];
      if (curHot <= meanBytes * 1.05 && entries.length > 0) break;

      const otherRacks = new Set(c.replicas.filter((id) => id !== hotBroker.id).map((id) => brokerById[id]?.rack));
      const eligible = allBrokers.filter(
        (b) => b.id !== hotBroker.id && !c.replicas.includes(b.id) && (simBytes[b.id] + c.replicaSizeBytes) < curHot
      );

      const pick =
        eligible.filter((b) => b.rack === hotBroker.rack).sort((a, b) => simBytes[a.id] - simBytes[b.id])[0] ||
        eligible.filter((b) => !otherRacks.has(b.rack)).sort((a, b) => simBytes[a.id] - simBytes[b.id])[0] ||
        eligible.sort((a, b) => simBytes[a.id] - simBytes[b.id])[0];

      if (pick) {
        const newReplicas = c.replicas.map((id) => (id === hotBroker.id ? pick.id : id));
        entries.push({ topic: c.topic, partition: c.partition, replicas: newReplicas, log_dirs: newReplicas.map(() => "any") });
        simBytes[hotBroker.id] = Math.max(0, curHot - c.replicaSizeBytes);
        simBytes[pick.id] += c.replicaSizeBytes;
        bytesMoved += c.replicaSizeBytes;
      }
    }

    return {
      json: JSON.stringify({ version: 1, partitions: entries }, null, 2),
      bytesMoved,
      projectedBytesByBroker: simBytes
    };
  }

  function analyzeCluster(raw, cfg) {
    const costPerGb = cfg.storageCostPerGbMonthUsd ?? 0.05;
    const hotPct = cfg.brokerHotUsageThresholdPct ?? 75.0;
    const skewRatioThreshold = cfg.brokerDiskSkewRatioThreshold ?? 1.25;
    const estCost = (bytes) => round2((bytes / GB) * costPerGb);

    const rackById = {};
    raw.brokers.forEach((b) => { rackById[b.id] = b.rack || "unassigned"; });
    const allAzs = [...new Set(Object.values(rackById).filter((r) => r !== "unassigned"))].sort();

    const sizeByTp = {};
    const partCountByBroker = {};
    const leaderCountByBroker = {};

    raw.brokers.forEach((b) => {
      b.logDirs.forEach((d) => {
        Object.entries(d.replicaSizes).forEach(([k, sz]) => {
          sizeByTp[k] = (sizeByTp[k] || 0) + sz;
        });
      });
    });

    raw.topics.forEach((t) => {
      t.partitions.forEach((p) => {
        p.replicas.forEach((id) => { partCountByBroker[id] = (partCountByBroker[id] || 0) + 1; });
        if (p.leaderId != null) leaderCountByBroker[p.leaderId] = (leaderCountByBroker[p.leaderId] || 0) + 1;
      });
    });

    const usedByBroker = {};
    raw.brokers.forEach((b) => {
      usedByBroker[b.id] = b.logDirs.reduce((sum, d) => sum + Object.values(d.replicaSizes).reduce((a, c) => a + c, 0), 0);
    });
    const meanUsed = raw.brokers.length
      ? Object.values(usedByBroker).reduce((a, b) => a + b, 0) / raw.brokers.length
      : 0;

    const brokers = raw.brokers.map((b) => {
      const usedBytes = usedByBroker[b.id] || 0;
      const capBytes = b.logDirs.reduce((sum, d) => sum + (d.totalBytes || 0), 0) || raw.defaultBrokerDiskCapacityBytes;
      const usagePct = round2((usedBytes / Math.max(1, capBytes)) * 100);
      const skewRatio = meanUsed > 0 ? round2(usedBytes / meanUsed) : 1.0;
      const diskStatus =
        usagePct >= hotPct || skewRatio >= skewRatioThreshold
          ? "HOT"
          : usagePct >= hotPct * 0.8 || skewRatio >= 1.15
          ? "ELEVATED"
          : "NORMAL";

      const byTopic = {};
      b.logDirs.forEach((d) => {
        Object.entries(d.replicaSizes).forEach(([k, sz]) => {
          const [tName, pStr] = k.split("::");
          if (!byTopic[tName]) byTopic[tName] = { topic: tName, partitions: [], sizeBytes: 0 };
          byTopic[tName].partitions.push(Number(pStr));
          byTopic[tName].sizeBytes += sz;
        });
      });

      const topTopicsByDisk = Object.values(byTopic)
        .map((x) => ({ ...x, partitions: [...new Set(x.partitions)].sort((a, b) => a - b) }))
        .sort((a, b) => b.sizeBytes - a.sizeBytes)
        .slice(0, 8);

      return {
        id: b.id,
        host: b.host,
        port: b.port,
        rack: rackById[b.id],
        isController: raw.controllerId === b.id || raw.quorum.leaderId === b.id,
        diskUsedBytes: usedBytes,
        diskCapacityBytes: capBytes,
        diskUsagePct: usagePct,
        skewRatioVsMean: skewRatio,
        diskStatus,
        partitionCount: partCountByBroker[b.id] || 0,
        leaderCount: leaderCountByBroker[b.id] || 0,
        logDirs: b.logDirs.map((d) => ({
          path: d.path,
          usedBytes: Object.values(d.replicaSizes).reduce((a, c) => a + c, 0),
          capacityBytes: d.totalBytes,
          usableBytes: d.usableBytes,
          partitionCount: Object.keys(d.replicaSizes).length,
          error: d.error
        })),
        topTopicsByDisk
      };
    });

    const totalUsedBytes = brokers.reduce((a, b) => a + b.diskUsedBytes, 0);
    const totalCapacityBytes = brokers.reduce((a, b) => a + b.diskCapacityBytes, 0);
    const diskStats = {
      totalUsedBytes,
      totalCapacityBytes,
      avgUsagePct: brokers.length ? round2(brokers.reduce((a, b) => a + b.diskUsagePct, 0) / brokers.length) : 0,
      maxUsagePct: Math.max(0, ...brokers.map((b) => b.diskUsagePct)),
      minUsagePct: brokers.length ? Math.min(...brokers.map((b) => b.diskUsagePct)) : 0,
      skewRatioMaxToMean: Math.max(1, ...brokers.map((b) => b.skewRatioVsMean)),
      hotBrokers: brokers.filter((b) => b.diskStatus === "HOT").map((b) => b.id)
    };

    const topics = raw.topics.map((t) => {
      const rf = Math.max(0, ...t.partitions.map((p) => p.replicas.length));
      const expectedAzCount = allAzs.length ? Math.min(rf, allAzs.length) : 0;

      const partitions = t.partitions.map((p) => {
        const replicaRacks = p.replicas.map((id) => rackById[id] || "unassigned");
        const distinctRacks = [...new Set(replicaRacks.filter((r) => r !== "unassigned"))].sort();
        const preferredLeaderId = p.replicas[0] ?? null;
        const isOffline = p.leaderId == null || p.isr.length === 0;
        const isUnderReplicated = p.isr.length < p.replicas.length;
        const isPreferredLeaderImbalanced = preferredLeaderId != null && p.leaderId != null && p.leaderId !== preferredLeaderId;
        const isAzBalanced = expectedAzCount <= 1 || distinctRacks.length >= expectedAzCount;
        return {
          partition: p.partition,
          leaderId: p.leaderId,
          preferredLeaderId,
          replicas: p.replicas,
          isr: p.isr,
          replicaRacks,
          distinctRacks,
          isUnderReplicated,
          isOffline,
          isPreferredLeaderImbalanced,
          isAzBalanced,
          sizeBytes: sizeByTp[t.name + "::" + p.partition] || 0,
          lastWrittenAt: p.lastWrittenTimestampMs > 0 ? new Date(p.lastWrittenTimestampMs).toISOString() : null
        };
      });

      const totalSizeBytes = partitions.reduce((a, p) => a + p.sizeBytes, 0);
      const totalMessages = t.partitions.reduce((a, p) => a + Math.max(0, p.latestOffset - p.earliestOffset), 0);
      const maxTs = t.partitions.reduce((mx, p) => (p.lastWrittenTimestampMs > mx ? p.lastWrittenTimestampMs : mx), 0);
      const lastWrittenAt = maxTs > 0 ? new Date(maxTs).toISOString() : null;
      const fetchedMs = Date.parse(raw.fetchedAt) || Date.now();
      const daysSinceLastWrite = maxTs > 0 ? Math.max(0, Math.floor((fetchedMs - maxTs) / DAY_MS)) : null;
      const writeStalenessTag =
        daysSinceLastWrite == null
          ? null
          : daysSinceLastWrite >= 365
          ? "STALE_1Y"
          : daysSinceLastWrite >= 180
          ? "STALE_6M"
          : daysSinceLastWrite >= 30
          ? "STALE_30D"
          : null;
      const urpCount = partitions.filter((p) => p.isUnderReplicated).length;
      const offlineCount = partitions.filter((p) => p.isOffline).length;
      const prefImb = partitions.filter((p) => p.isPreferredLeaderImbalanced).length;
      const azImbParts = partitions.filter((p) => !p.isAzBalanced).length;

      const azSpread = [...new Set(partitions.flatMap((p) => p.distinctRacks))].sort();
      const missingAzs = allAzs.length && rf >= 2 ? allAzs.filter((z) => !azSpread.includes(z)) : [];
      const isAzBalanced = azImbParts === 0 && missingAzs.length === 0;

      const activeGroups = t.consumerGroups.filter((g) => g.state === "STABLE" || g.state === "REBALANCING").length;
      const totalGroups = t.consumerGroups.length;
      const totalLag = t.consumerGroups.reduce((a, g) => a + g.totalLag, 0);

      const usageStatus =
        activeGroups > 0
          ? "ACTIVE"
          : totalMessages === 0 && totalSizeBytes < MB
          ? "EMPTY"
          : totalGroups === 0
          ? "UNUSED"
          : "IDLE";

      const wasteFlags = [];
      if (usageStatus === "UNUSED") wasteFlags.push("NO_CONSUMERS");
      if (usageStatus === "IDLE") wasteFlags.push("IDLE_CONSUMERS");
      if (usageStatus === "EMPTY") wasteFlags.push("EMPTY_TOPIC");
      if (writeStalenessTag) wasteFlags.push(writeStalenessTag);
      if (!isAzBalanced && allAzs.length >= 2) wasteFlags.push("AZ_IMBALANCED");

      const retentionDays = t.retentionMs > 0 ? t.retentionMs / DAY_MS : -1;
      if (t.cleanupPolicy === "delete" && (t.retentionMs === -1 || retentionDays > 30) && totalSizeBytes > 5 * GB) {
        wasteFlags.push("HIGH_RETENTION");
      }
      const avgPartMb = partitions.length ? (totalSizeBytes / partitions.length) / MB : 0;
      if (partitions.length >= 12 && avgPartMb < 5.0) {
        wasteFlags.push("OVER_PARTITIONED");
      }
      if (t.compressionType.toLowerCase() === "uncompressed" && totalSizeBytes > 2 * GB) {
        wasteFlags.push("UNCOMPRESSED");
      }

      return {
        name: t.name,
        partitionCount: partitions.length,
        replicationFactor: rf,
        totalSizeBytes,
        totalMessages,
        minInSyncReplicas: t.minInSyncReplicas,
        retentionMs: t.retentionMs,
        retentionBytes: t.retentionBytes,
        cleanupPolicy: t.cleanupPolicy,
        compressionType: t.compressionType,
        underReplicatedPartitions: urpCount,
        offlinePartitions: offlineCount,
        preferredLeaderImbalanceCount: prefImb,
        activeConsumerGroups: activeGroups,
        totalConsumerGroups: totalGroups,
        totalConsumerLag: totalLag,
        consumerGroups: t.consumerGroups,
        azSpread,
        missingAzs,
        expectedAzCount,
        azImbalancedPartitions: azImbParts,
        isAzBalanced,
        usageStatus,
        lastWrittenAt,
        daysSinceLastWrite,
        writeStalenessTag,
        estimatedMonthlyCostUsd: estCost(totalSizeBytes),
        wasteFlags,
        partitions
      };
    }).sort((a, b) => b.totalSizeBytes - a.totalSizeBytes);

    // Recommendations
    const recs = [];
    const bs = raw.bootstrapServers.split(",")[0];
    let seq = 1;
    const nextId = (p) => `${raw.clusterId}-${p}-${seq++}`;

    if (raw.quorum.status === "NO_QUORUM" || raw.quorum.status === "DEGRADED") {
      recs.push({
        id: nextId("quorum"),
        clusterId: raw.clusterId,
        category: "QUORUM_RISK",
        severity: raw.quorum.status === "NO_QUORUM" ? "CRITICAL" : "HIGH",
        title: `KRaft Metadata Quorum ${raw.quorum.status.replace("_", " ")}`,
        summary: raw.quorum.notes.join(" ") || `KRaft voter replication lag detected (max lag ${raw.quorum.maxVoterLag}).`,
        affectedResource: "kraft-quorum",
        reclaimableBytes: 0,
        estimatedMonthlySavingsUsd: 0,
        evidence: {
          leaderId: String(raw.quorum.leaderId ?? "NONE"),
          leaderEpoch: String(raw.quorum.leaderEpoch),
          highWatermark: String(raw.quorum.highWatermark),
          maxVoterLag: String(raw.quorum.maxVoterLag)
        },
        remediation: {
          summary: "Inspect controller voter replication lag and disk/network I/O on lagging controller nodes.",
          dryRunCommands: [
            `kafka-metadata-quorum.sh --bootstrap-server ${bs} describe --status`,
            `kafka-metadata-quorum.sh --bootstrap-server ${bs} describe --replication`
          ],
          executionCommands: [
            "# Verify controller disk I/O & network health on lagging voters before performing controller failover."
          ],
          reassignmentJson: null,
          reassignmentFileName: null
        }
      });
    }

    topics.filter((t) => t.offlinePartitions > 0 || t.underReplicatedPartitions > 0).forEach((t) => {
      const isOffline = t.offlinePartitions > 0;
      const badParts = t.partitions.filter((p) => p.isUnderReplicated || p.isOffline).map((p) => p.partition);
      recs.push({
        id: nextId("urp"),
        clusterId: raw.clusterId,
        category: "URP_ALERT",
        severity: isOffline ? "CRITICAL" : "HIGH",
        title: isOffline
          ? `Offline partitions on '${t.name}' (${t.offlinePartitions} offline)`
          : `Under-replicated partitions on '${t.name}' (${t.underReplicatedPartitions} URPs)`,
        summary: `Partitions [${badParts.join(", ")}] have ISR < RF (${t.replicationFactor}). Producers with acks=all risk errors if ISR drops below min.insync.replicas (${t.minInSyncReplicas}).`,
        affectedResource: t.name,
        reclaimableBytes: 0,
        estimatedMonthlySavingsUsd: 0,
        evidence: {
          URPs: String(t.underReplicatedPartitions),
          offline: String(t.offlinePartitions),
          RF: String(t.replicationFactor),
          minISR: String(t.minInSyncReplicas)
        },
        remediation: {
          summary: "Inspect lagging follower brokers, replica fetcher threads, and broker health before re-electing leaders.",
          dryRunCommands: [
            `kafka-topics.sh --bootstrap-server ${bs} --describe --topic ${t.name} --under-replicated-partitions`,
            `kafka-topics.sh --bootstrap-server ${bs} --describe --topic ${t.name} --unavailable-partitions`
          ],
          executionCommands: [
            `kafka-leader-election.sh --bootstrap-server ${bs} --election-type preferred --all-topic-partitions`
          ],
          reassignmentJson: null,
          reassignmentFileName: null
        }
      });
    });

    if (allAzs.length >= 2) {
      topics.filter((t) => !t.isAzBalanced && t.replicationFactor >= 2).forEach((t) => {
        const planJson = planAzSpread(t, brokers);
        const fileName = `reassign-az-${t.name}.json`;
        recs.push({
          id: nextId("az"),
          clusterId: raw.clusterId,
          category: "AZ_IMBALANCE",
          severity: t.azSpread.length <= 1 ? "HIGH" : "MEDIUM",
          title: `Topic '${t.name}' is not spread across all AZs`,
          summary: `${t.azImbalancedPartitions}/${t.partitionCount} partitions fail to span ${t.expectedAzCount} distinct AZs. Active: ${t.azSpread.join(", ")}. Missing: ${t.missingAzs.join(", ") || "per-partition skew"}.`,
          affectedResource: t.name,
          reclaimableBytes: 0,
          estimatedMonthlySavingsUsd: 0,
          evidence: {
            imbalanced: `${t.azImbalancedPartitions}/${t.partitionCount} parts`,
            currentAzs: t.azSpread.join(", "),
            missingAzs: t.missingAzs.join(", ") || "partial"
          },
          remediation: {
            summary: "Reassign imbalanced partitions using the generated AZ-diverse plan with a 50 MB/s replication throttle.",
            dryRunCommands: [
              `kafka-reassign-partitions.sh --bootstrap-server ${bs} --reassignment-json-file ${fileName} --verify`
            ],
            executionCommands: [
              `kafka-reassign-partitions.sh --bootstrap-server ${bs} --reassignment-json-file ${fileName} --throttle 50000000 --execute`,
              `# Once verify reports all partitions complete, re-run verify to clear throttle:`,
              `kafka-reassign-partitions.sh --bootstrap-server ${bs} --reassignment-json-file ${fileName} --verify`
            ],
            reassignmentJson: planJson,
            reassignmentFileName: fileName
          }
        });
      });
    }

    brokers.filter((b) => b.diskStatus === "HOT").forEach((hot) => {
      const plan = planDiskRebalance(hot, brokers, topics);
      const fileName = `rebalance-disk-broker-${hot.id}.json`;
      const top = hot.topTopicsByDisk[0];
      const topStr = top ? `${top.topic} (${formatBytes(top.sizeBytes)})` : "n/a";
      recs.push({
        id: nextId("disk"),
        clusterId: raw.clusterId,
        category: "DISK_SKEW",
        severity: hot.diskUsagePct >= 85 ? "CRITICAL" : "HIGH",
        title: `Broker-${hot.id} (${hot.rack}) has elevated disk usage (${hot.diskUsagePct}%)`,
        summary: `Uses ${formatBytes(hot.diskUsedBytes)} (${hot.skewRatioVsMean}x cluster average). Heaviest contributor: ${topStr}. Rebalancing offloads ~${formatBytes(plan.bytesMoved)} while preserving AZ diversity.`,
        affectedResource: `broker-${hot.id}`,
        reclaimableBytes: 0,
        estimatedMonthlySavingsUsd: 0,
        evidence: {
          usage: `${hot.diskUsagePct}%`,
          skew: `${hot.skewRatioVsMean}x avg`,
          rack: hot.rack,
          offload: formatBytes(plan.bytesMoved)
        },
        remediation: {
          summary: `Move heaviest partition replicas off Broker-${hot.id} to lower-utilization brokers in matching AZs.`,
          dryRunCommands: [
            `kafka-log-dirs.sh --bootstrap-server ${bs} --describe --broker-list ${hot.id}`,
            `kafka-reassign-partitions.sh --bootstrap-server ${bs} --reassignment-json-file ${fileName} --verify`
          ],
          executionCommands: [
            `kafka-reassign-partitions.sh --bootstrap-server ${bs} --reassignment-json-file ${fileName} --throttle 50000000 --execute`,
            `kafka-reassign-partitions.sh --bootstrap-server ${bs} --reassignment-json-file ${fileName} --verify`
          ],
          reassignmentJson: plan.json,
          reassignmentFileName: fileName
        }
      });
    });

    const staleHumanLabel = (tag) =>
      tag === "STALE_1Y" ? "> 1 year" : tag === "STALE_6M" ? "> 6 months" : tag === "STALE_30D" ? "> 30 days" : null;

    topics.filter((t) => t.usageStatus !== "ACTIVE" || t.writeStalenessTag != null).forEach((t) => {
      const reclaimable = t.totalSizeBytes;
      const savings = estCost(reclaimable);
      const staleLabel = staleHumanLabel(t.writeStalenessTag);
      const lastWrittenDate = t.lastWrittenAt ? t.lastWrittenAt.slice(0, 10) : "Never";
      const sev =
        reclaimable >= 100 * GB || (t.writeStalenessTag === "STALE_1Y" && reclaimable >= 10 * GB)
          ? "HIGH"
          : reclaimable >= 10 * GB || t.writeStalenessTag === "STALE_1Y" || t.writeStalenessTag === "STALE_6M"
          ? "MEDIUM"
          : "LOW";
      const staleSuffix = staleLabel && t.daysSinceLastWrite != null ? ` — no writes in ${t.daysSinceLastWrite}d (${staleLabel})` : "";
      const title =
        t.usageStatus === "UNUSED"
          ? `Unused topic '${t.name}' has zero consumer groups${staleSuffix}`
          : t.usageStatus === "IDLE"
          ? `Idle topic '${t.name}' has only inactive/empty consumer groups${staleSuffix}`
          : t.usageStatus === "EMPTY"
          ? `Empty topic '${t.name}' holds 0 messages (${t.partitionCount} partitions)`
          : `Stale topic '${t.name}' has not been written to in ${t.daysSinceLastWrite}d (${staleLabel})`;
      const summary =
        t.usageStatus === "ACTIVE"
          ? `Last written on ${lastWrittenDate} (${t.daysSinceLastWrite} days ago; ${staleLabel}). Consumes ${formatBytes(reclaimable)} across ${t.partitionCount} partitions (RF=${t.replicationFactor}). Although ${t.activeConsumerGroups} consumer group(s) remain subscribed, no new records have been produced recently.`
          : `Status: ${t.usageStatus}.${t.lastWrittenAt ? ` Last written ${lastWrittenDate} (${t.daysSinceLastWrite}d ago).` : ""} Consumes ${formatBytes(reclaimable)} across ${t.partitionCount} partitions (RF=${t.replicationFactor}) with 0 active consumers. Verify no direct-assign Spark/Flink readers before shrinking retention or deleting.`;
      const evidence = {
        usageStatus: t.usageStatus,
        lastWritten: lastWrittenDate,
        activeConsumerGroups: String(t.activeConsumerGroups),
        storageUsed: formatBytes(reclaimable),
        storedMessages: String(t.totalMessages)
      };
      if (staleLabel && t.daysSinceLastWrite != null) {
        evidence.staleWindow = `${staleLabel} (${t.daysSinceLastWrite}d)`;
      }
      recs.push({
        id: nextId("unused"),
        clusterId: raw.clusterId,
        category: "UNUSED_TOPIC",
        severity: sev,
        title,
        summary,
        affectedResource: t.name,
        reclaimableBytes: reclaimable,
        estimatedMonthlySavingsUsd: savings,
        evidence,
        remediation: {
          summary: "Soft-decommission by reducing retention.ms to 24h, monitor for alerts, then delete after owner sign-off.",
          dryRunCommands: [
            `kafka-topics.sh --bootstrap-server ${bs} --describe --topic ${t.name}`,
            `kafka-get-offsets.sh --bootstrap-server ${bs} --topic ${t.name} --time -3`
          ],
          executionCommands: [
            `# Step 1 (soft-decommission): trim retention to 24h`,
            `kafka-configs.sh --bootstrap-server ${bs} --entity-type topics --entity-name ${t.name} --alter --add-config retention.ms=86400000`,
            `# Step 2 (after owner approval): delete unused topic`,
            `kafka-topics.sh --bootstrap-server ${bs} --delete --topic ${t.name}`
          ],
          reassignmentJson: null,
          reassignmentFileName: null
        }
      });
    });

    topics.filter((t) => t.usageStatus === "ACTIVE").forEach((t) => {
      if (t.wasteFlags.includes("HIGH_RETENTION")) {
        const retDays = t.retentionMs === -1 ? -1 : Math.round(t.retentionMs / DAY_MS);
        const frac = retDays <= 0 ? 0.7 : Math.min(0.85, Math.max(0.25, (retDays - 14) / retDays));
        const reclaimable = Math.round(t.totalSizeBytes * frac);
        recs.push({
          id: nextId("retention"),
          clusterId: raw.clusterId,
          category: "RETENTION_WASTE",
          severity: reclaimable >= 200 * GB ? "HIGH" : "MEDIUM",
          title: `Excessive retention on '${t.name}' (${retDays < 0 ? "infinite" : retDays + "d"})`,
          summary: `Active topic retains ${formatBytes(t.totalSizeBytes)}. Trimming retention.ms to 14d (or offloading cold data to Tiered Storage) can reclaim ~${formatBytes(reclaimable)}.`,
          affectedResource: t.name,
          reclaimableBytes: reclaimable,
          estimatedMonthlySavingsUsd: estCost(reclaimable),
          evidence: {
            retention: retDays < 0 ? "infinite" : retDays + " days",
            suggested: "14 days",
            reclaimable: formatBytes(reclaimable)
          },
          remediation: {
            summary: "Lower retention.ms to 14d (1209600000 ms) or enable Kafka Tiered Storage (KIP-405).",
            dryRunCommands: [
              `kafka-configs.sh --bootstrap-server ${bs} --entity-type topics --entity-name ${t.name} --describe`
            ],
            executionCommands: [
              `kafka-configs.sh --bootstrap-server ${bs} --entity-type topics --entity-name ${t.name} --alter --add-config retention.ms=1209600000`
            ],
            reassignmentJson: null,
            reassignmentFileName: null
          }
        });
      }
      if (t.wasteFlags.includes("UNCOMPRESSED")) {
        const reclaimable = Math.round(t.totalSizeBytes * 0.55);
        recs.push({
          id: nextId("compression"),
          clusterId: raw.clusterId,
          category: "RETENTION_WASTE",
          severity: "MEDIUM",
          title: `Uncompressed high-volume topic '${t.name}' (${formatBytes(t.totalSizeBytes)})`,
          summary: "compression.type=uncompressed wastes broker disk and cross-AZ replication bandwidth. Enabling zstd/lz4 typically cuts disk footprint by ~55%.",
          affectedResource: t.name,
          reclaimableBytes: reclaimable,
          estimatedMonthlySavingsUsd: estCost(reclaimable),
          evidence: {
            compression: t.compressionType,
            currentSize: formatBytes(t.totalSizeBytes),
            estReduction: "~55%"
          },
          remediation: {
            summary: "Enable zstd (best compression ratio) or lz4 (lowest CPU overhead) at topic and producer level.",
            dryRunCommands: [
              `kafka-configs.sh --bootstrap-server ${bs} --entity-type topics --entity-name ${t.name} --describe`
            ],
            executionCommands: [
              `kafka-configs.sh --bootstrap-server ${bs} --entity-type topics --entity-name ${t.name} --alter --add-config compression.type=zstd`
            ],
            reassignmentJson: null,
            reassignmentFileName: null
          }
        });
      }
      if (t.wasteFlags.includes("OVER_PARTITIONED")) {
        const avgMb = round2((t.totalSizeBytes / Math.max(1, t.partitionCount)) / MB);
        recs.push({
          id: nextId("overpart"),
          clusterId: raw.clusterId,
          category: "OVER_PROVISIONED",
          severity: "LOW",
          title: `Over-partitioned topic '${t.name}' (${t.partitionCount} partitions, ${avgMb} MB avg)`,
          summary: `Allocates ${t.partitionCount * t.replicationFactor} replicas for ${formatBytes(t.totalSizeBytes)}. Excess partitions add KRaft metadata overhead and lengthen controller failover.`,
          affectedResource: t.name,
          reclaimableBytes: 0,
          estimatedMonthlySavingsUsd: 0,
          evidence: {
            partitions: String(t.partitionCount),
            avgSize: `${avgMb} MB/part`,
            replicas: String(t.partitionCount * t.replicationFactor)
          },
          remediation: {
            summary: "Migrate to a right-sized topic (e.g. 3–6 partitions) on next schema/version rollout.",
            dryRunCommands: [
              `kafka-topics.sh --bootstrap-server ${bs} --describe --topic ${t.name}`
            ],
            executionCommands: [
              "# Kafka cannot shrink partition counts in-place; provision a v2 topic with 6 partitions."
            ],
            reassignmentJson: null,
            reassignmentFileName: null
          }
        });
      }
    });

    const sevOrder = { CRITICAL: 0, HIGH: 1, MEDIUM: 2, LOW: 3 };
    recs.sort((a, b) => (sevOrder[a.severity] - sevOrder[b.severity]) || (b.reclaimableBytes - a.reclaimableBytes));

    const totalUrps = topics.reduce((a, t) => a + t.underReplicatedPartitions, 0);
    const totalOffline = topics.reduce((a, t) => a + t.offlinePartitions, 0);
    const azViolationCount = topics.filter((t) => !t.isAzBalanced && allAzs.length >= 2).length;
    const unusedTopicCount = topics.filter((t) => t.usageStatus !== "ACTIVE" || t.writeStalenessTag != null).length;
    const reclaimableBytes = Math.min(totalUsedBytes, recs.reduce((a, r) => a + r.reclaimableBytes, 0));
    const estimatedMonthlySavingsUsd = round2(recs.reduce((a, r) => a + r.estimatedMonthlySavingsUsd, 0));

    const health =
      raw.quorum.status === "NO_QUORUM" || totalOffline > 0
        ? "CRITICAL"
        : totalUrps > 0 || raw.quorum.status === "DEGRADED" || diskStats.maxUsagePct >= 85 || diskStats.hotBrokers.length > 0 || azViolationCount > 0
        ? "DEGRADED"
        : "HEALTHY";

    const summaryObj = {
      id: raw.clusterId,
      name: raw.clusterName,
      environment: raw.environment,
      region: raw.region,
      bootstrapServers: raw.bootstrapServers,
      health,
      quorumStatus: raw.quorum.status,
      metadataMode: raw.quorum.mode || "KRAFT",
      brokerCount: brokers.length,
      availabilityZones: allAzs,
      topicCount: topics.length,
      partitionCount: topics.reduce((a, t) => a + t.partitionCount, 0),
      underReplicatedPartitions: totalUrps,
      offlinePartitions: totalOffline,
      azViolationCount,
      hotBrokerCount: diskStats.hotBrokers.length,
      unusedTopicCount,
      maxBrokerDiskPct: diskStats.maxUsagePct,
      totalStorageBytes: totalUsedBytes,
      reclaimableBytes,
      estimatedMonthlySavingsUsd,
      recommendationCount: recs.length,
      fetchedAt: raw.fetchedAt,
      loadState: "READY",
      refreshing: false
    };

    const topicFacets = {
      total: topics.length,
      urpOrOffline: topics.filter((t) => t.underReplicatedPartitions > 0 || t.offlinePartitions > 0).length,
      azImbalanced: topics.filter((t) => !t.isAzBalanced).length,
      unusedOrStale: topics.filter((t) => t.usageStatus !== "ACTIVE" || t.writeStalenessTag != null).length,
      stale30d: topics.filter((t) => t.daysSinceLastWrite != null && t.daysSinceLastWrite >= 30).length,
      stale6m: topics.filter((t) => t.daysSinceLastWrite != null && t.daysSinceLastWrite >= 180).length,
      stale1y: topics.filter((t) => t.daysSinceLastWrite != null && t.daysSinceLastWrite >= 365).length,
      hasWasteFlags: topics.filter((t) => t.wasteFlags.length > 0).length
    };

    // Build realistic 7-day history (15 points, 12h interval) matching Kotlin ClusterHistoryPoint / BrokerDiskHistoryPoint
    const nowMs = Date.parse(raw.fetchedAt) || Date.now();
    const history = [];
    const brokerHistory = {};
    brokers.forEach((b) => { brokerHistory[b.id] = []; });

    const steps = 14;
    for (let i = steps; i >= 0; i--) {
      const tsIso = new Date(nowMs - i * 12 * 3_600_000).toISOString();
      const progress = (steps - i) / steps;
      const storageFactor = i === 0 ? 1.0 : 0.84 + 0.16 * progress + (i % 3 === 0 ? 0.012 : -0.006);
      const wasteFactor = i === 0 ? 1.0 : 0.72 + 0.28 * progress + (i % 4 === 0 ? 0.015 : 0);
      const hTotal = Math.max(0, Math.round(totalUsedBytes * storageFactor));
      const hReclaim = Math.min(hTotal, Math.max(0, Math.round(reclaimableBytes * wasteFactor)));
      history.push({
        clusterId: raw.clusterId,
        recordedAt: tsIso,
        health,
        quorumStatus: raw.quorum.status,
        maxVoterLag: raw.quorum.maxVoterLag || 0,
        brokerCount: brokers.length,
        topicCount: topics.length,
        partitionCount: summaryObj.partitionCount,
        urpCount: i === 0 ? totalUrps : (i % 5 === 0 ? totalUrps : Math.max(0, totalUrps - 1)),
        offlinePartitionCount: totalOffline,
        azViolationCount,
        hotBrokerCount: diskStats.hotBrokers.length,
        unusedTopicCount,
        totalStorageBytes: hTotal,
        reclaimableBytes: hReclaim,
        estimatedMonthlySavingsUsd: round2(estimatedMonthlySavingsUsd * wasteFactor),
        maxBrokerDiskPct: round2(diskStats.maxUsagePct * storageFactor),
        avgBrokerDiskPct: round2(diskStats.avgUsagePct * storageFactor),
        diskSkewRatio: diskStats.skewRatioMaxToMean
      });
      brokers.forEach((b) => {
        const bf = i === 0 ? 1.0 : 0.84 + 0.16 * progress;
        brokerHistory[b.id].push({
          clusterId: raw.clusterId,
          brokerId: b.id,
          recordedAt: tsIso,
          diskUsedBytes: Math.max(0, Math.round(b.diskUsedBytes * bf)),
          diskUsagePct: round2(b.diskUsagePct * bf),
          partitionCount: b.partitionCount,
          leaderCount: b.leaderCount
        });
      });
    }

    return {
      summary: summaryObj,
      quorum: raw.quorum,
      brokers,
      topics,
      recommendations: recs,
      diskStats,
      topTopicsBySize: topics.slice(0, 7),
      topRecommendations: recs.slice(0, 5),
      topicFacets,
      history,
      brokerHistory
    };
  }

  function makeLoadingSnapshot(raw) {
    return {
      summary: {
        id: raw.clusterId,
        name: raw.clusterName,
        environment: raw.environment,
        region: raw.region,
        bootstrapServers: raw.bootstrapServers,
        health: "LOADING",
        quorumStatus: "UNKNOWN",
        metadataMode: raw.quorum?.mode || "KRAFT",
        brokerCount: 0,
        availabilityZones: [],
        topicCount: 0,
        partitionCount: 0,
        underReplicatedPartitions: 0,
        offlinePartitions: 0,
        azViolationCount: 0,
        hotBrokerCount: 0,
        unusedTopicCount: 0,
        maxBrokerDiskPct: 0,
        totalStorageBytes: 0,
        reclaimableBytes: 0,
        estimatedMonthlySavingsUsd: 0,
        recommendationCount: 0,
        fetchedAt: new Date().toISOString(),
        loadState: "LOADING",
        refreshing: true
      },
      quorum: { status: "UNKNOWN", mode: "LOADING", leaderId: null, leaderEpoch: 0, highWatermark: 0, voters: [], observers: [], maxVoterLag: 0, notes: ["Inspecting cluster telemetry…"] },
      brokers: [],
      topics: [],
      recommendations: [],
      diskStats: { totalUsedBytes: 0, totalCapacityBytes: 0, avgUsagePct: 0, maxUsagePct: 0, minUsagePct: 0, skewRatioMaxToMean: 1, hotBrokers: [] }
    };
  }

  function assembleOverview(summaries, cfg = {}) {
    const ready = summaries.filter((s) => s.loadState !== "LOADING");
    const loadingCount = summaries.filter((s) => s.loadState === "LOADING").length;
    return {
      generatedAt: new Date().toISOString(),
      clusterCount: summaries.length,
      readyClusters: ready.length,
      loadingClusters: loadingCount,
      maxConcurrentInspections: cfg.maxConcurrentInspections ?? 5,
      healthyClusters: ready.filter((s) => s.health === "HEALTHY").length,
      degradedClusters: ready.filter((s) => s.health === "DEGRADED").length,
      criticalClusters: ready.filter((s) => s.health === "CRITICAL" || s.health === "UNREACHABLE").length,
      totalBrokers: ready.reduce((a, s) => a + s.brokerCount, 0),
      totalTopics: ready.reduce((a, s) => a + s.topicCount, 0),
      totalPartitions: ready.reduce((a, s) => a + s.partitionCount, 0),
      totalUnderReplicatedPartitions: ready.reduce((a, s) => a + s.underReplicatedPartitions, 0),
      totalOfflinePartitions: ready.reduce((a, s) => a + s.offlinePartitions, 0),
      totalAzViolations: ready.reduce((a, s) => a + s.azViolationCount, 0),
      totalHotBrokers: ready.reduce((a, s) => a + s.hotBrokerCount, 0),
      totalUnusedTopics: ready.reduce((a, s) => a + s.unusedTopicCount, 0),
      totalStorageBytes: ready.reduce((a, s) => a + s.totalStorageBytes, 0),
      totalReclaimableBytes: ready.reduce((a, s) => a + s.reclaimableBytes, 0),
      estimatedMonthlySavingsUsd: round2(ready.reduce((a, s) => a + s.estimatedMonthlySavingsUsd, 0)),
      storageCostPerGbMonthUsd: cfg.storageCostPerGbMonthUsd ?? 0.05,
      clusters: summaries
    };
  }

  function buildDemoState(cfg = {}) {
    const rawList = rawDemoClusters();
    const snapshots = {};
    const summaries = [];

    rawList.forEach((raw) => {
      const snap = analyzeCluster(raw, cfg);
      snapshots[raw.clusterId] = snap;
      summaries.push(snap.summary);
    });

    return { overview: assembleOverview(summaries, cfg), snapshots };
  }

  /**
   * Simulates bounded parallel loading (default 5 concurrent workers) in Standalone Demo mode,
   * invoking onUpdate({ overview, snapshots }) immediately with LOADING placeholders and then
   * incrementally as each cluster completes. Returns a cancel() function.
   */
  function startProgressiveDemoLoad(cfg = {}, onUpdate) {
    const rawList = rawDemoClusters();
    const maxConcurrent = cfg.maxConcurrentInspections ?? 5;
    const delays = [280, 520, 760, 1020, 1280, 480, 390, 710];
    const snapshots = {};
    const timers = [];
    let cancelled = false;

    rawList.forEach((raw) => {
      snapshots[raw.clusterId] = makeLoadingSnapshot(raw);
    });

    const emit = () => {
      if (cancelled) return;
      const summaries = rawList.map((r) => snapshots[r.clusterId].summary);
      onUpdate({ overview: assembleOverview(summaries, cfg), snapshots: { ...snapshots } });
    };

    emit();

    let nextIdx = 0;
    const launchNext = () => {
      if (cancelled || nextIdx >= rawList.length) return;
      const idx = nextIdx++;
      const raw = rawList[idx];
      const delayMs = delays[idx % delays.length];
      const t = setTimeout(() => {
        if (cancelled) return;
        snapshots[raw.clusterId] = analyzeCluster(raw, cfg);
        emit();
        launchNext();
      }, delayMs);
      timers.push(t);
    };

    for (let w = 0; w < Math.min(maxConcurrent, rawList.length); w++) {
      launchNext();
    }

    return () => {
      cancelled = true;
      timers.forEach((t) => clearTimeout(t));
    };
  }

  global.QuorumLensMock = {
    buildDemoState,
    startProgressiveDemoLoad,
    planAzSpread,
    planDiskRebalance,
    formatBytes
  };
})(window);
