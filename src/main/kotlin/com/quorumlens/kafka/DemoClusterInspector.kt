package com.quorumlens.kafka

import com.quorumlens.model.ConsumerGroupSummary
import com.quorumlens.model.Environment
import com.quorumlens.model.QuorumNode
import com.quorumlens.model.QuorumState
import com.quorumlens.model.QuorumStatus
import com.quorumlens.model.RawBroker
import com.quorumlens.model.RawClusterTelemetry
import com.quorumlens.model.RawLogDir
import com.quorumlens.model.RawPartition
import com.quorumlens.model.RawTopic
import com.quorumlens.model.TopicPartitionKey
import com.quorumlens.model.ZooKeeperNodeStatus
import java.time.Instant

/**
 * Built-in multi-cluster demo telemetry provider for local development and evaluation without live brokers.
 * Exercises every QuorumLens detector: KRaft quorum lag, URPs, AZ imbalance, broker disk skew, and topic waste.
 */
object DemoClusters {
    private const val MB = 1024L * 1024L
    private const val GB = 1024L * MB
    private const val DAY_MS = 86_400_000L

    fun allInspectors(simulateLatency: Boolean = false): List<ClusterInspector> {
        fun delay(ms: Long) = if (simulateLatency) ms else 0L
        return listOf(
            StaticDemoInspector("prod-us-east-orders", "Prod US-East Orders", Environment.PROD, "us-east-1", "b-1.orders.kafka.internal:9096,b-2.orders.kafka.internal:9096", delay(350)) { prodOrders() },
            StaticDemoInspector("prod-eu-west-payments", "Prod EU-West Payments", Environment.PROD, "eu-west-1", "b-1.payments.eu.kafka.internal:9096,b-2.payments.eu.kafka.internal:9096", delay(650)) { prodPayments() },
            StaticDemoInspector("prod-us-west-billing", "Prod US-West Billing (3.9 ZK)", Environment.PROD, "us-west-2", "b-1.billing.kafka.internal:9096,b-2.billing.kafka.internal:9096", delay(950)) { prodBilling() },
            StaticDemoInspector("prod-ap-southeast-search", "Prod AP-SE Search", Environment.PROD, "ap-southeast-1", "b-1.search.ap.kafka.internal:9096,b-2.search.ap.kafka.internal:9096", delay(1250)) { prodSearch() },
            StaticDemoInspector("staging-analytics", "Staging Analytics", Environment.STAGING, "us-west-2", "b-1.analytics.stg.kafka.internal:9094,b-2.analytics.stg.kafka.internal:9094", delay(1500)) { stagingAnalytics() },
            StaticDemoInspector("staging-notifications", "Staging Notifications (3.9 ZK)", Environment.STAGING, "us-east-1", "b-1.notify.stg.kafka.internal:9094,b-2.notify.stg.kafka.internal:9094", delay(600)) { stagingNotifications() },
            StaticDemoInspector("dev-sandbox", "Dev Sandbox", Environment.DEV, "us-east-1", "localhost:19092,localhost:29092,localhost:39092", delay(500)) { devSandbox() },
            StaticDemoInspector("dev-ml-pipelines", "Dev ML Pipelines", Environment.DEV, "us-west-2", "b-1.ml.dev.kafka.internal:9092,b-2.ml.dev.kafka.internal:9092", delay(850)) { devMlPipelines() }
        )
    }

    private class StaticDemoInspector(
        override val clusterId: String,
        override val clusterName: String,
        override val environment: Environment,
        override val region: String,
        override val bootstrapServers: String,
        private val simulatedDelayMs: Long,
        private val supplier: () -> RawClusterTelemetry
    ) : ClusterInspector {
        override fun inspect(): RawClusterTelemetry {
            if (simulatedDelayMs > 0L) {
                try { Thread.sleep(simulatedDelayMs) } catch (_: InterruptedException) {
                    Thread.currentThread().interrupt()
                }
            }
            return applyDemoWriteTimestamps(supplier())
        }
    }

    private val demoWriteAgeDaysByTopic: Map<String, Long> = mapOf(
        "orders.events.v2" to 0L,
        "clickstream.raw.ingested" to 0L,
        "inventory.reservations.v1" to 0L,
        "orders.legacy.v1.deprecated" to 215L,     // > 6 months (STALE_6M)
        "promo.campaign.audit.2025" to 47L,        // > 30 days (STALE_30D)
        "shipping.carrier.rates" to 39L,           // > 30 days (STALE_30D) with active consumer
        "payments.ledger.entries" to 0L,
        "payments.webhooks.outbound" to 0L,
        "payments.fx.quotes" to 0L,
        "billing.invoices.generated" to 0L,
        "billing.legacy.exports.2024" to 412L,     // > 1 year (STALE_1Y)
        "search.catalog.updates" to 0L,
        "search.suggestions.v1" to 1L,
        "telemetry.app.spans" to 0L,
        "ml.feature.snapshots" to 198L,            // > 6 months (STALE_6M)
        "loadtest.q3.replay.scratch" to 385L,      // > 1 year (STALE_1Y)
        "notifications.email.dispatch" to 0L,
        "notifications.sms.retry.old" to 240L,     // > 6 months (STALE_6M)
        "dev.orders.smoke" to 2L,
        "ml.embeddings.training.v2" to 62L         // > 30 days (STALE_30D)
    )

    private fun applyDemoWriteTimestamps(telemetry: RawClusterTelemetry): RawClusterTelemetry {
        val nowMs = telemetry.fetchedAt.toEpochMilli()
        val stampedTopics = telemetry.topics.map { topic ->
            val ageDays = demoWriteAgeDaysByTopic[topic.name]
            val stampedParts = topic.partitions.map { p ->
                val hasMessages = p.latestOffset > p.earliestOffset
                if (!hasMessages || p.lastWrittenTimestampMs != null) {
                    p
                } else {
                    val baseAgeMs = (ageDays ?: 0L) * DAY_MS
                    // Vary slightly per partition so partition 0 holds the max record timestamp
                    val partitionOffsetMs = if (ageDays == null || ageDays == 0L) {
                        (p.partition + 1) * 120_000L // a few minutes ago
                    } else {
                        p.partition * 3_600_000L // staggered by hours across partitions
                    }
                    p.copy(lastWrittenTimestampMs = nowMs - baseAgeMs - partitionOffsetMs)
                }
            }
            topic.copy(partitions = stampedParts)
        }
        return telemetry.copy(topics = stampedTopics)
    }

    private fun prodOrders(): RawClusterTelemetry {
        val now = Instant.now()
        val capacity = 2000L * GB
        val brokerRacks = mapOf(
            1 to "us-east-1a",
            2 to "us-east-1b",
            3 to "us-east-1c",
            4 to "us-east-1a",
            5 to "us-east-1b",
            6 to "us-east-1c"
        )

        val topics = listOf(
            // Healthy high-throughput core topic
            RawTopic(
                name = "orders.events.v2",
                minInSyncReplicas = 2,
                retentionMs = 7 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "zstd",
                partitions = (0 until 12).map { p ->
                    val r0 = (p % 6) + 1
                    val r1 = ((p + 1) % 6) + 1
                    val r2 = ((p + 2) % 6) + 1
                    RawPartition(p, r0, listOf(r0, r1, r2), listOf(r0, r1, r2), 1_200_000L, 48_500_000L)
                },
                consumerGroups = listOf(
                    ConsumerGroupSummary("fulfillment-service", "STABLE", 12, 142),
                    ConsumerGroupSummary("billing-projector", "STABLE", 6, 18),
                    ConsumerGroupSummary("fraud-scorer", "STABLE", 12, 64)
                )
            ),
            // URP incident + heavy broker-1 skew + uncompressed
            RawTopic(
                name = "clickstream.raw.ingested",
                minInSyncReplicas = 2,
                retentionMs = 90 * DAY_MS, // High retention waste!
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "uncompressed", // Compression waste!
                partitions = (0 until 8).map { p ->
                    val replicas = when {
                        p < 5 -> listOf(1, 2, 3) // Heavily skewed onto broker-1!
                        else -> listOf(1, 5, 6)
                    }
                    val isr = if (p == 2 || p == 5) listOf(1, replicas[1]) else replicas // 2 URPs!
                    RawPartition(p, 1, replicas, isr, 5_000_000L, 320_000_000L)
                },
                consumerGroups = listOf(
                    ConsumerGroupSummary("clickstream-lakehouse-sink", "STABLE", 8, 12_400)
                )
            ),
            // AZ imbalanced topic: all replicas stuck in us-east-1a & us-east-1b (missing us-east-1c)
            RawTopic(
                name = "inventory.reservations.v1",
                minInSyncReplicas = 2,
                retentionMs = 14 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "lz4",
                partitions = (0 until 6).map { p ->
                    val replicas = if (p % 2 == 0) listOf(1, 4, 2) else listOf(2, 5, 1) // Never touches 3 or 6 (1c)!
                    RawPartition(p, replicas.first(), replicas, replicas, 100_000L, 4_200_000L)
                },
                consumerGroups = listOf(
                    ConsumerGroupSummary("warehouse-allocator", "STABLE", 6, 0)
                )
            ),
            // Unused zombie topic from legacy migration burning huge disk
            RawTopic(
                name = "orders.legacy.v1.deprecated",
                minInSyncReplicas = 2,
                retentionMs = 60 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "gzip",
                partitions = (0 until 6).map { p ->
                    val replicas = listOf(1, 2, 3)
                    RawPartition(p, 1, replicas, replicas, 0L, 84_000_000L)
                },
                consumerGroups = emptyList()
            ),
            // Idle topic with only DEAD/EMPTY consumer groups
            RawTopic(
                name = "promo.campaign.audit.2025",
                minInSyncReplicas = 2,
                retentionMs = 30 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "lz4",
                partitions = (0 until 4).map { p ->
                    val replicas = listOf((p % 3) + 1, ((p + 1) % 3) + 1, ((p + 2) % 3) + 1)
                    RawPartition(p, replicas.first(), replicas, replicas, 0L, 19_000_000L)
                },
                consumerGroups = listOf(
                    ConsumerGroupSummary("promo-backfill-job", "EMPTY", 0, 812_000)
                )
            ),
            // Over-partitioned low-volume config topic
            RawTopic(
                name = "shipping.carrier.rates",
                minInSyncReplicas = 2,
                retentionMs = 7 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "compact",
                compressionType = "lz4",
                partitions = (0 until 24).map { p ->
                    val r0 = (p % 6) + 1
                    val r1 = ((p + 1) % 6) + 1
                    val r2 = ((p + 2) % 6) + 1
                    RawPartition(p, r0, listOf(r0, r1, r2), listOf(r0, r1, r2), 0L, 4_500L)
                },
                consumerGroups = listOf(
                    ConsumerGroupSummary("checkout-rate-cache", "STABLE", 4, 0)
                )
            )
        )

        val sizePerReplica = mapOf(
            "orders.events.v2" to 22L * GB,
            "clickstream.raw.ingested" to 118L * GB,
            "inventory.reservations.v1" to 14L * GB,
            "orders.legacy.v1.deprecated" to 68L * GB,
            "promo.campaign.audit.2025" to 24L * GB,
            "shipping.carrier.rates" to 1L * MB
        )

        val brokers = buildBrokersFromTopics(brokerRacks, capacity, topics, sizePerReplica)

        val quorum = QuorumState(
            status = QuorumStatus.HEALTHY,
            mode = "KRAFT",
            leaderId = 101,
            leaderEpoch = 14L,
            highWatermark = 9_482_110L,
            voters = listOf(
                QuorumNode(101, "LEADER", "us-east-1a", 9_482_110L, 0L, 0L, 0L, true),
                QuorumNode(102, "VOTER", "us-east-1b", 9_482_110L, 0L, 110L, 145L, true),
                QuorumNode(103, "VOTER", "us-east-1c", 9_482_108L, 2L, 125L, 180L, true)
            ),
            observers = listOf(
                QuorumNode(1, "OBSERVER", "us-east-1a", 9_482_105L, 5L, 210L, 260L, true),
                QuorumNode(2, "OBSERVER", "us-east-1b", 9_482_107L, 3L, 190L, 220L, true),
                QuorumNode(3, "OBSERVER", "us-east-1c", 9_482_100L, 10L, 240L, 310L, true),
                QuorumNode(4, "OBSERVER", "us-east-1a", 9_482_109L, 1L, 175L, 195L, true),
                QuorumNode(5, "OBSERVER", "us-east-1b", 9_482_106L, 4L, 200L, 240L, true),
                QuorumNode(6, "OBSERVER", "us-east-1c", 9_482_104L, 6L, 220L, 275L, true)
            ),
            maxVoterLag = 2L
        )

        return RawClusterTelemetry(
            clusterId = "prod-us-east-orders",
            clusterName = "Prod US-East Orders",
            environment = Environment.PROD,
            region = "us-east-1",
            bootstrapServers = "b-1.orders.kafka.internal:9096,b-2.orders.kafka.internal:9096",
            fetchedAt = now,
            defaultBrokerDiskCapacityBytes = capacity,
            controllerId = 101,
            brokers = brokers,
            quorum = quorum,
            topics = topics
        )
    }

    private fun prodPayments(): RawClusterTelemetry {
        val now = Instant.now()
        val capacity = 1000L * GB
        val brokerRacks = mapOf(
            1 to "eu-west-1a",
            2 to "eu-west-1b",
            3 to "eu-west-1c"
        )

        val topics = listOf(
            RawTopic(
                name = "payments.ledger.entries",
                minInSyncReplicas = 2,
                retentionMs = 30 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "zstd",
                partitions = (0 until 9).map { p ->
                    val r0 = (p % 3) + 1
                    val r1 = ((p + 1) % 3) + 1
                    val r2 = ((p + 2) % 3) + 1
                    RawPartition(p, r0, listOf(r0, r1, r2), listOf(r0, r1, r2), 500_000L, 22_000_000L)
                },
                consumerGroups = listOf(
                    ConsumerGroupSummary("ledger-settlement-worker", "STABLE", 9, 4),
                    ConsumerGroupSummary("regulatory-archiver", "STABLE", 3, 0)
                )
            ),
            RawTopic(
                name = "payments.webhooks.outbound",
                minInSyncReplicas = 2,
                retentionMs = 7 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "lz4",
                partitions = (0 until 6).map { p ->
                    val r0 = (p % 3) + 1
                    val r1 = ((p + 1) % 3) + 1
                    val r2 = ((p + 2) % 3) + 1
                    RawPartition(p, r0, listOf(r0, r1, r2), listOf(r0, r1, r2), 200_000L, 8_400_000L)
                },
                consumerGroups = listOf(
                    ConsumerGroupSummary("webhook-dispatcher", "STABLE", 6, 12)
                )
            ),
            RawTopic(
                name = "payments.fx.quotes",
                minInSyncReplicas = 2,
                retentionMs = 3 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "compact",
                compressionType = "lz4",
                partitions = (0 until 3).map { p ->
                    val r0 = (p % 3) + 1
                    val r1 = ((p + 1) % 3) + 1
                    val r2 = ((p + 2) % 3) + 1
                    RawPartition(p, r0, listOf(r0, r1, r2), listOf(r0, r1, r2), 0L, 1_100_000L)
                },
                consumerGroups = listOf(
                    ConsumerGroupSummary("pricing-engine", "STABLE", 3, 0)
                )
            )
        )

        val sizePerReplica = mapOf(
            "payments.ledger.entries" to 38L * GB,
            "payments.webhooks.outbound" to 12L * GB,
            "payments.fx.quotes" to 4L * GB
        )

        val brokers = buildBrokersFromTopics(brokerRacks, capacity, topics, sizePerReplica)

        val quorum = QuorumState(
            status = QuorumStatus.HEALTHY,
            mode = "KRAFT",
            leaderId = 201,
            leaderEpoch = 7L,
            highWatermark = 4_120_880L,
            voters = listOf(
                QuorumNode(201, "LEADER", "eu-west-1a", 4_120_880L, 0L, 0L, 0L, true),
                QuorumNode(202, "VOTER", "eu-west-1b", 4_120_880L, 0L, 95L, 110L, true),
                QuorumNode(203, "VOTER", "eu-west-1c", 4_120_879L, 1L, 105L, 130L, true)
            ),
            observers = listOf(
                QuorumNode(1, "OBSERVER", "eu-west-1a", 4_120_878L, 2L, 160L, 185L, true),
                QuorumNode(2, "OBSERVER", "eu-west-1b", 4_120_880L, 0L, 140L, 160L, true),
                QuorumNode(3, "OBSERVER", "eu-west-1c", 4_120_877L, 3L, 170L, 195L, true)
            ),
            maxVoterLag = 1L
        )

        return RawClusterTelemetry(
            clusterId = "prod-eu-west-payments",
            clusterName = "Prod EU-West Payments",
            environment = Environment.PROD,
            region = "eu-west-1",
            bootstrapServers = "b-1.payments.eu.kafka.internal:9096,b-2.payments.eu.kafka.internal:9096",
            fetchedAt = now,
            defaultBrokerDiskCapacityBytes = capacity,
            controllerId = 201,
            brokers = brokers,
            quorum = quorum,
            topics = topics
        )
    }

    private fun stagingAnalytics(): RawClusterTelemetry {
        val now = Instant.now()
        val capacity = 500L * GB
        val brokerRacks = mapOf(
            1 to "us-west-2a",
            2 to "us-west-2b",
            3 to "us-west-2c",
            4 to "us-west-2a"
        )

        val topics = listOf(
            // Degraded: 1 offline partition + 3 URPs
            RawTopic(
                name = "telemetry.app.spans",
                minInSyncReplicas = 2,
                retentionMs = 45 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "lz4",
                partitions = (0 until 6).map { p ->
                    val replicas = listOf(1, 2, 3)
                    when (p) {
                        0 -> RawPartition(p, null, replicas, emptyList(), 100L, 45_000_000L) // OFFLINE!
                        1, 2, 3 -> RawPartition(p, 1, replicas, listOf(1), 100L, 45_000_000L) // URPs!
                        else -> RawPartition(p, 2, replicas, replicas, 100L, 45_000_000L)
                    }
                },
                consumerGroups = listOf(
                    ConsumerGroupSummary("otel-collector-stg", "STABLE", 4, 240_500)
                )
            ),
            // Single-AZ topic (all replicas in us-west-2a: brokers 1 and 4!)
            RawTopic(
                name = "ml.feature.snapshots",
                minInSyncReplicas = 1,
                retentionMs = -1L, // Infinite retention!
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "uncompressed",
                partitions = (0 until 4).map { p ->
                    RawPartition(p, 1, listOf(1, 4), listOf(1, 4), 0L, 12_000_000L)
                },
                consumerGroups = emptyList() // Also UNUSED!
            ),
            // Unused staging load-test leftovers
            RawTopic(
                name = "loadtest.q3.replay.scratch",
                minInSyncReplicas = 1,
                retentionMs = 60 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "none",
                partitions = (0 until 8).map { p ->
                    val replicas = listOf(1, 2)
                    RawPartition(p, 1, replicas, replicas, 0L, 95_000_000L)
                },
                consumerGroups = emptyList()
            ),
            // Empty abandoned topic
            RawTopic(
                name = "experiments.abtest.v0",
                minInSyncReplicas = 1,
                retentionMs = 7 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "lz4",
                partitions = (0 until 16).map { p ->
                    RawPartition(p, (p % 4) + 1, listOf((p % 4) + 1, ((p + 1) % 4) + 1), listOf((p % 4) + 1, ((p + 1) % 4) + 1), 0L, 0L)
                },
                consumerGroups = emptyList()
            )
        )

        val sizePerReplica = mapOf(
            "telemetry.app.spans" to 32L * GB,
            "ml.feature.snapshots" to 34L * GB,
            "loadtest.q3.replay.scratch" to 22L * GB,
            "experiments.abtest.v0" to 0L
        )

        val brokers = buildBrokersFromTopics(brokerRacks, capacity, topics, sizePerReplica)

        // Degraded KRaft quorum with one lagging voter
        val quorum = QuorumState(
            status = QuorumStatus.DEGRADED,
            mode = "KRAFT",
            leaderId = 301,
            leaderEpoch = 29L,
            highWatermark = 2_890_440L,
            voters = listOf(
                QuorumNode(301, "LEADER", "us-west-2a", 2_890_440L, 0L, 0L, 0L, true),
                QuorumNode(302, "VOTER", "us-west-2b", 2_890_438L, 2L, 140L, 190L, true),
                QuorumNode(303, "VOTER", "us-west-2c", 2_887_190L, 3_250L, 18_400L, 42_100L, false)
            ),
            observers = listOf(
                QuorumNode(1, "OBSERVER", "us-west-2a", 2_890_435L, 5L, 220L, 310L, true),
                QuorumNode(2, "OBSERVER", "us-west-2b", 2_890_430L, 10L, 290L, 400L, true),
                QuorumNode(3, "OBSERVER", "us-west-2c", 2_889_100L, 1_340L, 4_200L, 9_500L, false),
                QuorumNode(4, "OBSERVER", "us-west-2a", 2_890_437L, 3L, 200L, 260L, true)
            ),
            maxVoterLag = 3_250L,
            notes = listOf("Controller voter-303 in us-west-2c is lagging by 3,250 records (last caught up 42s ago).")
        )

        return RawClusterTelemetry(
            clusterId = "staging-analytics",
            clusterName = "Staging Analytics",
            environment = Environment.STAGING,
            region = "us-west-2",
            bootstrapServers = "b-1.analytics.stg.kafka.internal:9094,b-2.analytics.stg.kafka.internal:9094",
            fetchedAt = now,
            defaultBrokerDiskCapacityBytes = capacity,
            controllerId = 301,
            brokers = brokers,
            quorum = quorum,
            topics = topics
        )
    }

    private fun devSandbox(): RawClusterTelemetry {
        val now = Instant.now()
        val capacity = 250L * GB
        val brokerRacks = mapOf(
            1 to "us-east-1a",
            2 to "us-east-1b",
            3 to "us-east-1c"
        )

        val topics = listOf(
            RawTopic(
                name = "dev.orders.smoke",
                minInSyncReplicas = 1,
                retentionMs = 3 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "lz4",
                partitions = (0 until 3).map { p ->
                    val r0 = (p % 3) + 1
                    val r1 = ((p + 1) % 3) + 1
                    RawPartition(p, r0, listOf(r0, r1), listOf(r0, r1), 0L, 45_000L)
                },
                consumerGroups = listOf(
                    ConsumerGroupSummary("dev-smoke-consumer", "STABLE", 1, 0)
                )
            ),
            RawTopic(
                name = "dev.john.temp.debug",
                minInSyncReplicas = 1,
                retentionMs = 7 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "producer",
                partitions = (0 until 12).map { p ->
                    RawPartition(p, 1, listOf(1, 2), listOf(1, 2), 0L, 0L)
                },
                consumerGroups = emptyList()
            )
        )

        val sizePerReplica = mapOf(
            "dev.orders.smoke" to 2L * GB,
            "dev.john.temp.debug" to 0L
        )

        val brokers = buildBrokersFromTopics(brokerRacks, capacity, topics, sizePerReplica)

        val quorum = QuorumState(
            status = QuorumStatus.HEALTHY,
            mode = "KRAFT",
            leaderId = 1,
            leaderEpoch = 3L,
            highWatermark = 148_920L,
            voters = listOf(
                QuorumNode(1, "LEADER", "us-east-1a", 148_920L, 0L, 0L, 0L, true),
                QuorumNode(2, "VOTER", "us-east-1b", 148_920L, 0L, 80L, 95L, true),
                QuorumNode(3, "VOTER", "us-east-1c", 148_920L, 0L, 85L, 100L, true)
            ),
            observers = emptyList(),
            maxVoterLag = 0L
        )

        return RawClusterTelemetry(
            clusterId = "dev-sandbox",
            clusterName = "Dev Sandbox",
            environment = Environment.DEV,
            region = "us-east-1",
            bootstrapServers = "localhost:19092,localhost:29092,localhost:39092",
            fetchedAt = now,
            defaultBrokerDiskCapacityBytes = capacity,
            controllerId = 1,
            brokers = brokers,
            quorum = quorum,
            topics = topics
        )
    }

    private fun prodBilling(): RawClusterTelemetry {
        val now = Instant.now()
        val capacity = 1500L * GB
        val brokerRacks = mapOf(1 to "us-west-2a", 2 to "us-west-2b", 3 to "us-west-2c")
        val topics = listOf(
            RawTopic(
                name = "billing.invoices.generated",
                minInSyncReplicas = 2,
                retentionMs = 30 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "zstd",
                partitions = (0 until 6).map { p ->
                    val r0 = (p % 3) + 1; val r1 = ((p + 1) % 3) + 1; val r2 = ((p + 2) % 3) + 1
                    RawPartition(p, r0, listOf(r0, r1, r2), listOf(r0, r1, r2), 100_000L, 14_200_000L)
                },
                consumerGroups = listOf(ConsumerGroupSummary("invoice-pdf-renderer", "STABLE", 6, 8))
            ),
            RawTopic(
                name = "billing.legacy.exports.2024",
                minInSyncReplicas = 2,
                retentionMs = 120 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "uncompressed",
                partitions = (0 until 6).map { p ->
                    RawPartition(p, 1, listOf(1, 2, 3), listOf(1, 2, 3), 0L, 52_000_000L)
                },
                consumerGroups = emptyList()
            )
        )
        val brokers = buildBrokersFromTopics(brokerRacks, capacity, topics, mapOf(
            "billing.invoices.generated" to 28L * GB,
            "billing.legacy.exports.2024" to 74L * GB
        ))
        return RawClusterTelemetry(
            clusterId = "prod-us-west-billing",
            clusterName = "Prod US-West Billing (3.9 ZK)",
            environment = Environment.PROD,
            region = "us-west-2",
            bootstrapServers = "b-1.billing.kafka.internal:9096,b-2.billing.kafka.internal:9096",
            fetchedAt = now,
            defaultBrokerDiskCapacityBytes = capacity,
            controllerId = 1,
            brokers = brokers,
            quorum = QuorumState(
                status = QuorumStatus.HEALTHY,
                mode = "ZOOKEEPER",
                leaderId = 1,
                leaderEpoch = 0L,
                highWatermark = 0L,
                voters = listOf(
                    QuorumNode(1, "CONTROLLER", "us-west-2a", 0L, 0L, null, null, true)
                ),
                observers = listOf(
                    QuorumNode(2, "BROKER", "us-west-2b", 0L, 0L, null, null, true),
                    QuorumNode(3, "BROKER", "us-west-2c", 0L, 0L, null, null, true)
                ),
                maxVoterLag = 0L,
                notes = listOf("Kafka 3.9 ZooKeeper mode — ensemble quorum healthy (3/3 nodes, active controller: Broker-1)."),
                zookeeperEnsemble = listOf(
                    ZooKeeperNodeStatus("zk-1.billing.internal", 2181, "LEADER", "0x1200048a2c", 1L, 2, 0L, true),
                    ZooKeeperNodeStatus("zk-2.billing.internal", 2181, "FOLLOWER", "0x1200048a2c", 2L, null, null, true),
                    ZooKeeperNodeStatus("zk-3.billing.internal", 2181, "FOLLOWER", "0x1200048a2c", 2L, null, null, true)
                )
            ),
            topics = topics
        )
    }

    private fun prodSearch(): RawClusterTelemetry {
        val now = Instant.now()
        val capacity = 1200L * GB
        val brokerRacks = mapOf(1 to "ap-southeast-1a", 2 to "ap-southeast-1b", 3 to "ap-southeast-1c")
        val topics = listOf(
            RawTopic(
                name = "search.catalog.updates",
                minInSyncReplicas = 2,
                retentionMs = 7 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "lz4",
                partitions = (0 until 6).map { p ->
                    val r0 = (p % 3) + 1; val r1 = ((p + 1) % 3) + 1; val r2 = ((p + 2) % 3) + 1
                    RawPartition(p, r0, listOf(r0, r1, r2), listOf(r0, r1, r2), 200_000L, 31_000_000L)
                },
                consumerGroups = listOf(ConsumerGroupSummary("opensearch-indexer", "STABLE", 6, 320))
            ),
            RawTopic(
                name = "search.suggestions.v1",
                minInSyncReplicas = 2,
                retentionMs = 14 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "lz4",
                partitions = (0 until 4).map { p ->
                    RawPartition(p, 1, listOf(1, 2), listOf(1, 2), 0L, 9_500_000L) // Missing ap-southeast-1c!
                },
                consumerGroups = listOf(ConsumerGroupSummary("autocomplete-builder", "STABLE", 4, 0))
            )
        )
        val brokers = buildBrokersFromTopics(brokerRacks, capacity, topics, mapOf(
            "search.catalog.updates" to 42L * GB,
            "search.suggestions.v1" to 19L * GB
        ))
        return RawClusterTelemetry(
            clusterId = "prod-ap-southeast-search",
            clusterName = "Prod AP-SE Search",
            environment = Environment.PROD,
            region = "ap-southeast-1",
            bootstrapServers = "b-1.search.ap.kafka.internal:9096,b-2.search.ap.kafka.internal:9096",
            fetchedAt = now,
            defaultBrokerDiskCapacityBytes = capacity,
            controllerId = 501,
            brokers = brokers,
            quorum = QuorumState(
                status = QuorumStatus.HEALTHY, mode = "KRAFT", leaderId = 501, leaderEpoch = 9L, highWatermark = 5_002_440L,
                voters = listOf(
                    QuorumNode(501, "LEADER", "ap-southeast-1a", 5_002_440L, 0L, 0L, 0L, true),
                    QuorumNode(502, "VOTER", "ap-southeast-1b", 5_002_439L, 1L, 110L, 140L, true),
                    QuorumNode(503, "VOTER", "ap-southeast-1c", 5_002_437L, 3L, 120L, 165L, true)
                ),
                observers = emptyList(),
                maxVoterLag = 3L
            ),
            topics = topics
        )
    }

    private fun stagingNotifications(): RawClusterTelemetry {
        val now = Instant.now()
        val capacity = 400L * GB
        val brokerRacks = mapOf(1 to "us-east-1a", 2 to "us-east-1b", 3 to "us-east-1c")
        val topics = listOf(
            RawTopic(
                name = "notifications.email.dispatch",
                minInSyncReplicas = 2,
                retentionMs = 7 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "lz4",
                partitions = (0 until 6).map { p ->
                    val r0 = (p % 3) + 1; val r1 = ((p + 1) % 3) + 1; val r2 = ((p + 2) % 3) + 1
                    RawPartition(p, r0, listOf(r0, r1, r2), listOf(r0, r1, r2), 10_000L, 1_800_000L)
                },
                consumerGroups = listOf(ConsumerGroupSummary("ses-mailer-stg", "STABLE", 3, 0))
            ),
            RawTopic(
                name = "notifications.sms.retry.old",
                minInSyncReplicas = 1,
                retentionMs = 60 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "producer",
                partitions = (0 until 3).map { p ->
                    RawPartition(p, 1, listOf(1, 2, 3), listOf(1, 2, 3), 0L, 6_400_000L)
                },
                consumerGroups = listOf(ConsumerGroupSummary("twilio-relay-v1", "DEAD", 0, 120_000))
            )
        )
        val brokers = buildBrokersFromTopics(brokerRacks, capacity, topics, mapOf(
            "notifications.email.dispatch" to 8L * GB,
            "notifications.sms.retry.old" to 15L * GB
        ))
        return RawClusterTelemetry(
            clusterId = "staging-notifications",
            clusterName = "Staging Notifications (3.9 ZK)",
            environment = Environment.STAGING,
            region = "us-east-1",
            bootstrapServers = "b-1.notify.stg.kafka.internal:9094,b-2.notify.stg.kafka.internal:9094",
            fetchedAt = now,
            defaultBrokerDiskCapacityBytes = capacity,
            controllerId = 1,
            brokers = brokers,
            quorum = QuorumState(
                status = QuorumStatus.ZOOKEEPER_LEGACY,
                mode = "ZOOKEEPER",
                leaderId = 1,
                leaderEpoch = 0L,
                highWatermark = 0L,
                voters = listOf(
                    QuorumNode(1, "CONTROLLER", "us-east-1a", 0L, 0L, null, null, true)
                ),
                observers = listOf(
                    QuorumNode(2, "BROKER", "us-east-1b", 0L, 0L, null, null, true),
                    QuorumNode(3, "BROKER", "us-east-1c", 0L, 0L, null, null, true)
                ),
                maxVoterLag = 0L,
                notes = listOf(
                    "Kafka 3.9 ZooKeeper mode (active broker controller: Broker-1).",
                    "Configure optional 'zookeeperConnect' in clusters.yaml to enable live ZooKeeper ensemble quorum metrics."
                )
            ),
            topics = topics
        )
    }

    private fun devMlPipelines(): RawClusterTelemetry {
        val now = Instant.now()
        val capacity = 300L * GB
        val brokerRacks = mapOf(1 to "us-west-2a", 2 to "us-west-2b", 3 to "us-west-2c")
        val topics = listOf(
            RawTopic(
                name = "ml.embeddings.training.v2",
                minInSyncReplicas = 1,
                retentionMs = 90 * DAY_MS,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "uncompressed",
                partitions = (0 until 6).map { p ->
                    RawPartition(p, 1, listOf(1, 2), listOf(1, 2), 0L, 28_000_000L) // Missing us-west-2c!
                },
                consumerGroups = emptyList()
            )
        )
        val brokers = buildBrokersFromTopics(brokerRacks, capacity, topics, mapOf(
            "ml.embeddings.training.v2" to 26L * GB
        ))
        return RawClusterTelemetry(
            clusterId = "dev-ml-pipelines",
            clusterName = "Dev ML Pipelines",
            environment = Environment.DEV,
            region = "us-west-2",
            bootstrapServers = "b-1.ml.dev.kafka.internal:9092,b-2.ml.dev.kafka.internal:9092",
            fetchedAt = now,
            defaultBrokerDiskCapacityBytes = capacity,
            controllerId = 1,
            brokers = brokers,
            quorum = QuorumState(
                status = QuorumStatus.HEALTHY, mode = "KRAFT", leaderId = 1, leaderEpoch = 2L, highWatermark = 220_510L,
                voters = listOf(
                    QuorumNode(1, "LEADER", "us-west-2a", 220_510L, 0L, 0L, 0L, true),
                    QuorumNode(2, "VOTER", "us-west-2b", 220_510L, 0L, 70L, 85L, true),
                    QuorumNode(3, "VOTER", "us-west-2c", 220_510L, 0L, 75L, 90L, true)
                ),
                observers = emptyList(),
                maxVoterLag = 0L
            ),
            topics = topics
        )
    }

    private fun buildBrokersFromTopics(
        brokerRacks: Map<Int, String>,
        capacityBytes: Long,
        topics: List<RawTopic>,
        sizePerReplicaByTopic: Map<String, Long>
    ): List<RawBroker> {
        val replicaMapByBroker = brokerRacks.keys.associateWith { mutableMapOf<TopicPartitionKey, Long>() }

        for (topic in topics) {
            val baseSize = sizePerReplicaByTopic[topic.name] ?: (100L * MB)
            for (part in topic.partitions) {
                // Slight realistic variance per partition
                val varianceFactor = 0.88 + ((part.partition % 5) * 0.06)
                val partReplicaSize = (baseSize * varianceFactor).toLong()
                for (brokerId in part.replicas) {
                    replicaMapByBroker[brokerId]?.put(TopicPartitionKey(topic.name, part.partition), partReplicaSize)
                }
            }
        }

        return brokerRacks.entries.sortedBy { it.key }.map { (id, rack) ->
            val replicas = replicaMapByBroker[id].orEmpty()
            val used = replicas.values.sum()
            RawBroker(
                id = id,
                host = "broker-$id.$rack.internal",
                port = 9092,
                rack = rack,
                logDirs = listOf(
                    RawLogDir(
                        path = "/var/lib/kafka/data-0",
                        totalBytes = capacityBytes,
                        usableBytes = maxOf(0L, capacityBytes - used),
                        error = null,
                        replicaSizes = replicas
                    )
                )
            )
        }
    }
}
