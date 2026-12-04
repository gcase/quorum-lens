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
import java.time.Instant

/**
 * Built-in multi-cluster demo telemetry provider for local development and evaluation without live brokers.
 * Exercises every QuorumLens detector: KRaft quorum lag, URPs, AZ imbalance, broker disk skew, and topic waste.
 */
object DemoClusters {
    private const val MB = 1024L * 1024L
    private const val GB = 1024L * MB
    private const val DAY_MS = 86_400_000L

    fun allInspectors(): List<ClusterInspector> = listOf(
        StaticDemoInspector("prod-us-east-orders", "Prod US-East Orders") { prodOrders() },
        StaticDemoInspector("prod-eu-west-payments", "Prod EU-West Payments") { prodPayments() },
        StaticDemoInspector("staging-analytics", "Staging Analytics") { stagingAnalytics() },
        StaticDemoInspector("dev-sandbox", "Dev Sandbox") { devSandbox() }
    )

    private class StaticDemoInspector(
        override val clusterId: String,
        override val clusterName: String,
        private val supplier: () -> RawClusterTelemetry
    ) : ClusterInspector {
        override fun inspect(): RawClusterTelemetry = supplier()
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
