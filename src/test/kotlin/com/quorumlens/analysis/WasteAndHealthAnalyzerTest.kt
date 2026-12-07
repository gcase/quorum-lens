package com.quorumlens.analysis

import com.quorumlens.config.AnalysisConfig
import com.quorumlens.kafka.DemoClusters
import com.quorumlens.model.BrokerDiskStatus
import com.quorumlens.model.ConsumerGroupSummary
import com.quorumlens.model.Environment
import com.quorumlens.model.QuorumState
import com.quorumlens.model.QuorumStatus
import com.quorumlens.model.RawBroker
import com.quorumlens.model.RawClusterTelemetry
import com.quorumlens.model.RawLogDir
import com.quorumlens.model.RawPartition
import com.quorumlens.model.RawTopic
import com.quorumlens.model.RecommendationCategory
import com.quorumlens.model.TopicPartitionKey
import com.quorumlens.model.TopicUsageStatus
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Instant
import java.time.temporal.ChronoUnit

class WasteAndHealthAnalyzerTest {

    private val analyzer = WasteAndHealthAnalyzer(AnalysisConfig())

    @Test
    fun `detects URPs, AZ imbalance, hot broker disk skew, and unused topics on prod-us-east-orders`() {
        val demo = DemoClusters.allInspectors().first { it.clusterId == "prod-us-east-orders" }
        val snapshot = analyzer.analyze(demo.inspect())

        // KRaft Quorum is healthy
        assertEquals(QuorumStatus.HEALTHY, snapshot.quorum.status)
        assertEquals(3, snapshot.quorum.voters.size)

        // URP detection on clickstream.raw.ingested
        val clickstream = snapshot.topics.first { it.name == "clickstream.raw.ingested" }
        assertEquals(2, clickstream.underReplicatedPartitions)
        assertTrue("HIGH_RETENTION" in clickstream.wasteFlags)
        assertTrue("UNCOMPRESSED" in clickstream.wasteFlags)

        // AZ spread violation on inventory.reservations.v1 (missing us-east-1c)
        val inventory = snapshot.topics.first { it.name == "inventory.reservations.v1" }
        assertFalse(inventory.isAzBalanced)
        assertEquals(listOf("us-east-1c"), inventory.missingAzs)

        // Unused & idle topics
        val legacy = snapshot.topics.first { it.name == "orders.legacy.v1.deprecated" }
        assertEquals(TopicUsageStatus.UNUSED, legacy.usageStatus)
        val promo = snapshot.topics.first { it.name == "promo.campaign.audit.2025" }
        assertEquals(TopicUsageStatus.IDLE, promo.usageStatus)

        // Hot broker disk skew (broker-1 carries clickstream + legacy skew)
        val broker1 = snapshot.brokers.first { it.id == 1 }
        assertEquals(BrokerDiskStatus.HOT, broker1.diskStatus)
        assertTrue(broker1.skewRatioVsMean >= 1.25)

        // Recommendations include AZ_IMBALANCE & DISK_SKEW with generated reassignment JSON
        val azRec = snapshot.recommendations.first {
            it.category == RecommendationCategory.AZ_IMBALANCE && it.affectedResource == "inventory.reservations.v1"
        }
        assertNotNull(azRec.remediation.reassignmentJson)
        assertTrue(azRec.remediation.reassignmentJson!!.contains("\"version\" : 1"))

        val diskRec = snapshot.recommendations.first {
            it.category == RecommendationCategory.DISK_SKEW && it.affectedResource == "broker-1"
        }
        assertNotNull(diskRec.remediation.reassignmentJson)
        assertTrue(snapshot.summary.estimatedMonthlySavingsUsd > 0.0)
    }

    @Test
    fun `detects degraded KRaft quorum and offline partitions on staging-analytics`() {
        val demo = DemoClusters.allInspectors().first { it.clusterId == "staging-analytics" }
        val snapshot = analyzer.analyze(demo.inspect())

        assertEquals(QuorumStatus.DEGRADED, snapshot.quorum.status)
        assertTrue(snapshot.summary.offlinePartitions >= 1)
        assertTrue(snapshot.summary.underReplicatedPartitions >= 3)
        assertTrue(snapshot.recommendations.any { it.category == RecommendationCategory.QUORUM_RISK })
    }

    @Test
    fun `healthy payments cluster reports zero URPs and zero AZ violations`() {
        val demo = DemoClusters.allInspectors().first { it.clusterId == "prod-eu-west-payments" }
        val snapshot = analyzer.analyze(demo.inspect())

        assertEquals(0, snapshot.summary.underReplicatedPartitions)
        assertEquals(0, snapshot.summary.offlinePartitions)
        assertEquals(0, snapshot.summary.azViolationCount)
        assertEquals(0, snapshot.summary.unusedTopicCount)
    }

    @Test
    fun `computes topic lastWrittenAt as max across partitions, tags 30d 6m 1y staleness, and surfaces in unused topics`() {
        val now = Instant.parse("2026-12-07T12:00:00Z")
        val dayMs = 86_400_000L
        val gb = 1024L * 1024L * 1024L

        fun makeTopic(name: String, p0DaysAgo: Long, p1DaysAgo: Long, activeConsumer: Boolean): RawTopic =
            RawTopic(
                name = name,
                minInSyncReplicas = 1,
                retentionMs = 400L * dayMs,
                retentionBytes = -1L,
                cleanupPolicy = "delete",
                compressionType = "lz4",
                partitions = listOf(
                    RawPartition(0, 1, listOf(1), listOf(1), 0L, 1000L, now.minus(p0DaysAgo, ChronoUnit.DAYS).toEpochMilli()),
                    RawPartition(1, 1, listOf(1), listOf(1), 0L, 1000L, now.minus(p1DaysAgo, ChronoUnit.DAYS).toEpochMilli())
                ),
                consumerGroups = if (activeConsumer) listOf(ConsumerGroupSummary("grp-$name", "STABLE", 1, 0L)) else emptyList()
            )

        val topics = listOf(
            // p0 is 90d old, p1 is 5d old -> max is 5d ago (fresh!)
            makeTopic("fresh.mixed.partitions", 90L, 5L, activeConsumer = true),
            // p0 is 40d old, p1 is 35d old -> max is 35d ago (STALE_30D, even with active consumer!)
            makeTopic("stale.30d.active", 40L, 35L, activeConsumer = true),
            // max is 200d ago (STALE_6M)
            makeTopic("stale.6m.topic", 250L, 200L, activeConsumer = false),
            // max is 400d ago (STALE_1Y)
            makeTopic("stale.1y.topic", 500L, 400L, activeConsumer = false)
        )

        val replicaSizes = topics.flatMap { t ->
            t.partitions.map { p -> TopicPartitionKey(t.name, p.partition) to (5L * gb) }
        }.toMap()

        val raw = RawClusterTelemetry(
            clusterId = "test-stale",
            clusterName = "Test Stale",
            environment = Environment.PROD,
            region = "us-east-1",
            bootstrapServers = "localhost:9092",
            fetchedAt = now,
            defaultBrokerDiskCapacityBytes = 500L * gb,
            controllerId = 1,
            brokers = listOf(RawBroker(1, "b-1", 9092, "us-east-1a", listOf(RawLogDir("/data", 500L * gb, 400L * gb, null, replicaSizes)))),
            quorum = QuorumState(QuorumStatus.HEALTHY, "KRAFT", 1, 1L, 100L, emptyList(), emptyList(), 0L),
            topics = topics
        )

        val snapshot = analyzer.analyze(raw)

        val fresh = snapshot.topics.first { it.name == "fresh.mixed.partitions" }
        assertEquals(now.minus(5L, ChronoUnit.DAYS), fresh.lastWrittenAt)
        assertEquals(5L, fresh.daysSinceLastWrite)
        assertNull(fresh.writeStalenessTag)

        val stale30 = snapshot.topics.first { it.name == "stale.30d.active" }
        assertEquals(now.minus(35L, ChronoUnit.DAYS), stale30.lastWrittenAt)
        assertEquals(WasteAndHealthAnalyzer.TAG_STALE_30D, stale30.writeStalenessTag)
        assertTrue(WasteAndHealthAnalyzer.TAG_STALE_30D in stale30.wasteFlags)

        val stale6m = snapshot.topics.first { it.name == "stale.6m.topic" }
        assertEquals(now.minus(200L, ChronoUnit.DAYS), stale6m.lastWrittenAt)
        assertEquals(WasteAndHealthAnalyzer.TAG_STALE_6M, stale6m.writeStalenessTag)

        val stale1y = snapshot.topics.first { it.name == "stale.1y.topic" }
        assertEquals(now.minus(400L, ChronoUnit.DAYS), stale1y.lastWrittenAt)
        assertEquals(WasteAndHealthAnalyzer.TAG_STALE_1Y, stale1y.writeStalenessTag)

        // All 3 stale topics (including active-consumer stale.30d.active!) surface in UNUSED_TOPIC waste advisor
        val unusedResources = snapshot.recommendations
            .filter { it.category == RecommendationCategory.UNUSED_TOPIC }
            .map { it.affectedResource }
            .toSet()
        assertEquals(setOf("stale.30d.active", "stale.6m.topic", "stale.1y.topic"), unusedResources)
    }
}
