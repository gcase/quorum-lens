package com.quorumlens.analysis

import com.quorumlens.config.AnalysisConfig
import com.quorumlens.kafka.DemoClusters
import com.quorumlens.model.BrokerDiskStatus
import com.quorumlens.model.QuorumStatus
import com.quorumlens.model.RecommendationCategory
import com.quorumlens.model.TopicUsageStatus
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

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
}
