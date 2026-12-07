package com.quorumlens.storage

import com.quorumlens.analysis.WasteAndHealthAnalyzer
import com.quorumlens.config.AnalysisConfig
import com.quorumlens.kafka.DemoClusters
import com.quorumlens.model.ClusterHistoryPoint
import com.quorumlens.model.HealthStatus
import com.quorumlens.model.QuorumStatus
import com.quorumlens.service.ClusterRegistry
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Duration
import java.time.Instant

class SqliteSnapshotRepositoryTest {

    private val analyzer = WasteAndHealthAnalyzer(AnalysisConfig())

    @Test
    fun `persists snapshots to WAL SQLite file, supports server-side paging, lazy partitions, cross-cluster search, and history pruning`(
        @TempDir tempDir: Path
    ) {
        val dbFile = tempDir.resolve("quorumlens-test.db").toString()
        val ordersInspector = DemoClusters.allInspectors().first { it.clusterId == "prod-us-east-orders" }
        val billingInspector = DemoClusters.allInspectors().first { it.clusterId == "prod-us-west-billing" }

        val ordersSnap = analyzer.analyze(ordersInspector.inspect())
        val billingSnap = analyzer.analyze(billingInspector.inspect())

        SqliteSnapshotRepository(dbFile, historyRetentionDays = 7).use { repo ->
            // Insert an expired history point (30 days old) that must be pruned on next save
            val oldPoint = ClusterHistoryPoint(
                clusterId = "prod-us-east-orders",
                recordedAt = Instant.now().minus(Duration.ofDays(30)),
                health = HealthStatus.HEALTHY,
                quorumStatus = QuorumStatus.HEALTHY,
                maxVoterLag = 0L,
                brokerCount = 6,
                topicCount = 6,
                partitionCount = 60,
                urpCount = 0,
                offlinePartitionCount = 0,
                azViolationCount = 0,
                hotBrokerCount = 0,
                unusedTopicCount = 0,
                totalStorageBytes = 100L,
                reclaimableBytes = 10L,
                estimatedMonthlySavingsUsd = 0.01,
                maxBrokerDiskPct = 10.0,
                avgBrokerDiskPct = 10.0,
                diskSkewRatio = 1.0
            )
            repo.saveHistoryPoints(listOf(oldPoint), emptyList())

            repo.saveSnapshot(ordersSnap, recordHistory = true)
            repo.saveSnapshot(billingSnap, recordHistory = true)

            // 1. Cluster detail view has facets & pruned history (old 30d point deleted, current point retained)
            val detail = repo.loadClusterDetail("prod-us-east-orders")!!
            assertEquals(ordersSnap.topics.size, detail.topicFacets.total)
            assertEquals(1, detail.history.size)
            assertEquals(ordersSnap.summary.totalStorageBytes, detail.history.first().totalStorageBytes)
            assertEquals(ordersSnap.summary.reclaimableBytes, detail.history.first().reclaimableBytes)
            assertEquals(ordersSnap.brokers.size, detail.brokerHistory.size)

            // 2. Paginated topics omit inline partitions for tiny payloads
            val page1 = repo.queryTopics("prod-us-east-orders", page = 1, pageSize = 2)
            assertEquals(ordersSnap.topics.size, page1.total)
            assertEquals(2, page1.items.size)
            assertTrue(page1.items.all { it.partitions.isEmpty() })

            // 3. Lazy topic detail restores full partition list
            val lazyTopic = repo.loadTopicDetail("prod-us-east-orders", "clickstream.raw.ingested")
            assertNotNull(lazyTopic)
            assertEquals(8, lazyTopic!!.partitions.size)

            // 4. Cross-cluster search spans both persisted clusters
            val hits = repo.searchTopicsAcrossClusters("legacy")
            assertEquals(2, hits.size)
            assertEquals(setOf("prod-us-east-orders", "prod-us-west-billing"), hits.map { it.clusterId }.toSet())
        }

        // 5. Reopen SQLite file in a new ClusterRegistry -> stale-while-revalidate hydrates immediately
        SqliteSnapshotRepository(dbFile, historyRetentionDays = 7).use { reopened ->
            ClusterRegistry(
                inspectors = listOf(ordersInspector, billingInspector),
                analysisConfig = AnalysisConfig(dbPath = dbFile),
                repository = reopened,
                eagerStart = false
            ).use { registry ->
                val summaries = registry.repository.loadAllClusterSummaries()
                assertEquals(2, summaries.size)
                assertNotNull(registry.getClusterDetail("prod-us-west-billing"))
            }
        }
    }
}
