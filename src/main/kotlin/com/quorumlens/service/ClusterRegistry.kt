package com.quorumlens.service

import com.quorumlens.analysis.WasteAndHealthAnalyzer
import com.quorumlens.config.AnalysisConfig
import com.quorumlens.kafka.ClusterInspector
import com.quorumlens.model.ClusterDiskStats
import com.quorumlens.model.ClusterSnapshot
import com.quorumlens.model.ClusterSummary
import com.quorumlens.model.Environment
import com.quorumlens.model.FleetOverview
import com.quorumlens.model.HealthStatus
import com.quorumlens.model.QuorumState
import com.quorumlens.model.QuorumStatus
import org.slf4j.LoggerFactory
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import kotlin.math.roundToLong

/**
 * Thread-safe multi-cluster registry with TTL snapshot caching and per-cluster fault isolation.
 * If one Kafka cluster is unreachable, all other clusters remain accessible.
 */
class ClusterRegistry(
    inspectors: List<ClusterInspector>,
    private val analysisConfig: AnalysisConfig = AnalysisConfig(),
    private val analyzer: WasteAndHealthAnalyzer = WasteAndHealthAnalyzer(analysisConfig)
) : AutoCloseable {

    private val logger = LoggerFactory.getLogger(javaClass)
    private val inspectorMap: Map<String, ClusterInspector> = inspectors.associateBy { it.clusterId }
    private val orderedIds: List<String> = inspectors.map { it.clusterId }
    private val cache = ConcurrentHashMap<String, CachedSnapshot>()
    private val cacheTtl = Duration.ofSeconds(analysisConfig.cacheTtlSeconds.coerceAtLeast(1L))

    private data class CachedSnapshot(
        val snapshot: ClusterSnapshot,
        val expiresAt: Instant
    )

    fun listClusterIds(): List<String> = orderedIds

    fun getSnapshot(clusterId: String, forceRefresh: Boolean = false): ClusterSnapshot? {
        val inspector = inspectorMap[clusterId] ?: return null
        val now = Instant.now()

        if (!forceRefresh) {
            val cached = cache[clusterId]
            if (cached != null && now.isBefore(cached.expiresAt)) {
                return cached.snapshot
            }
        }

        val snapshot = try {
            val telemetry = inspector.inspect()
            analyzer.analyze(telemetry)
        } catch (ex: Exception) {
            logger.error("Failed inspecting Kafka cluster '$clusterId': ${ex.message}", ex)
            unreachableSnapshot(inspector, ex.message ?: "Unable to connect to Kafka bootstrap servers", now)
        }

        cache[clusterId] = CachedSnapshot(snapshot, now.plus(cacheTtl))
        return snapshot
    }

    fun getAllSnapshots(forceRefresh: Boolean = false): List<ClusterSnapshot> =
        orderedIds.mapNotNull { getSnapshot(it, forceRefresh) }

    fun getFleetOverview(forceRefresh: Boolean = false): FleetOverview {
        val snapshots = getAllSnapshots(forceRefresh)
        val summaries = snapshots.map { it.summary }
        return FleetOverview(
            generatedAt = Instant.now(),
            clusterCount = summaries.size,
            healthyClusters = summaries.count { it.health == HealthStatus.HEALTHY },
            degradedClusters = summaries.count { it.health == HealthStatus.DEGRADED },
            criticalClusters = summaries.count { it.health == HealthStatus.CRITICAL || it.health == HealthStatus.UNREACHABLE },
            totalBrokers = summaries.sumOf { it.brokerCount },
            totalTopics = summaries.sumOf { it.topicCount },
            totalPartitions = summaries.sumOf { it.partitionCount },
            totalUnderReplicatedPartitions = summaries.sumOf { it.underReplicatedPartitions },
            totalOfflinePartitions = summaries.sumOf { it.offlinePartitions },
            totalAzViolations = summaries.sumOf { it.azViolationCount },
            totalHotBrokers = summaries.sumOf { it.hotBrokerCount },
            totalUnusedTopics = summaries.sumOf { it.unusedTopicCount },
            totalStorageBytes = summaries.sumOf { it.totalStorageBytes },
            totalReclaimableBytes = summaries.sumOf { it.reclaimableBytes },
            estimatedMonthlySavingsUsd = ((summaries.sumOf { it.estimatedMonthlySavingsUsd }) * 100.0).roundToLong() / 100.0,
            storageCostPerGbMonthUsd = analysisConfig.storageCostPerGbMonthUsd,
            clusters = summaries
        )
    }

    private fun unreachableSnapshot(inspector: ClusterInspector, errorMsg: String, now: Instant): ClusterSnapshot =
        ClusterSnapshot(
            summary = ClusterSummary(
                id = inspector.clusterId,
                name = inspector.clusterName,
                environment = Environment.PROD,
                region = "unknown",
                bootstrapServers = "unavailable",
                health = HealthStatus.UNREACHABLE,
                quorumStatus = QuorumStatus.UNKNOWN,
                brokerCount = 0,
                availabilityZones = emptyList(),
                topicCount = 0,
                partitionCount = 0,
                underReplicatedPartitions = 0,
                offlinePartitions = 0,
                azViolationCount = 0,
                hotBrokerCount = 0,
                unusedTopicCount = 0,
                maxBrokerDiskPct = 0.0,
                totalStorageBytes = 0L,
                reclaimableBytes = 0L,
                estimatedMonthlySavingsUsd = 0.0,
                recommendationCount = 0,
                fetchedAt = now,
                error = errorMsg
            ),
            quorum = QuorumState(
                status = QuorumStatus.UNKNOWN,
                mode = "UNKNOWN",
                leaderId = null,
                leaderEpoch = 0L,
                highWatermark = 0L,
                voters = emptyList(),
                observers = emptyList(),
                maxVoterLag = 0L,
                notes = listOf(errorMsg)
            ),
            brokers = emptyList(),
            topics = emptyList(),
            recommendations = emptyList(),
            diskStats = ClusterDiskStats(0L, 0L, 0.0, 0.0, 0.0, 1.0, emptyList())
        )

    override fun close() {
        inspectorMap.values.forEach {
            try { it.close() } catch (_: Exception) {}
        }
    }
}
