package com.quorumlens.service

import com.quorumlens.analysis.WasteAndHealthAnalyzer
import com.quorumlens.config.AnalysisConfig
import com.quorumlens.kafka.ClusterInspector
import com.quorumlens.model.BrokerDiskHistoryPoint
import com.quorumlens.model.ClusterDetailView
import com.quorumlens.model.ClusterDiskStats
import com.quorumlens.model.ClusterHistoryPoint
import com.quorumlens.model.ClusterHistoryResponse
import com.quorumlens.model.ClusterLoadState
import com.quorumlens.model.ClusterSnapshot
import com.quorumlens.model.ClusterSummary
import com.quorumlens.model.CrossClusterTopicHit
import com.quorumlens.model.FleetOverview
import com.quorumlens.model.HealthStatus
import com.quorumlens.model.PageResponse
import com.quorumlens.model.QuorumState
import com.quorumlens.model.QuorumStatus
import com.quorumlens.model.Recommendation
import com.quorumlens.model.RecommendationCategory
import com.quorumlens.model.Severity
import com.quorumlens.model.TopicAudit
import com.quorumlens.model.TopicUsageStatus
import com.quorumlens.storage.SnapshotRepository
import com.quorumlens.storage.SqliteSnapshotRepository
import org.slf4j.LoggerFactory
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.roundToLong

/**
 * Thread-safe, non-blocking multi-cluster registry backed by [SnapshotRepository] (local SQLite WAL by default).
 *
 * - Inspects clusters in parallel using a bounded worker pool (default 5 concurrent inspections).
 * - Keeps only lightweight [ClusterSummary] metadata in memory while persisting topics, partitions,
 *   recommendations, and time-series rollups (`cluster_history`, `broker_disk_history`) to SQLite.
 * - Supports instant stale-while-revalidate startup from existing SQLite data.
 */
class ClusterRegistry(
    inspectors: List<ClusterInspector>,
    private val analysisConfig: AnalysisConfig = AnalysisConfig(),
    private val analyzer: WasteAndHealthAnalyzer = WasteAndHealthAnalyzer(analysisConfig),
    val repository: SnapshotRepository = SqliteSnapshotRepository(":memory:", analysisConfig.historyRetentionDays),
    eagerStart: Boolean = true,
    private val seedDemoHistory: Boolean = false
) : AutoCloseable {

    private val logger = LoggerFactory.getLogger(javaClass)
    private val inspectorMap: Map<String, ClusterInspector> = inspectors.associateBy { it.clusterId }
    private val orderedIds: List<String> = inspectors.map { it.clusterId }
    private val cacheTtl = Duration.ofSeconds(analysisConfig.cacheTtlSeconds.coerceAtLeast(1L))
    private val maxConcurrent = analysisConfig.maxConcurrentInspections.coerceAtLeast(1)

    private val threadCounter = AtomicInteger(1)
    private val executor: ExecutorService = Executors.newFixedThreadPool(maxConcurrent) { runnable ->
        Thread(runnable, "quorumlens-inspector-${threadCounter.getAndIncrement()}").apply {
            isDaemon = true
        }
    }

    private class ClusterSlot {
        @Volatile var summary: ClusterSummary? = null
        @Volatile var expiresAt: Instant = Instant.EPOCH
        @Volatile var inFlight: CompletableFuture<ClusterSummary>? = null
    }

    private val slots = ConcurrentHashMap<String, ClusterSlot>().apply {
        orderedIds.forEach { put(it, ClusterSlot()) }
    }

    init {
        // Stale-while-revalidate: hydrate previously persisted summaries from SQLite so restarts are instant
        val persisted = runCatching { repository.loadAllClusterSummaries() }.getOrDefault(emptyList())
        persisted.forEach { summary ->
            val slot = slots[summary.id]
            if (slot != null) {
                slot.summary = summary.copy(refreshing = eagerStart)
                slot.expiresAt = Instant.EPOCH
            }
        }
        if (persisted.isNotEmpty()) {
            logger.info("Hydrated ${persisted.size} cluster summary(s) from SQLite cache")
        }

        if (eagerStart && orderedIds.isNotEmpty()) {
            triggerRefreshAll(force = true)
        }
    }

    fun listClusterIds(): List<String> = orderedIds

    fun maxConcurrentInspections(): Int = maxConcurrent

    fun triggerRefreshAll(force: Boolean = true) {
        orderedIds.forEach { id -> scheduleRefresh(id, force = force) }
    }

    fun scheduleRefresh(clusterId: String, force: Boolean = false): CompletableFuture<ClusterSummary>? {
        val inspector = inspectorMap[clusterId] ?: return null
        val slot = slots.computeIfAbsent(clusterId) { ClusterSlot() }
        val now = Instant.now()

        synchronized(slot) {
            val existingFlight = slot.inFlight
            if (existingFlight != null && !existingFlight.isDone) {
                return existingFlight
            }
            val current = slot.summary
            if (!force && current != null && now.isBefore(slot.expiresAt)) {
                return CompletableFuture.completedFuture(current)
            }

            val future = CompletableFuture<ClusterSummary>()
            slot.inFlight = future

            try {
                executor.execute {
                    val snapshot = runInspection(inspector)
                    val completedAt = Instant.now()
                    try {
                        if (seedDemoHistory && snapshot.summary.loadState == ClusterLoadState.READY &&
                            repository.countHistoryPoints(clusterId) == 0
                        ) {
                            seedSyntheticHistory(snapshot)
                        }
                        repository.saveSnapshot(snapshot, recordHistory = true)
                    } catch (ex: Exception) {
                        logger.error("Failed persisting snapshot for '$clusterId' to SQLite: ${ex.message}", ex)
                    }
                    synchronized(slot) {
                        slot.summary = snapshot.summary
                        slot.expiresAt = completedAt.plus(cacheTtl)
                        if (slot.inFlight === future) {
                            slot.inFlight = null
                        }
                    }
                    future.complete(snapshot.summary)
                }
            } catch (ex: Exception) {
                synchronized(slot) {
                    if (slot.inFlight === future) {
                        slot.inFlight = null
                    }
                }
                val fallback = unreachableSnapshot(inspector, ex.message ?: "Inspection pool rejected task", Instant.now())
                future.complete(fallback.summary)
            }

            return future
        }
    }

    /**
     * Returns lightweight cluster detail (summary, quorum, brokers, facets, top items, and history)
     * without loading thousands of topics or partitions into memory.
     */
    fun getClusterDetail(
        clusterId: String,
        historyHours: Int = 168,
        forceRefresh: Boolean = false,
        wait: Boolean = false
    ): ClusterDetailView? {
        val inspector = inspectorMap[clusterId] ?: return null
        val slot = slots.computeIfAbsent(clusterId) { ClusterSlot() }
        val now = Instant.now()

        val needsRefresh = forceRefresh || slot.summary == null || !now.isBefore(slot.expiresAt)
        val future = if (needsRefresh) scheduleRefresh(clusterId, force = forceRefresh) else slot.inFlight
        if (wait && future != null) {
            future.join()
        }

        val isRefreshing = slot.inFlight?.let { !it.isDone } ?: false
        val detail = repository.loadClusterDetail(clusterId, historyHours)
        return if (detail != null) {
            if (isRefreshing) detail.copy(summary = detail.summary.copy(refreshing = true)) else detail
        } else {
            val loading = loadingSnapshot(inspector, now)
            ClusterDetailView(
                summary = loading.summary,
                quorum = loading.quorum,
                brokers = emptyList(),
                diskStats = loading.diskStats,
                topTopicsBySize = emptyList(),
                topRecommendations = emptyList(),
                topicFacets = com.quorumlens.model.TopicFacets(0, 0, 0, 0, 0, 0, 0, 0),
                history = emptyList(),
                brokerHistory = emptyMap()
            )
        }
    }

    /**
     * Loads a full cluster snapshot (including all topics and partitions) from SQLite,
     * or returns a non-blocking LOADING placeholder if not yet inspected.
     */
    fun getSnapshot(
        clusterId: String,
        forceRefresh: Boolean = false,
        wait: Boolean = false
    ): ClusterSnapshot? {
        val inspector = inspectorMap[clusterId] ?: return null
        val slot = slots.computeIfAbsent(clusterId) { ClusterSlot() }
        val now = Instant.now()

        val needsRefresh = forceRefresh || slot.summary == null || !now.isBefore(slot.expiresAt)
        val future = if (needsRefresh) scheduleRefresh(clusterId, force = forceRefresh) else slot.inFlight

        if (wait && future != null) {
            future.join()
        }

        val isRefreshing = slot.inFlight?.let { !it.isDone } ?: false
        val persisted = repository.loadFullSnapshot(clusterId)
        return if (persisted != null) {
            if (isRefreshing) persisted.copy(summary = persisted.summary.copy(refreshing = true)) else persisted
        } else {
            loadingSnapshot(inspector, now)
        }
    }

    fun getAllSummaries(forceRefresh: Boolean = false): List<ClusterSummary> {
        if (forceRefresh) {
            triggerRefreshAll(force = true)
        }
        val now = Instant.now()
        return orderedIds.mapNotNull { id ->
            val inspector = inspectorMap[id] ?: return@mapNotNull null
            val slot = slots.computeIfAbsent(id) { ClusterSlot() }
            if (slot.summary == null && (slot.inFlight == null || slot.inFlight?.isDone == true)) {
                scheduleRefresh(id, force = false)
            } else if (slot.summary != null && !now.isBefore(slot.expiresAt)) {
                scheduleRefresh(id, force = false)
            }
            val isRefreshing = slot.inFlight?.let { !it.isDone } ?: false
            slot.summary?.let { s -> if (isRefreshing) s.copy(refreshing = true) else s }
                ?: loadingSnapshot(inspector, now).summary
        }
    }

    fun getFleetOverview(forceRefresh: Boolean = false, search: String? = null): FleetOverview {
        val allSummaries = getAllSummaries(forceRefresh)

        val needle = search?.trim()?.lowercase().orEmpty()
        val summaries = if (needle.isEmpty()) {
            allSummaries
        } else {
            allSummaries.filter { s ->
                s.name.lowercase().contains(needle) ||
                    s.id.lowercase().contains(needle) ||
                    s.region.lowercase().contains(needle) ||
                    s.environment.name.lowercase().contains(needle) ||
                    s.metadataMode.lowercase().contains(needle)
            }
        }

        val ready = summaries.filter { it.loadState != ClusterLoadState.LOADING }
        val loadingCount = summaries.count { it.loadState == ClusterLoadState.LOADING }

        return FleetOverview(
            generatedAt = Instant.now(),
            clusterCount = summaries.size,
            readyClusters = ready.size,
            loadingClusters = loadingCount,
            maxConcurrentInspections = maxConcurrent,
            healthyClusters = ready.count { it.health == HealthStatus.HEALTHY },
            degradedClusters = ready.count { it.health == HealthStatus.DEGRADED },
            criticalClusters = ready.count { it.health == HealthStatus.CRITICAL || it.health == HealthStatus.UNREACHABLE },
            totalBrokers = ready.sumOf { it.brokerCount },
            totalTopics = ready.sumOf { it.topicCount },
            totalPartitions = ready.sumOf { it.partitionCount },
            totalUnderReplicatedPartitions = ready.sumOf { it.underReplicatedPartitions },
            totalOfflinePartitions = ready.sumOf { it.offlinePartitions },
            totalAzViolations = ready.sumOf { it.azViolationCount },
            totalHotBrokers = ready.sumOf { it.hotBrokerCount },
            totalUnusedTopics = ready.sumOf { it.unusedTopicCount },
            totalStorageBytes = ready.sumOf { it.totalStorageBytes },
            totalReclaimableBytes = ready.sumOf { it.reclaimableBytes },
            estimatedMonthlySavingsUsd = ((ready.sumOf { it.estimatedMonthlySavingsUsd }) * 100.0).roundToLong() / 100.0,
            storageCostPerGbMonthUsd = analysisConfig.storageCostPerGbMonthUsd,
            clusters = summaries
        )
    }

    fun queryTopics(
        clusterId: String,
        search: String? = null,
        status: TopicUsageStatus? = null,
        urpOnly: Boolean = false,
        azIssueOnly: Boolean = false,
        unusedOrStaleOnly: Boolean = false,
        wasteOnly: Boolean = false,
        staleMinDays: Long? = null,
        page: Int = 1,
        pageSize: Int = 100
    ): PageResponse<TopicAudit>? {
        if (clusterId !in inspectorMap) return null
        return repository.queryTopics(
            clusterId = clusterId,
            search = search,
            status = status,
            urpOnly = urpOnly,
            azIssueOnly = azIssueOnly,
            unusedOrStaleOnly = unusedOrStaleOnly,
            wasteOnly = wasteOnly,
            staleMinDays = staleMinDays,
            page = page,
            pageSize = pageSize
        )
    }

    fun getTopicDetail(clusterId: String, topicName: String): TopicAudit? {
        if (clusterId !in inspectorMap) return null
        return repository.loadTopicDetail(clusterId, topicName)
    }

    fun queryRecommendations(
        clusterId: String,
        category: RecommendationCategory? = null,
        severity: Severity? = null,
        page: Int = 1,
        pageSize: Int = 50
    ): PageResponse<Recommendation>? {
        if (clusterId !in inspectorMap) return null
        return repository.queryRecommendations(clusterId, category, severity, page, pageSize)
    }

    fun searchTopicsAcrossClusters(query: String, limit: Int = 50): List<CrossClusterTopicHit> =
        repository.searchTopicsAcrossClusters(query, limit)

    fun getClusterHistory(clusterId: String, hours: Int = 168): ClusterHistoryResponse? {
        if (clusterId !in inspectorMap) return null
        return repository.loadClusterHistory(clusterId, hours)
    }

    fun awaitAllReady(timeout: Duration = Duration.ofSeconds(15)) {
        val futures = orderedIds.mapNotNull { id ->
            val slot = slots[id]
            if (slot?.summary == null) scheduleRefresh(id, force = false) else slot.inFlight
        }
        if (futures.isNotEmpty()) {
            CompletableFuture.allOf(*futures.toTypedArray()).get(timeout.toMillis(), TimeUnit.MILLISECONDS)
        }
    }

    private fun runInspection(inspector: ClusterInspector): ClusterSnapshot {
        return try {
            val telemetry = inspector.inspect()
            val analyzed = analyzer.analyze(telemetry)
            analyzed.copy(
                summary = analyzed.summary.copy(
                    loadState = ClusterLoadState.READY,
                    refreshing = false
                )
            )
        } catch (ex: Exception) {
            logger.error("Failed inspecting Kafka cluster '${inspector.clusterId}': ${ex.message}", ex)
            unreachableSnapshot(inspector, ex.message ?: "Unable to connect to Kafka bootstrap servers", Instant.now())
        }
    }

    /**
     * Seeds 14 realistic historical points spanning the past 7 days in Demo mode so
     * Total Storage vs. Reclaimable Waste charts are immediately populated on first launch.
     */
    private fun seedSyntheticHistory(current: ClusterSnapshot) {
        val s = current.summary
        val now = s.fetchedAt
        val clusterPoints = mutableListOf<ClusterHistoryPoint>()
        val brokerPoints = mutableListOf<BrokerDiskHistoryPoint>()

        val steps = 14
        for (i in steps downTo 1) {
            val ts = now.minus(Duration.ofHours(i * 12L))
            val progress = (steps - i).toDouble() / steps.toDouble()
            // Gentle realistic growth curve leading into the current live snapshot
            val storageFactor = 0.84 + (0.16 * progress) + (if (i % 3 == 0) 0.012 else -0.006)
            val wasteFactor = 0.72 + (0.28 * progress) + (if (i % 4 == 0) 0.015 else 0.0)

            val histTotal = (s.totalStorageBytes * storageFactor).roundToLong().coerceAtLeast(0L)
            val histReclaimable = (s.reclaimableBytes * wasteFactor).roundToLong().coerceIn(0L, histTotal)
            val histSavings = ((s.estimatedMonthlySavingsUsd * wasteFactor) * 100.0).roundToLong() / 100.0
            val histMaxDisk = ((current.diskStats.maxUsagePct * storageFactor) * 100.0).roundToLong() / 100.0
            val histAvgDisk = ((current.diskStats.avgUsagePct * storageFactor) * 100.0).roundToLong() / 100.0

            clusterPoints += ClusterHistoryPoint(
                clusterId = s.id,
                recordedAt = ts,
                health = s.health,
                quorumStatus = s.quorumStatus,
                maxVoterLag = current.quorum.maxVoterLag,
                brokerCount = s.brokerCount,
                topicCount = s.topicCount,
                partitionCount = s.partitionCount,
                urpCount = if (i % 5 == 0) s.underReplicatedPartitions else maxOf(0, s.underReplicatedPartitions - 1),
                offlinePartitionCount = s.offlinePartitions,
                azViolationCount = s.azViolationCount,
                hotBrokerCount = s.hotBrokerCount,
                unusedTopicCount = s.unusedTopicCount,
                totalStorageBytes = histTotal,
                reclaimableBytes = histReclaimable,
                estimatedMonthlySavingsUsd = histSavings,
                maxBrokerDiskPct = histMaxDisk,
                avgBrokerDiskPct = histAvgDisk,
                diskSkewRatio = current.diskStats.skewRatioMaxToMean
            )

            current.brokers.forEach { b ->
                val bFactor = 0.84 + (0.16 * progress)
                brokerPoints += BrokerDiskHistoryPoint(
                    clusterId = s.id,
                    brokerId = b.id,
                    recordedAt = ts,
                    diskUsedBytes = (b.diskUsedBytes * bFactor).roundToLong().coerceAtLeast(0L),
                    diskUsagePct = ((b.diskUsagePct * bFactor) * 100.0).roundToLong() / 100.0,
                    partitionCount = b.partitionCount,
                    leaderCount = b.leaderCount
                )
            }
        }

        repository.saveHistoryPoints(clusterPoints, brokerPoints)
    }

    private fun loadingSnapshot(inspector: ClusterInspector, now: Instant): ClusterSnapshot =
        ClusterSnapshot(
            summary = ClusterSummary(
                id = inspector.clusterId,
                name = inspector.clusterName,
                environment = inspector.environment,
                region = inspector.region,
                bootstrapServers = inspector.bootstrapServers,
                health = HealthStatus.LOADING,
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
                loadState = ClusterLoadState.LOADING,
                refreshing = true
            ),
            quorum = QuorumState(
                status = QuorumStatus.UNKNOWN,
                mode = "LOADING",
                leaderId = null,
                leaderEpoch = 0L,
                highWatermark = 0L,
                voters = emptyList(),
                observers = emptyList(),
                maxVoterLag = 0L,
                notes = listOf("Inspecting Kafka cluster telemetry in background…")
            ),
            brokers = emptyList(),
            topics = emptyList(),
            recommendations = emptyList(),
            diskStats = ClusterDiskStats(0L, 0L, 0.0, 0.0, 0.0, 1.0, emptyList())
        )

    private fun unreachableSnapshot(inspector: ClusterInspector, errorMsg: String, now: Instant): ClusterSnapshot =
        ClusterSnapshot(
            summary = ClusterSummary(
                id = inspector.clusterId,
                name = inspector.clusterName,
                environment = inspector.environment,
                region = inspector.region,
                bootstrapServers = inspector.bootstrapServers.ifBlank { "unavailable" },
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
                loadState = ClusterLoadState.UNREACHABLE,
                refreshing = false,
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
        executor.shutdownNow()
        inspectorMap.values.forEach {
            try { it.close() } catch (_: Exception) {}
        }
        try { repository.close() } catch (_: Exception) {}
    }
}
