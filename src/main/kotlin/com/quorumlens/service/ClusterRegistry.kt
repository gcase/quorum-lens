package com.quorumlens.service

import com.quorumlens.analysis.WasteAndHealthAnalyzer
import com.quorumlens.config.AnalysisConfig
import com.quorumlens.kafka.ClusterInspector
import com.quorumlens.model.ClusterDiskStats
import com.quorumlens.model.ClusterLoadState
import com.quorumlens.model.ClusterSnapshot
import com.quorumlens.model.ClusterSummary
import com.quorumlens.model.FleetOverview
import com.quorumlens.model.HealthStatus
import com.quorumlens.model.QuorumState
import com.quorumlens.model.QuorumStatus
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
 * Thread-safe, non-blocking multi-cluster registry.
 *
 * Inspects clusters in parallel using a bounded worker pool (default 5 concurrent inspections)
 * so large fleets (dozens or hundreds of clusters) never block startup or UI rendering.
 * Each cluster transitions independently from LOADING -> READY (or UNREACHABLE).
 */
class ClusterRegistry(
    inspectors: List<ClusterInspector>,
    private val analysisConfig: AnalysisConfig = AnalysisConfig(),
    private val analyzer: WasteAndHealthAnalyzer = WasteAndHealthAnalyzer(analysisConfig),
    eagerStart: Boolean = true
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
        @Volatile var snapshot: ClusterSnapshot? = null
        @Volatile var expiresAt: Instant = Instant.EPOCH
        @Volatile var inFlight: CompletableFuture<ClusterSnapshot>? = null
    }

    private val slots = ConcurrentHashMap<String, ClusterSlot>().apply {
        orderedIds.forEach { put(it, ClusterSlot()) }
    }

    init {
        if (eagerStart && orderedIds.isNotEmpty()) {
            triggerRefreshAll(force = true)
        }
    }

    fun listClusterIds(): List<String> = orderedIds

    fun maxConcurrentInspections(): Int = maxConcurrent

    /**
     * Queues background inspection for all configured clusters across the bounded worker pool.
     * Returns immediately without blocking.
     */
    fun triggerRefreshAll(force: Boolean = true) {
        orderedIds.forEach { id -> scheduleRefresh(id, force = force) }
    }

    /**
     * Queues background inspection for a single cluster (deduplicated if one is already in flight).
     */
    fun scheduleRefresh(clusterId: String, force: Boolean = false): CompletableFuture<ClusterSnapshot>? {
        val inspector = inspectorMap[clusterId] ?: return null
        val slot = slots.computeIfAbsent(clusterId) { ClusterSlot() }
        val now = Instant.now()

        synchronized(slot) {
            val existingFlight = slot.inFlight
            if (existingFlight != null && !existingFlight.isDone) {
                return existingFlight
            }
            val current = slot.snapshot
            if (!force && current != null && now.isBefore(slot.expiresAt)) {
                return CompletableFuture.completedFuture(current)
            }

            val future = CompletableFuture<ClusterSnapshot>()
            slot.inFlight = future

            try {
                executor.execute {
                    val result = runInspection(inspector)
                    val completedAt = Instant.now()
                    synchronized(slot) {
                        slot.snapshot = result
                        slot.expiresAt = completedAt.plus(cacheTtl)
                        if (slot.inFlight === future) {
                            slot.inFlight = null
                        }
                    }
                    future.complete(result)
                }
            } catch (ex: Exception) {
                synchronized(slot) {
                    if (slot.inFlight === future) {
                        slot.inFlight = null
                    }
                }
                val fallback = unreachableSnapshot(inspector, ex.message ?: "Inspection pool rejected task", Instant.now())
                future.complete(fallback)
            }

            return future
        }
    }

    /**
     * Returns the current snapshot for [clusterId].
     * By default [wait] is false: returns immediately with READY data or a LOADING placeholder
     * while inspection runs in the background. Pass [wait] = true to await completion.
     */
    fun getSnapshot(
        clusterId: String,
        forceRefresh: Boolean = false,
        wait: Boolean = false
    ): ClusterSnapshot? {
        val inspector = inspectorMap[clusterId] ?: return null
        val slot = slots.computeIfAbsent(clusterId) { ClusterSlot() }
        val now = Instant.now()

        val needsRefresh = forceRefresh || slot.snapshot == null || !now.isBefore(slot.expiresAt)
        val future = if (needsRefresh) scheduleRefresh(clusterId, force = forceRefresh) else slot.inFlight

        if (wait && future != null) {
            return future.join()
        }

        val cached = slot.snapshot
        val isRefreshing = slot.inFlight?.let { !it.isDone } ?: false
        return if (cached != null) {
            if (isRefreshing) {
                cached.copy(summary = cached.summary.copy(refreshing = true))
            } else {
                cached
            }
        } else {
            loadingSnapshot(inspector, now)
        }
    }

    /**
     * Non-blocking snapshot list for all clusters (ordered as configured).
     * Ready clusters return full data; pending clusters return LOADING placeholders.
     */
    fun getAllSnapshots(forceRefresh: Boolean = false): List<ClusterSnapshot> {
        if (forceRefresh) {
            triggerRefreshAll(force = true)
        }
        return orderedIds.mapNotNull { getSnapshot(it, forceRefresh = false, wait = false) }
    }

    /**
     * Non-blocking fleet overview aggregating all ready clusters and reporting live load progress.
     */
    fun getFleetOverview(forceRefresh: Boolean = false, search: String? = null): FleetOverview {
        val snapshots = getAllSnapshots(forceRefresh)
        val allSummaries = snapshots.map { it.summary }

        val needle = search?.trim()?.lowercase().orEmpty()
        val summaries = if (needle.isEmpty()) {
            allSummaries
        } else {
            allSummaries.filter { s ->
                s.name.lowercase().contains(needle) ||
                    s.id.lowercase().contains(needle) ||
                    s.region.lowercase().contains(needle) ||
                    s.environment.name.lowercase().contains(needle)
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

    /**
     * Blocks until all currently in-flight inspections complete (primarily for tests & CLI readiness).
     */
    fun awaitAllReady(timeout: Duration = Duration.ofSeconds(15)) {
        val futures = orderedIds.mapNotNull { id ->
            val slot = slots[id]
            if (slot?.snapshot == null) scheduleRefresh(id, force = false) else slot.inFlight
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
    }
}
