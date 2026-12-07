package com.quorumlens.storage

import com.quorumlens.model.BrokerDiskHistoryPoint
import com.quorumlens.model.ClusterDetailView
import com.quorumlens.model.ClusterHistoryPoint
import com.quorumlens.model.ClusterHistoryResponse
import com.quorumlens.model.ClusterSnapshot
import com.quorumlens.model.ClusterSummary
import com.quorumlens.model.CrossClusterTopicHit
import com.quorumlens.model.PageResponse
import com.quorumlens.model.Recommendation
import com.quorumlens.model.RecommendationCategory
import com.quorumlens.model.Severity
import com.quorumlens.model.TopicAudit
import com.quorumlens.model.TopicUsageStatus

/**
 * Storage contract for cluster snapshots, indexed topic/recommendation queries, and metric history.
 * Backed by local SQLite (WAL mode) by default; designed to be cleanly swappable to PostgreSQL later.
 */
interface SnapshotRepository : AutoCloseable {

    /** Persists a full analyzed snapshot atomically and appends history points (when READY). */
    fun saveSnapshot(snapshot: ClusterSnapshot, recordHistory: Boolean = true)

    /** Appends explicit historical points (used for demo seeding or backfills). */
    fun saveHistoryPoints(
        clusterPoints: List<ClusterHistoryPoint>,
        brokerPoints: List<BrokerDiskHistoryPoint>
    )

    /** Returns all persisted cluster summaries (for instant stale-while-revalidate startup). */
    fun loadAllClusterSummaries(): List<ClusterSummary>

    /** Loads a full snapshot (including partitions) for a cluster, e.g., for reassignment planning or export. */
    fun loadFullSnapshot(clusterId: String): ClusterSnapshot?

    /** Loads lightweight cluster detail view (brokers, quorum, facets, history, top items — without bulk topics). */
    fun loadClusterDetail(clusterId: String, historyHours: Int = 168): ClusterDetailView?

    /** Server-side filtered and paginated topic query (without inline partition arrays). */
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
    ): PageResponse<TopicAudit>

    /** Loads a single topic with its full per-partition audit list (lazy drawer load). */
    fun loadTopicDetail(clusterId: String, topicName: String): TopicAudit?

    /** Server-side filtered and paginated recommendations query. */
    fun queryRecommendations(
        clusterId: String,
        category: RecommendationCategory? = null,
        severity: Severity? = null,
        page: Int = 1,
        pageSize: Int = 50
    ): PageResponse<Recommendation>

    /** Cross-cluster indexed topic search across the entire fleet. */
    fun searchTopicsAcrossClusters(query: String, limit: Int = 50): List<CrossClusterTopicHit>

    /** Returns time-series history for cluster totals and per-broker disk usage. */
    fun loadClusterHistory(clusterId: String, hours: Int = 168): ClusterHistoryResponse

    /** Returns number of recorded cluster_history points for a cluster. */
    fun countHistoryPoints(clusterId: String): Int

    override fun close() {}
}
