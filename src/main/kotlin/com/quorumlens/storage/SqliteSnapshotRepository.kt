package com.quorumlens.storage

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.quorumlens.model.BrokerAudit
import com.quorumlens.model.BrokerDiskHistoryPoint
import com.quorumlens.model.ClusterDetailView
import com.quorumlens.model.ClusterDiskStats
import com.quorumlens.model.ClusterHistoryPoint
import com.quorumlens.model.ClusterHistoryResponse
import com.quorumlens.model.ClusterLoadState
import com.quorumlens.model.ClusterSnapshot
import com.quorumlens.model.ClusterSummary
import com.quorumlens.model.CrossClusterTopicHit
import com.quorumlens.model.Environment
import com.quorumlens.model.HealthStatus
import com.quorumlens.model.PageResponse
import com.quorumlens.model.PartitionAudit
import com.quorumlens.model.QuorumState
import com.quorumlens.model.QuorumStatus
import com.quorumlens.model.Recommendation
import com.quorumlens.model.RecommendationCategory
import com.quorumlens.model.Severity
import com.quorumlens.model.TopicAudit
import com.quorumlens.model.TopicFacets
import com.quorumlens.model.TopicUsageStatus
import org.slf4j.LoggerFactory
import java.io.File
import java.sql.Connection
import java.sql.DriverManager
import java.sql.Types
import java.time.Duration
import java.time.Instant
import java.util.concurrent.locks.ReentrantReadWriteLock
import kotlin.concurrent.read
import kotlin.concurrent.write
import kotlin.math.ceil

/**
 * Local SQLite (WAL mode) implementation of [SnapshotRepository] using plain JDBC.
 *
 * Designed for large fleets (dozens/hundreds of clusters, 5,000+ topics/cluster):
 *  - Atomic per-cluster batch upserts under a write lock while readers run concurrently
 *  - Indexed topic filtering, sorting, and server-side pagination without loading partition arrays
 *  - Lazy partition loading when inspecting an individual topic
 *  - Lightweight `cluster_history` and `broker_disk_history` rollups with automatic retention pruning
 */
class SqliteSnapshotRepository(
    dbPath: String = "data/quorumlens.db",
    private val historyRetentionDays: Int = 30
) : SnapshotRepository {

    private val logger = LoggerFactory.getLogger(javaClass)
    private val isInMemory = dbPath == ":memory:"
    private val jdbcUrl: String
    private val lock = ReentrantReadWriteLock()
    private val connection: Connection

    private val mapper: ObjectMapper = ObjectMapper()
        .registerKotlinModule()
        .registerModule(JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)

    init {
        if (!isInMemory) {
            val file = File(dbPath)
            file.parentFile?.mkdirs()
            jdbcUrl = "jdbc:sqlite:${file.absolutePath}"
        } else {
            jdbcUrl = "jdbc:sqlite::memory:"
        }

        connection = DriverManager.getConnection(jdbcUrl)
        initializeSchema()
        logger.info("Initialized SQLite SnapshotRepository ($jdbcUrl, retention=${historyRetentionDays}d)")
    }

    private fun initializeSchema() = lock.write {
        connection.createStatement().use { st ->
            if (!isInMemory) {
                st.execute("PRAGMA journal_mode=WAL;")
            }
            st.execute("PRAGMA synchronous=NORMAL;")
            st.execute("PRAGMA busy_timeout=5000;")
            st.execute("PRAGMA temp_store=MEMORY;")

            st.execute(
                """
                CREATE TABLE IF NOT EXISTS clusters (
                    cluster_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    environment TEXT NOT NULL,
                    region TEXT NOT NULL,
                    fetched_at_ms INTEGER NOT NULL,
                    summary_json TEXT NOT NULL,
                    quorum_json TEXT NOT NULL,
                    disk_stats_json TEXT NOT NULL
                );
                """.trimIndent()
            )

            st.execute(
                """
                CREATE TABLE IF NOT EXISTS brokers (
                    cluster_id TEXT NOT NULL,
                    broker_id INTEGER NOT NULL,
                    broker_json TEXT NOT NULL,
                    PRIMARY KEY (cluster_id, broker_id)
                );
                """.trimIndent()
            )

            st.execute(
                """
                CREATE TABLE IF NOT EXISTS topics (
                    cluster_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    name_lower TEXT NOT NULL,
                    usage_status TEXT NOT NULL,
                    partition_count INTEGER NOT NULL,
                    replication_factor INTEGER NOT NULL,
                    total_size_bytes INTEGER NOT NULL,
                    urp_count INTEGER NOT NULL,
                    offline_count INTEGER NOT NULL,
                    is_az_balanced INTEGER NOT NULL,
                    has_waste_flags INTEGER NOT NULL,
                    last_written_ms INTEGER,
                    days_since_last_write INTEGER,
                    write_staleness_tag TEXT,
                    topic_json TEXT NOT NULL,
                    PRIMARY KEY (cluster_id, name)
                );
                """.trimIndent()
            )
            st.execute("CREATE INDEX IF NOT EXISTS idx_topics_cluster_size ON topics(cluster_id, total_size_bytes DESC);")
            st.execute("CREATE INDEX IF NOT EXISTS idx_topics_cluster_name ON topics(cluster_id, name_lower);")
            st.execute("CREATE INDEX IF NOT EXISTS idx_topics_name_global ON topics(name_lower);")
            st.execute("CREATE INDEX IF NOT EXISTS idx_topics_cluster_stale ON topics(cluster_id, days_since_last_write);")

            st.execute(
                """
                CREATE TABLE IF NOT EXISTS topic_partitions (
                    cluster_id TEXT NOT NULL,
                    topic_name TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    partition_json TEXT NOT NULL,
                    PRIMARY KEY (cluster_id, topic_name, partition_id)
                );
                """.trimIndent()
            )

            st.execute(
                """
                CREATE TABLE IF NOT EXISTS recommendations (
                    cluster_id TEXT NOT NULL,
                    rec_id TEXT NOT NULL,
                    category TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    severity_rank INTEGER NOT NULL,
                    reclaimable_bytes INTEGER NOT NULL,
                    title TEXT NOT NULL,
                    rec_json TEXT NOT NULL,
                    PRIMARY KEY (cluster_id, rec_id)
                );
                """.trimIndent()
            )
            st.execute("CREATE INDEX IF NOT EXISTS idx_recs_cluster_sort ON recommendations(cluster_id, severity_rank ASC, reclaimable_bytes DESC, title ASC);")
            st.execute("CREATE INDEX IF NOT EXISTS idx_recs_cluster_cat ON recommendations(cluster_id, category);")

            st.execute(
                """
                CREATE TABLE IF NOT EXISTS cluster_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    cluster_id TEXT NOT NULL,
                    recorded_at_ms INTEGER NOT NULL,
                    health TEXT NOT NULL,
                    quorum_status TEXT NOT NULL,
                    max_voter_lag INTEGER NOT NULL,
                    broker_count INTEGER NOT NULL,
                    topic_count INTEGER NOT NULL,
                    partition_count INTEGER NOT NULL,
                    urp_count INTEGER NOT NULL,
                    offline_partition_count INTEGER NOT NULL,
                    az_violation_count INTEGER NOT NULL,
                    hot_broker_count INTEGER NOT NULL,
                    unused_topic_count INTEGER NOT NULL,
                    total_storage_bytes INTEGER NOT NULL,
                    reclaimable_bytes INTEGER NOT NULL,
                    estimated_monthly_savings_usd REAL NOT NULL,
                    max_broker_disk_pct REAL NOT NULL,
                    avg_broker_disk_pct REAL NOT NULL,
                    disk_skew_ratio REAL NOT NULL
                );
                """.trimIndent()
            )
            st.execute("CREATE INDEX IF NOT EXISTS idx_cluster_history_time ON cluster_history(cluster_id, recorded_at_ms DESC);")

            st.execute(
                """
                CREATE TABLE IF NOT EXISTS broker_disk_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    cluster_id TEXT NOT NULL,
                    broker_id INTEGER NOT NULL,
                    recorded_at_ms INTEGER NOT NULL,
                    disk_used_bytes INTEGER NOT NULL,
                    disk_usage_pct REAL NOT NULL,
                    partition_count INTEGER NOT NULL,
                    leader_count INTEGER NOT NULL
                );
                """.trimIndent()
            )
            st.execute("CREATE INDEX IF NOT EXISTS idx_broker_history_time ON broker_disk_history(cluster_id, broker_id, recorded_at_ms DESC);")
        }
    }

    override fun saveSnapshot(snapshot: ClusterSnapshot, recordHistory: Boolean) = lock.write {
        val clusterId = snapshot.summary.id
        val prevAutoCommit = connection.autoCommit
        connection.autoCommit = false
        try {
            // 1. Upsert cluster row
            connection.prepareStatement(
                """
                INSERT OR REPLACE INTO clusters
                (cluster_id, name, environment, region, fetched_at_ms, summary_json, quorum_json, disk_stats_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, clusterId)
                ps.setString(2, snapshot.summary.name)
                ps.setString(3, snapshot.summary.environment.name)
                ps.setString(4, snapshot.summary.region)
                ps.setLong(5, snapshot.summary.fetchedAt.toEpochMilli())
                ps.setString(6, mapper.writeValueAsString(snapshot.summary.copy(refreshing = false)))
                ps.setString(7, mapper.writeValueAsString(snapshot.quorum))
                ps.setString(8, mapper.writeValueAsString(snapshot.diskStats))
                ps.executeUpdate()
            }

            // 2. Replace brokers
            deleteByCluster("brokers", clusterId)
            if (snapshot.brokers.isNotEmpty()) {
                connection.prepareStatement(
                    "INSERT INTO brokers (cluster_id, broker_id, broker_json) VALUES (?, ?, ?)"
                ).use { ps ->
                    for (b in snapshot.brokers) {
                        ps.setString(1, clusterId)
                        ps.setInt(2, b.id)
                        ps.setString(3, mapper.writeValueAsString(b))
                        ps.addBatch()
                    }
                    ps.executeBatch()
                }
            }

            // 3. Replace topics (metadata without inline partitions) & topic_partitions
            deleteByCluster("topics", clusterId)
            deleteByCluster("topic_partitions", clusterId)
            if (snapshot.topics.isNotEmpty()) {
                connection.prepareStatement(
                    """
                    INSERT INTO topics (
                        cluster_id, name, name_lower, usage_status, partition_count, replication_factor,
                        total_size_bytes, urp_count, offline_count, is_az_balanced, has_waste_flags,
                        last_written_ms, days_since_last_write, write_staleness_tag, topic_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """.trimIndent()
                ).use { ps ->
                    for (t in snapshot.topics) {
                        val stripped = t.copy(partitions = emptyList())
                        ps.setString(1, clusterId)
                        ps.setString(2, t.name)
                        ps.setString(3, t.name.lowercase())
                        ps.setString(4, t.usageStatus.name)
                        ps.setInt(5, t.partitionCount)
                        ps.setInt(6, t.replicationFactor)
                        ps.setLong(7, t.totalSizeBytes)
                        ps.setInt(8, t.underReplicatedPartitions)
                        ps.setInt(9, t.offlinePartitions)
                        ps.setInt(10, if (t.isAzBalanced) 1 else 0)
                        ps.setInt(11, if (t.wasteFlags.isNotEmpty()) 1 else 0)
                        if (t.lastWrittenAt != null) ps.setLong(12, t.lastWrittenAt.toEpochMilli()) else ps.setNull(12, Types.BIGINT)
                        if (t.daysSinceLastWrite != null) ps.setLong(13, t.daysSinceLastWrite) else ps.setNull(13, Types.BIGINT)
                        if (t.writeStalenessTag != null) ps.setString(14, t.writeStalenessTag) else ps.setNull(14, Types.VARCHAR)
                        ps.setString(15, mapper.writeValueAsString(stripped))
                        ps.addBatch()
                    }
                    ps.executeBatch()
                }

                connection.prepareStatement(
                    "INSERT INTO topic_partitions (cluster_id, topic_name, partition_id, partition_json) VALUES (?, ?, ?, ?)"
                ).use { ps ->
                    var count = 0
                    for (t in snapshot.topics) {
                        for (p in t.partitions) {
                            ps.setString(1, clusterId)
                            ps.setString(2, t.name)
                            ps.setInt(3, p.partition)
                            ps.setString(4, mapper.writeValueAsString(p))
                            ps.addBatch()
                            if (++count % 2000 == 0) {
                                ps.executeBatch()
                            }
                        }
                    }
                    ps.executeBatch()
                }
            }

            // 4. Replace recommendations
            deleteByCluster("recommendations", clusterId)
            if (snapshot.recommendations.isNotEmpty()) {
                connection.prepareStatement(
                    """
                    INSERT INTO recommendations (
                        cluster_id, rec_id, category, severity, severity_rank, reclaimable_bytes, title, rec_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """.trimIndent()
                ).use { ps ->
                    for (r in snapshot.recommendations) {
                        ps.setString(1, clusterId)
                        ps.setString(2, r.id)
                        ps.setString(3, r.category.name)
                        ps.setString(4, r.severity.name)
                        ps.setInt(5, r.severity.ordinal)
                        ps.setLong(6, r.reclaimableBytes)
                        ps.setString(7, r.title)
                        ps.setString(8, mapper.writeValueAsString(r))
                        ps.addBatch()
                    }
                    ps.executeBatch()
                }
            }

            // 5. Append rollup history points (only for healthy/degraded/critical READY snapshots)
            if (recordHistory && snapshot.summary.loadState == ClusterLoadState.READY) {
                val s = snapshot.summary
                val point = ClusterHistoryPoint(
                    clusterId = clusterId,
                    recordedAt = s.fetchedAt,
                    health = s.health,
                    quorumStatus = s.quorumStatus,
                    maxVoterLag = snapshot.quorum.maxVoterLag,
                    brokerCount = s.brokerCount,
                    topicCount = s.topicCount,
                    partitionCount = s.partitionCount,
                    urpCount = s.underReplicatedPartitions,
                    offlinePartitionCount = s.offlinePartitions,
                    azViolationCount = s.azViolationCount,
                    hotBrokerCount = s.hotBrokerCount,
                    unusedTopicCount = s.unusedTopicCount,
                    totalStorageBytes = s.totalStorageBytes,
                    reclaimableBytes = s.reclaimableBytes,
                    estimatedMonthlySavingsUsd = s.estimatedMonthlySavingsUsd,
                    maxBrokerDiskPct = snapshot.diskStats.maxUsagePct,
                    avgBrokerDiskPct = snapshot.diskStats.avgUsagePct,
                    diskSkewRatio = snapshot.diskStats.skewRatioMaxToMean
                )
                val brokerPoints = snapshot.brokers.map { b ->
                    BrokerDiskHistoryPoint(
                        clusterId = clusterId,
                        brokerId = b.id,
                        recordedAt = s.fetchedAt,
                        diskUsedBytes = b.diskUsedBytes,
                        diskUsagePct = b.diskUsagePct,
                        partitionCount = b.partitionCount,
                        leaderCount = b.leaderCount
                    )
                }
                insertHistoryBatch(listOf(point), brokerPoints)
                pruneHistory(clusterId, s.fetchedAt)
            }

            connection.commit()
        } catch (ex: Exception) {
            try { connection.rollback() } catch (_: Exception) {}
            throw ex
        } finally {
            connection.autoCommit = prevAutoCommit
        }
    }

    override fun saveHistoryPoints(
        clusterPoints: List<ClusterHistoryPoint>,
        brokerPoints: List<BrokerDiskHistoryPoint>
    ) = lock.write {
        if (clusterPoints.isEmpty() && brokerPoints.isEmpty()) return@write
        val prevAutoCommit = connection.autoCommit
        connection.autoCommit = false
        try {
            insertHistoryBatch(clusterPoints, brokerPoints)
            connection.commit()
        } catch (ex: Exception) {
            try { connection.rollback() } catch (_: Exception) {}
            throw ex
        } finally {
            connection.autoCommit = prevAutoCommit
        }
    }

    private fun insertHistoryBatch(
        clusterPoints: List<ClusterHistoryPoint>,
        brokerPoints: List<BrokerDiskHistoryPoint>
    ) {
        if (clusterPoints.isNotEmpty()) {
            connection.prepareStatement(
                """
                INSERT INTO cluster_history (
                    cluster_id, recorded_at_ms, health, quorum_status, max_voter_lag,
                    broker_count, topic_count, partition_count, urp_count, offline_partition_count,
                    az_violation_count, hot_broker_count, unused_topic_count,
                    total_storage_bytes, reclaimable_bytes, estimated_monthly_savings_usd,
                    max_broker_disk_pct, avg_broker_disk_pct, disk_skew_ratio
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """.trimIndent()
            ).use { ps ->
                for (p in clusterPoints) {
                    ps.setString(1, p.clusterId)
                    ps.setLong(2, p.recordedAt.toEpochMilli())
                    ps.setString(3, p.health.name)
                    ps.setString(4, p.quorumStatus.name)
                    ps.setLong(5, p.maxVoterLag)
                    ps.setInt(6, p.brokerCount)
                    ps.setInt(7, p.topicCount)
                    ps.setInt(8, p.partitionCount)
                    ps.setInt(9, p.urpCount)
                    ps.setInt(10, p.offlinePartitionCount)
                    ps.setInt(11, p.azViolationCount)
                    ps.setInt(12, p.hotBrokerCount)
                    ps.setInt(13, p.unusedTopicCount)
                    ps.setLong(14, p.totalStorageBytes)
                    ps.setLong(15, p.reclaimableBytes)
                    ps.setDouble(16, p.estimatedMonthlySavingsUsd)
                    ps.setDouble(17, p.maxBrokerDiskPct)
                    ps.setDouble(18, p.avgBrokerDiskPct)
                    ps.setDouble(19, p.diskSkewRatio)
                    ps.addBatch()
                }
                ps.executeBatch()
            }
        }

        if (brokerPoints.isNotEmpty()) {
            connection.prepareStatement(
                """
                INSERT INTO broker_disk_history (
                    cluster_id, broker_id, recorded_at_ms, disk_used_bytes, disk_usage_pct, partition_count, leader_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """.trimIndent()
            ).use { ps ->
                for (b in brokerPoints) {
                    ps.setString(1, b.clusterId)
                    ps.setInt(2, b.brokerId)
                    ps.setLong(3, b.recordedAt.toEpochMilli())
                    ps.setLong(4, b.diskUsedBytes)
                    ps.setDouble(5, b.diskUsagePct)
                    ps.setInt(6, b.partitionCount)
                    ps.setInt(7, b.leaderCount)
                    ps.addBatch()
                }
                ps.executeBatch()
            }
        }
    }

    private fun pruneHistory(clusterId: String, now: Instant) {
        val cutoffMs = now.minus(Duration.ofDays(historyRetentionDays.toLong().coerceAtLeast(1L))).toEpochMilli()
        connection.prepareStatement("DELETE FROM cluster_history WHERE cluster_id = ? AND recorded_at_ms < ?").use { ps ->
            ps.setString(1, clusterId)
            ps.setLong(2, cutoffMs)
            ps.executeUpdate()
        }
        connection.prepareStatement("DELETE FROM broker_disk_history WHERE cluster_id = ? AND recorded_at_ms < ?").use { ps ->
            ps.setString(1, clusterId)
            ps.setLong(2, cutoffMs)
            ps.executeUpdate()
        }
    }

    private fun deleteByCluster(table: String, clusterId: String) {
        connection.prepareStatement("DELETE FROM $table WHERE cluster_id = ?").use { ps ->
            ps.setString(1, clusterId)
            ps.executeUpdate()
        }
    }

    override fun loadAllClusterSummaries(): List<ClusterSummary> = lock.read {
        val list = mutableListOf<ClusterSummary>()
        connection.prepareStatement("SELECT summary_json FROM clusters").use { ps ->
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    list += mapper.readValue(rs.getString(1), ClusterSummary::class.java)
                }
            }
        }
        list
    }

    override fun loadFullSnapshot(clusterId: String): ClusterSnapshot? = lock.read {
        val header = loadClusterHeader(clusterId) ?: return@read null
        val brokers = loadBrokers(clusterId)
        val partitionsByTopic = mutableMapOf<String, MutableList<PartitionAudit>>()

        connection.prepareStatement(
            "SELECT topic_name, partition_json FROM topic_partitions WHERE cluster_id = ? ORDER BY topic_name, partition_id"
        ).use { ps ->
            ps.setString(1, clusterId)
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    val tName = rs.getString(1)
                    val part = mapper.readValue(rs.getString(2), PartitionAudit::class.java)
                    partitionsByTopic.computeIfAbsent(tName) { mutableListOf() }.add(part)
                }
            }
        }

        val topics = mutableListOf<TopicAudit>()
        connection.prepareStatement(
            "SELECT name, topic_json FROM topics WHERE cluster_id = ? ORDER BY total_size_bytes DESC, name ASC"
        ).use { ps ->
            ps.setString(1, clusterId)
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    val name = rs.getString(1)
                    val base = mapper.readValue(rs.getString(2), TopicAudit::class.java)
                    topics += base.copy(partitions = partitionsByTopic[name].orEmpty())
                }
            }
        }

        val recs = mutableListOf<Recommendation>()
        connection.prepareStatement(
            "SELECT rec_json FROM recommendations WHERE cluster_id = ? ORDER BY severity_rank ASC, reclaimable_bytes DESC, title ASC"
        ).use { ps ->
            ps.setString(1, clusterId)
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    recs += mapper.readValue(rs.getString(1), Recommendation::class.java)
                }
            }
        }

        ClusterSnapshot(
            summary = header.summary,
            quorum = header.quorum,
            brokers = brokers,
            topics = topics,
            recommendations = recs,
            diskStats = header.diskStats
        )
    }

    override fun loadClusterDetail(clusterId: String, historyHours: Int): ClusterDetailView? = lock.read {
        val header = loadClusterHeader(clusterId) ?: return@read null
        val brokers = loadBrokers(clusterId)
        val topTopics = queryTopicsInternal(clusterId, page = 1, pageSize = 7).items
        val topRecs = queryRecommendationsInternal(clusterId, page = 1, pageSize = 5).items
        val facets = loadTopicFacets(clusterId)
        val history = loadClusterHistoryInternal(clusterId, historyHours)

        ClusterDetailView(
            summary = header.summary,
            quorum = header.quorum,
            brokers = brokers,
            diskStats = header.diskStats,
            topTopicsBySize = topTopics,
            topRecommendations = topRecs,
            topicFacets = facets,
            history = history.points,
            brokerHistory = history.brokerHistory
        )
    }

    override fun queryTopics(
        clusterId: String,
        search: String?,
        status: TopicUsageStatus?,
        urpOnly: Boolean,
        azIssueOnly: Boolean,
        unusedOrStaleOnly: Boolean,
        wasteOnly: Boolean,
        staleMinDays: Long?,
        page: Int,
        pageSize: Int
    ): PageResponse<TopicAudit> = lock.read {
        queryTopicsInternal(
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

    private fun queryTopicsInternal(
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
    ): PageResponse<TopicAudit> {
        val where = mutableListOf("cluster_id = ?")
        val params = mutableListOf<Any>(clusterId)

        val needle = search?.trim()?.lowercase()
        if (!needle.isNullOrEmpty()) {
            where += "name_lower LIKE ?"
            params += "%$needle%"
        }
        if (status != null) {
            where += "usage_status = ?"
            params += status.name
        }
        if (urpOnly) {
            where += "(urp_count > 0 OR offline_count > 0)"
        }
        if (azIssueOnly) {
            where += "is_az_balanced = 0"
        }
        if (unusedOrStaleOnly) {
            where += "(usage_status != 'ACTIVE' OR write_staleness_tag IS NOT NULL)"
        }
        if (wasteOnly) {
            where += "has_waste_flags = 1"
        }
        if (staleMinDays != null) {
            where += "days_since_last_write IS NOT NULL AND days_since_last_write >= ?"
            params += staleMinDays
        }

        val whereSql = where.joinToString(" AND ")
        val total = connection.prepareStatement("SELECT COUNT(*) FROM topics WHERE $whereSql").use { ps ->
            bindParams(ps, params)
            ps.executeQuery().use { rs -> if (rs.next()) rs.getInt(1) else 0 }
        }

        val safeSize = pageSize.coerceIn(1, 500)
        val totalPages = maxOf(1, ceil(total.toDouble() / safeSize.toDouble()).toInt())
        val safePage = page.coerceIn(1, totalPages)
        val offset = (safePage - 1) * safeSize

        val items = mutableListOf<TopicAudit>()
        connection.prepareStatement(
            "SELECT topic_json FROM topics WHERE $whereSql ORDER BY total_size_bytes DESC, name ASC LIMIT ? OFFSET ?"
        ).use { ps ->
            bindParams(ps, params + listOf(safeSize, offset))
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    items += mapper.readValue(rs.getString(1), TopicAudit::class.java)
                }
            }
        }

        return PageResponse(items = items, total = total, page = safePage, pageSize = safeSize, totalPages = totalPages)
    }

    override fun loadTopicDetail(clusterId: String, topicName: String): TopicAudit? = lock.read {
        val base = connection.prepareStatement(
            "SELECT topic_json FROM topics WHERE cluster_id = ? AND name = ?"
        ).use { ps ->
            ps.setString(1, clusterId)
            ps.setString(2, topicName)
            ps.executeQuery().use { rs ->
                if (rs.next()) mapper.readValue(rs.getString(1), TopicAudit::class.java) else null
            }
        } ?: return@read null

        val parts = mutableListOf<PartitionAudit>()
        connection.prepareStatement(
            "SELECT partition_json FROM topic_partitions WHERE cluster_id = ? AND topic_name = ? ORDER BY partition_id ASC"
        ).use { ps ->
            ps.setString(1, clusterId)
            ps.setString(2, topicName)
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    parts += mapper.readValue(rs.getString(1), PartitionAudit::class.java)
                }
            }
        }

        base.copy(partitions = parts)
    }

    override fun queryRecommendations(
        clusterId: String,
        category: RecommendationCategory?,
        severity: Severity?,
        page: Int,
        pageSize: Int
    ): PageResponse<Recommendation> = lock.read {
        queryRecommendationsInternal(clusterId, category, severity, page, pageSize)
    }

    private fun queryRecommendationsInternal(
        clusterId: String,
        category: RecommendationCategory? = null,
        severity: Severity? = null,
        page: Int = 1,
        pageSize: Int = 50
    ): PageResponse<Recommendation> {
        val where = mutableListOf("cluster_id = ?")
        val params = mutableListOf<Any>(clusterId)
        if (category != null) {
            where += "category = ?"
            params += category.name
        }
        if (severity != null) {
            where += "severity = ?"
            params += severity.name
        }
        val whereSql = where.joinToString(" AND ")

        val total = connection.prepareStatement("SELECT COUNT(*) FROM recommendations WHERE $whereSql").use { ps ->
            bindParams(ps, params)
            ps.executeQuery().use { rs -> if (rs.next()) rs.getInt(1) else 0 }
        }

        val safeSize = pageSize.coerceIn(1, 500)
        val totalPages = maxOf(1, ceil(total.toDouble() / safeSize.toDouble()).toInt())
        val safePage = page.coerceIn(1, totalPages)
        val offset = (safePage - 1) * safeSize

        val items = mutableListOf<Recommendation>()
        connection.prepareStatement(
            """
            SELECT rec_json FROM recommendations
            WHERE $whereSql
            ORDER BY severity_rank ASC, reclaimable_bytes DESC, title ASC
            LIMIT ? OFFSET ?
            """.trimIndent()
        ).use { ps ->
            bindParams(ps, params + listOf(safeSize, offset))
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    items += mapper.readValue(rs.getString(1), Recommendation::class.java)
                }
            }
        }

        return PageResponse(items = items, total = total, page = safePage, pageSize = safeSize, totalPages = totalPages)
    }

    override fun searchTopicsAcrossClusters(query: String, limit: Int): List<CrossClusterTopicHit> = lock.read {
        val needle = query.trim().lowercase()
        if (needle.isEmpty()) return@read emptyList()
        val safeLimit = limit.coerceIn(1, 200)
        val hits = mutableListOf<CrossClusterTopicHit>()
        connection.prepareStatement(
            """
            SELECT t.cluster_id, c.name, c.environment, c.region,
                   t.name, t.partition_count, t.replication_factor, t.usage_status,
                   t.total_size_bytes, t.last_written_ms, t.days_since_last_write,
                   t.write_staleness_tag, t.urp_count, t.is_az_balanced
            FROM topics t
            JOIN clusters c ON c.cluster_id = t.cluster_id
            WHERE t.name_lower LIKE ?
            ORDER BY t.total_size_bytes DESC, t.name ASC
            LIMIT ?
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, "%$needle%")
            ps.setInt(2, safeLimit)
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    val lastMs = rs.getLong(10).takeIf { !rs.wasNull() }
                    val daysAgo = rs.getLong(11).takeIf { !rs.wasNull() }
                    hits += CrossClusterTopicHit(
                        clusterId = rs.getString(1),
                        clusterName = rs.getString(2),
                        environment = runCatching { Environment.valueOf(rs.getString(3)) }.getOrDefault(Environment.PROD),
                        region = rs.getString(4),
                        topicName = rs.getString(5),
                        partitionCount = rs.getInt(6),
                        replicationFactor = rs.getInt(7),
                        usageStatus = runCatching { TopicUsageStatus.valueOf(rs.getString(8)) }.getOrDefault(TopicUsageStatus.ACTIVE),
                        totalSizeBytes = rs.getLong(9),
                        lastWrittenAt = lastMs?.let { Instant.ofEpochMilli(it) },
                        daysSinceLastWrite = daysAgo,
                        writeStalenessTag = rs.getString(12),
                        underReplicatedPartitions = rs.getInt(13),
                        isAzBalanced = rs.getInt(14) == 1
                    )
                }
            }
        }
        hits
    }

    override fun loadClusterHistory(clusterId: String, hours: Int): ClusterHistoryResponse = lock.read {
        loadClusterHistoryInternal(clusterId, hours)
    }

    private fun loadClusterHistoryInternal(clusterId: String, hours: Int): ClusterHistoryResponse {
        val cutoffMs = if (hours > 0) Instant.now().minus(Duration.ofHours(hours.toLong())).toEpochMilli() else 0L

        val points = mutableListOf<ClusterHistoryPoint>()
        connection.prepareStatement(
            """
            SELECT recorded_at_ms, health, quorum_status, max_voter_lag,
                   broker_count, topic_count, partition_count, urp_count, offline_partition_count,
                   az_violation_count, hot_broker_count, unused_topic_count,
                   total_storage_bytes, reclaimable_bytes, estimated_monthly_savings_usd,
                   max_broker_disk_pct, avg_broker_disk_pct, disk_skew_ratio
            FROM cluster_history
            WHERE cluster_id = ? AND recorded_at_ms >= ?
            ORDER BY recorded_at_ms ASC
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, clusterId)
            ps.setLong(2, cutoffMs)
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    points += ClusterHistoryPoint(
                        clusterId = clusterId,
                        recordedAt = Instant.ofEpochMilli(rs.getLong(1)),
                        health = runCatching { HealthStatus.valueOf(rs.getString(2)) }.getOrDefault(HealthStatus.HEALTHY),
                        quorumStatus = runCatching { QuorumStatus.valueOf(rs.getString(3)) }.getOrDefault(QuorumStatus.UNKNOWN),
                        maxVoterLag = rs.getLong(4),
                        brokerCount = rs.getInt(5),
                        topicCount = rs.getInt(6),
                        partitionCount = rs.getInt(7),
                        urpCount = rs.getInt(8),
                        offlinePartitionCount = rs.getInt(9),
                        azViolationCount = rs.getInt(10),
                        hotBrokerCount = rs.getInt(11),
                        unusedTopicCount = rs.getInt(12),
                        totalStorageBytes = rs.getLong(13),
                        reclaimableBytes = rs.getLong(14),
                        estimatedMonthlySavingsUsd = rs.getDouble(15),
                        maxBrokerDiskPct = rs.getDouble(16),
                        avgBrokerDiskPct = rs.getDouble(17),
                        diskSkewRatio = rs.getDouble(18)
                    )
                }
            }
        }

        val brokerHistory = mutableMapOf<Int, MutableList<BrokerDiskHistoryPoint>>()
        connection.prepareStatement(
            """
            SELECT broker_id, recorded_at_ms, disk_used_bytes, disk_usage_pct, partition_count, leader_count
            FROM broker_disk_history
            WHERE cluster_id = ? AND recorded_at_ms >= ?
            ORDER BY broker_id ASC, recorded_at_ms ASC
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, clusterId)
            ps.setLong(2, cutoffMs)
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    val bId = rs.getInt(1)
                    brokerHistory.computeIfAbsent(bId) { mutableListOf() }.add(
                        BrokerDiskHistoryPoint(
                            clusterId = clusterId,
                            brokerId = bId,
                            recordedAt = Instant.ofEpochMilli(rs.getLong(2)),
                            diskUsedBytes = rs.getLong(3),
                            diskUsagePct = rs.getDouble(4),
                            partitionCount = rs.getInt(5),
                            leaderCount = rs.getInt(6)
                        )
                    )
                }
            }
        }

        return ClusterHistoryResponse(clusterId = clusterId, points = points, brokerHistory = brokerHistory)
    }

    override fun countHistoryPoints(clusterId: String): Int = lock.read {
        connection.prepareStatement("SELECT COUNT(*) FROM cluster_history WHERE cluster_id = ?").use { ps ->
            ps.setString(1, clusterId)
            ps.executeQuery().use { rs -> if (rs.next()) rs.getInt(1) else 0 }
        }
    }

    private data class ClusterHeader(
        val summary: ClusterSummary,
        val quorum: QuorumState,
        val diskStats: ClusterDiskStats
    )

    private fun loadClusterHeader(clusterId: String): ClusterHeader? {
        return connection.prepareStatement(
            "SELECT summary_json, quorum_json, disk_stats_json FROM clusters WHERE cluster_id = ?"
        ).use { ps ->
            ps.setString(1, clusterId)
            ps.executeQuery().use { rs ->
                if (rs.next()) {
                    ClusterHeader(
                        summary = mapper.readValue(rs.getString(1), ClusterSummary::class.java),
                        quorum = mapper.readValue(rs.getString(2), QuorumState::class.java),
                        diskStats = mapper.readValue(rs.getString(3), ClusterDiskStats::class.java)
                    )
                } else null
            }
        }
    }

    private fun loadBrokers(clusterId: String): List<BrokerAudit> {
        val list = mutableListOf<BrokerAudit>()
        connection.prepareStatement(
            "SELECT broker_json FROM brokers WHERE cluster_id = ? ORDER BY broker_id ASC"
        ).use { ps ->
            ps.setString(1, clusterId)
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    list += mapper.readValue(rs.getString(1), BrokerAudit::class.java)
                }
            }
        }
        return list
    }

    private fun loadTopicFacets(clusterId: String): TopicFacets {
        return connection.prepareStatement(
            """
            SELECT
                COUNT(*) AS total,
                SUM(CASE WHEN urp_count > 0 OR offline_count > 0 THEN 1 ELSE 0 END) AS urp_cnt,
                SUM(CASE WHEN is_az_balanced = 0 THEN 1 ELSE 0 END) AS az_cnt,
                SUM(CASE WHEN usage_status != 'ACTIVE' OR write_staleness_tag IS NOT NULL THEN 1 ELSE 0 END) AS unused_cnt,
                SUM(CASE WHEN days_since_last_write IS NOT NULL AND days_since_last_write >= 30 THEN 1 ELSE 0 END) AS stale30_cnt,
                SUM(CASE WHEN days_since_last_write IS NOT NULL AND days_since_last_write >= 180 THEN 1 ELSE 0 END) AS stale6m_cnt,
                SUM(CASE WHEN days_since_last_write IS NOT NULL AND days_since_last_write >= 365 THEN 1 ELSE 0 END) AS stale1y_cnt,
                SUM(CASE WHEN has_waste_flags = 1 THEN 1 ELSE 0 END) AS waste_cnt
            FROM topics
            WHERE cluster_id = ?
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, clusterId)
            ps.executeQuery().use { rs ->
                if (rs.next()) {
                    TopicFacets(
                        total = rs.getInt(1),
                        urpOrOffline = rs.getInt(2),
                        azImbalanced = rs.getInt(3),
                        unusedOrStale = rs.getInt(4),
                        stale30d = rs.getInt(5),
                        stale6m = rs.getInt(6),
                        stale1y = rs.getInt(7),
                        hasWasteFlags = rs.getInt(8)
                    )
                } else TopicFacets(0, 0, 0, 0, 0, 0, 0, 0)
            }
        }
    }

    private fun bindParams(ps: java.sql.PreparedStatement, params: List<Any>) {
        params.forEachIndexed { idx, value ->
            val pos = idx + 1
            when (value) {
                is String -> ps.setString(pos, value)
                is Int -> ps.setInt(pos, value)
                is Long -> ps.setLong(pos, value)
                is Double -> ps.setDouble(pos, value)
                else -> ps.setObject(pos, value)
            }
        }
    }

    override fun close() = lock.write {
        try { connection.close() } catch (_: Exception) {}
    }
}
