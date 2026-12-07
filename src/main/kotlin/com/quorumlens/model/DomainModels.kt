package com.quorumlens.model

import java.time.Instant

enum class Environment { PROD, STAGING, DEV }

enum class HealthStatus { HEALTHY, DEGRADED, CRITICAL, UNREACHABLE, LOADING }

enum class ClusterLoadState { LOADING, READY, UNREACHABLE }

enum class QuorumStatus { HEALTHY, DEGRADED, NO_QUORUM, ZOOKEEPER_LEGACY, UNKNOWN }

enum class BrokerDiskStatus { NORMAL, ELEVATED, HOT }

enum class TopicUsageStatus { ACTIVE, IDLE, UNUSED, EMPTY }

enum class RecommendationCategory {
    UNUSED_TOPIC,
    AZ_IMBALANCE,
    DISK_SKEW,
    RETENTION_WASTE,
    OVER_PROVISIONED,
    URP_ALERT,
    QUORUM_RISK
}

enum class Severity { CRITICAL, HIGH, MEDIUM, LOW }

data class FleetOverview(
    val generatedAt: Instant,
    val clusterCount: Int,
    val readyClusters: Int,
    val loadingClusters: Int,
    val maxConcurrentInspections: Int,
    val healthyClusters: Int,
    val degradedClusters: Int,
    val criticalClusters: Int,
    val totalBrokers: Int,
    val totalTopics: Int,
    val totalPartitions: Int,
    val totalUnderReplicatedPartitions: Int,
    val totalOfflinePartitions: Int,
    val totalAzViolations: Int,
    val totalHotBrokers: Int,
    val totalUnusedTopics: Int,
    val totalStorageBytes: Long,
    val totalReclaimableBytes: Long,
    val estimatedMonthlySavingsUsd: Double,
    val storageCostPerGbMonthUsd: Double,
    val clusters: List<ClusterSummary>
)

data class ClusterSummary(
    val id: String,
    val name: String,
    val environment: Environment,
    val region: String,
    val bootstrapServers: String,
    val health: HealthStatus,
    val quorumStatus: QuorumStatus,
    val metadataMode: String = "KRAFT",
    val brokerCount: Int,
    val availabilityZones: List<String>,
    val topicCount: Int,
    val partitionCount: Int,
    val underReplicatedPartitions: Int,
    val offlinePartitions: Int,
    val azViolationCount: Int,
    val hotBrokerCount: Int,
    val unusedTopicCount: Int,
    val maxBrokerDiskPct: Double,
    val totalStorageBytes: Long,
    val reclaimableBytes: Long,
    val estimatedMonthlySavingsUsd: Double,
    val recommendationCount: Int,
    val fetchedAt: Instant,
    val loadState: ClusterLoadState = ClusterLoadState.READY,
    val refreshing: Boolean = false,
    val error: String? = null
)

data class ClusterSnapshot(
    val summary: ClusterSummary,
    val quorum: QuorumState,
    val brokers: List<BrokerAudit>,
    val topics: List<TopicAudit>,
    val recommendations: List<Recommendation>,
    val diskStats: ClusterDiskStats
)

/**
 * Lightweight cluster detail response that omits bulk topic/partition arrays
 * so 5,000+ topic clusters load instantaneously while Topics & Waste tabs paginate server-side.
 */
data class ClusterDetailView(
    val summary: ClusterSummary,
    val quorum: QuorumState,
    val brokers: List<BrokerAudit>,
    val diskStats: ClusterDiskStats,
    val topTopicsBySize: List<TopicAudit>,
    val topRecommendations: List<Recommendation>,
    val topicFacets: TopicFacets,
    val history: List<ClusterHistoryPoint>,
    val brokerHistory: Map<Int, List<BrokerDiskHistoryPoint>>
)

data class TopicFacets(
    val total: Int,
    val urpOrOffline: Int,
    val azImbalanced: Int,
    val unusedOrStale: Int,
    val stale30d: Int,
    val stale6m: Int,
    val stale1y: Int,
    val hasWasteFlags: Int
)

data class PageResponse<T>(
    val items: List<T>,
    val total: Int,
    val page: Int,
    val pageSize: Int,
    val totalPages: Int
)

data class CrossClusterTopicHit(
    val clusterId: String,
    val clusterName: String,
    val environment: Environment,
    val region: String,
    val topicName: String,
    val partitionCount: Int,
    val replicationFactor: Int,
    val usageStatus: TopicUsageStatus,
    val totalSizeBytes: Long,
    val lastWrittenAt: Instant?,
    val daysSinceLastWrite: Long?,
    val writeStalenessTag: String?,
    val underReplicatedPartitions: Int,
    val isAzBalanced: Boolean
)

data class ClusterHistoryPoint(
    val clusterId: String,
    val recordedAt: Instant,
    val health: HealthStatus,
    val quorumStatus: QuorumStatus,
    val maxVoterLag: Long,
    val brokerCount: Int,
    val topicCount: Int,
    val partitionCount: Int,
    val urpCount: Int,
    val offlinePartitionCount: Int,
    val azViolationCount: Int,
    val hotBrokerCount: Int,
    val unusedTopicCount: Int,
    val totalStorageBytes: Long,
    val reclaimableBytes: Long,
    val estimatedMonthlySavingsUsd: Double,
    val maxBrokerDiskPct: Double,
    val avgBrokerDiskPct: Double,
    val diskSkewRatio: Double
)

data class BrokerDiskHistoryPoint(
    val clusterId: String,
    val brokerId: Int,
    val recordedAt: Instant,
    val diskUsedBytes: Long,
    val diskUsagePct: Double,
    val partitionCount: Int,
    val leaderCount: Int
)

data class ClusterHistoryResponse(
    val clusterId: String,
    val points: List<ClusterHistoryPoint>,
    val brokerHistory: Map<Int, List<BrokerDiskHistoryPoint>>
)

data class ZooKeeperNodeStatus(
    val host: String,
    val port: Int,
    val mode: String, // "LEADER", "FOLLOWER", "OBSERVER", "STANDALONE", "UNREACHABLE"
    val zxid: String? = null,
    val avgLatencyMs: Long? = null,
    val syncedFollowers: Int? = null,
    val pendingSyncs: Long? = null,
    val healthy: Boolean,
    val error: String? = null
)

data class QuorumState(
    val status: QuorumStatus,
    val mode: String, // "KRAFT" or "ZOOKEEPER"
    val leaderId: Int?,
    val leaderEpoch: Long,
    val highWatermark: Long,
    val voters: List<QuorumNode>,
    val observers: List<QuorumNode>,
    val maxVoterLag: Long,
    val notes: List<String> = emptyList(),
    val zookeeperEnsemble: List<ZooKeeperNodeStatus> = emptyList()
)

data class QuorumNode(
    val replicaId: Int,
    val role: String, // "LEADER", "VOTER", "OBSERVER"
    val rack: String?,
    val logEndOffset: Long,
    val lag: Long,
    val lastFetchAgoMs: Long?,
    val lastCaughtUpAgoMs: Long?,
    val healthy: Boolean
)

data class LogDirUsage(
    val path: String,
    val usedBytes: Long,
    val capacityBytes: Long?,
    val usableBytes: Long?,
    val partitionCount: Int,
    val error: String? = null
)

data class BrokerTopicFootprint(
    val topic: String,
    val partitions: List<Int>,
    val sizeBytes: Long
)

data class BrokerAudit(
    val id: Int,
    val host: String,
    val port: Int,
    val rack: String,
    val isController: Boolean,
    val diskUsedBytes: Long,
    val diskCapacityBytes: Long,
    val diskUsagePct: Double,
    val skewRatioVsMean: Double,
    val diskStatus: BrokerDiskStatus,
    val partitionCount: Int,
    val leaderCount: Int,
    val logDirs: List<LogDirUsage>,
    val topTopicsByDisk: List<BrokerTopicFootprint>
)

data class ClusterDiskStats(
    val totalUsedBytes: Long,
    val totalCapacityBytes: Long,
    val avgUsagePct: Double,
    val maxUsagePct: Double,
    val minUsagePct: Double,
    val skewRatioMaxToMean: Double,
    val hotBrokers: List<Int>
)

data class PartitionAudit(
    val partition: Int,
    val leaderId: Int?,
    val preferredLeaderId: Int?,
    val replicas: List<Int>,
    val isr: List<Int>,
    val replicaRacks: List<String>,
    val distinctRacks: List<String>,
    val isUnderReplicated: Boolean,
    val isOffline: Boolean,
    val isPreferredLeaderImbalanced: Boolean,
    val isAzBalanced: Boolean,
    val sizeBytes: Long,
    val lastWrittenAt: Instant? = null
)

data class ConsumerGroupSummary(
    val groupId: String,
    val state: String,
    val memberCount: Int,
    val totalLag: Long
)

data class TopicAudit(
    val name: String,
    val partitionCount: Int,
    val replicationFactor: Int,
    val totalSizeBytes: Long,
    val totalMessages: Long,
    val minInSyncReplicas: Int,
    val retentionMs: Long,
    val retentionBytes: Long,
    val cleanupPolicy: String,
    val compressionType: String,
    val underReplicatedPartitions: Int,
    val offlinePartitions: Int,
    val preferredLeaderImbalanceCount: Int,
    val activeConsumerGroups: Int,
    val totalConsumerGroups: Int,
    val totalConsumerLag: Long,
    val consumerGroups: List<ConsumerGroupSummary>,
    val azSpread: List<String>,
    val missingAzs: List<String>,
    val expectedAzCount: Int,
    val azImbalancedPartitions: Int,
    val isAzBalanced: Boolean,
    val usageStatus: TopicUsageStatus,
    val lastWrittenAt: Instant? = null,
    val daysSinceLastWrite: Long? = null,
    val writeStalenessTag: String? = null, // "STALE_30D" | "STALE_6M" | "STALE_1Y" | null
    val estimatedMonthlyCostUsd: Double,
    val wasteFlags: List<String>,
    val partitions: List<PartitionAudit>
)

data class RemediationPlan(
    val summary: String,
    val dryRunCommands: List<String>,
    val executionCommands: List<String>,
    val reassignmentJson: String? = null,
    val reassignmentFileName: String? = null
)

data class Recommendation(
    val id: String,
    val clusterId: String,
    val category: RecommendationCategory,
    val severity: Severity,
    val title: String,
    val summary: String,
    val affectedResource: String,
    val reclaimableBytes: Long,
    val estimatedMonthlySavingsUsd: Double,
    val evidence: Map<String, String>,
    val remediation: RemediationPlan
)

/**
 * Raw telemetry gathered from either live Kafka AdminClient or the built-in Demo provider.
 * Separated from analysis so WasteAndHealthAnalyzer remains 100% pure and unit-testable.
 */
data class RawClusterTelemetry(
    val clusterId: String,
    val clusterName: String,
    val environment: Environment,
    val region: String,
    val bootstrapServers: String,
    val fetchedAt: Instant,
    val defaultBrokerDiskCapacityBytes: Long,
    val controllerId: Int?,
    val brokers: List<RawBroker>,
    val quorum: QuorumState,
    val topics: List<RawTopic>
)

data class RawBroker(
    val id: Int,
    val host: String,
    val port: Int,
    val rack: String?,
    val logDirs: List<RawLogDir>
)

data class RawLogDir(
    val path: String,
    val totalBytes: Long?,
    val usableBytes: Long?,
    val error: String?,
    val replicaSizes: Map<TopicPartitionKey, Long>
)

data class TopicPartitionKey(
    val topic: String,
    val partition: Int
)

data class RawTopic(
    val name: String,
    val minInSyncReplicas: Int,
    val retentionMs: Long,
    val retentionBytes: Long,
    val cleanupPolicy: String,
    val compressionType: String,
    val partitions: List<RawPartition>,
    val consumerGroups: List<ConsumerGroupSummary>
)

data class RawPartition(
    val partition: Int,
    val leaderId: Int?,
    val replicas: List<Int>,
    val isr: List<Int>,
    val earliestOffset: Long,
    val latestOffset: Long,
    val lastWrittenTimestampMs: Long? = null
)
