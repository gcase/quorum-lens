package com.quorumlens.analysis

import com.quorumlens.config.AnalysisConfig
import com.quorumlens.model.BrokerAudit
import com.quorumlens.model.BrokerDiskStatus
import com.quorumlens.model.BrokerTopicFootprint
import com.quorumlens.model.ClusterDiskStats
import com.quorumlens.model.ClusterSnapshot
import com.quorumlens.model.ClusterSummary
import com.quorumlens.model.HealthStatus
import com.quorumlens.model.LogDirUsage
import com.quorumlens.model.PartitionAudit
import com.quorumlens.model.QuorumStatus
import com.quorumlens.model.RawClusterTelemetry
import com.quorumlens.model.Recommendation
import com.quorumlens.model.RecommendationCategory
import com.quorumlens.model.RemediationPlan
import com.quorumlens.model.Severity
import com.quorumlens.model.TopicAudit
import com.quorumlens.model.TopicPartitionKey
import com.quorumlens.model.TopicUsageStatus
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import kotlin.math.roundToLong

/**
 * Pure, side-effect-free Kafka health & waste analyzer.
 *
 * Evaluates:
 *  1. KRaft quorum health & voter lag
 *  2. Under-replicated partitions (URPs), offline partitions, and preferred leader imbalance
 *  3. Topic Availability Zone (broker.rack) placement violations
 *  4. Broker disk usage skew & hot brokers
 *  5. Unused / idle / empty topics, excessive retention, uncompressed volume, and over-partitioning
 */
class WasteAndHealthAnalyzer(
    private val config: AnalysisConfig = AnalysisConfig()
) {

    fun analyze(raw: RawClusterTelemetry): ClusterSnapshot {
        val brokerRackById = raw.brokers.associate { it.id to (it.rack?.takeIf { r -> r.isNotBlank() } ?: "unassigned") }
        val allAzs = brokerRackById.values.filter { it != "unassigned" }.distinct().sorted()

        // Index replica sizes per (topic, partition) summed across all brokers, and per broker
        val sizeByTopicPartition = mutableMapOf<TopicPartitionKey, Long>()
        val partitionCountByBroker = mutableMapOf<Int, Int>()
        val leaderCountByBroker = mutableMapOf<Int, Int>()

        for (broker in raw.brokers) {
            for (dir in broker.logDirs) {
                for ((tp, size) in dir.replicaSizes) {
                    sizeByTopicPartition[tp] = (sizeByTopicPartition[tp] ?: 0L) + size
                }
            }
        }

        for (topic in raw.topics) {
            for (part in topic.partitions) {
                part.replicas.forEach { brokerId ->
                    partitionCountByBroker[brokerId] = (partitionCountByBroker[brokerId] ?: 0) + 1
                }
                part.leaderId?.let { leaderId ->
                    leaderCountByBroker[leaderId] = (leaderCountByBroker[leaderId] ?: 0) + 1
                }
            }
        }

        // 1. Analyze Brokers & Disk Usage Skew
        val rawBrokerUsedBytes = raw.brokers.associate { b ->
            val used = b.logDirs.sumOf { dir -> dir.replicaSizes.values.sum() }
            b.id to used
        }
        val meanBrokerUsedBytes = if (raw.brokers.isNotEmpty()) {
            rawBrokerUsedBytes.values.average()
        } else 0.0

        val brokerAudits = raw.brokers.map { b ->
            val usedBytes = rawBrokerUsedBytes[b.id] ?: 0L
            val reportedCapacity = b.logDirs.mapNotNull { it.totalBytes }.takeIf { it.isNotEmpty() }?.sum()
            val capacityBytes = (reportedCapacity ?: raw.defaultBrokerDiskCapacityBytes).coerceAtLeast(1L)
            val usagePct = round2((usedBytes.toDouble() / capacityBytes.toDouble()) * 100.0)
            val skewRatio = if (meanBrokerUsedBytes > 0.0) {
                round2(usedBytes.toDouble() / meanBrokerUsedBytes)
            } else 1.0

            val diskStatus = when {
                usagePct >= config.brokerHotUsageThresholdPct || skewRatio >= config.brokerDiskSkewRatioThreshold -> BrokerDiskStatus.HOT
                usagePct >= (config.brokerHotUsageThresholdPct * 0.8) || skewRatio >= 1.15 -> BrokerDiskStatus.ELEVATED
                else -> BrokerDiskStatus.NORMAL
            }

            val logDirs = b.logDirs.map { dir ->
                LogDirUsage(
                    path = dir.path,
                    usedBytes = dir.replicaSizes.values.sum(),
                    capacityBytes = dir.totalBytes,
                    usableBytes = dir.usableBytes,
                    partitionCount = dir.replicaSizes.size,
                    error = dir.error
                )
            }

            val topicFootprints = b.logDirs
                .flatMap { it.replicaSizes.entries }
                .groupBy({ it.key.topic }, { it.key.partition to it.value })
                .map { (topic, entries) ->
                    BrokerTopicFootprint(
                        topic = topic,
                        partitions = entries.map { it.first }.distinct().sorted(),
                        sizeBytes = entries.sumOf { it.second }
                    )
                }
                .sortedByDescending { it.sizeBytes }
                .take(8)

            BrokerAudit(
                id = b.id,
                host = b.host,
                port = b.port,
                rack = brokerRackById[b.id] ?: "unassigned",
                isController = raw.controllerId == b.id || raw.quorum.leaderId == b.id,
                diskUsedBytes = usedBytes,
                diskCapacityBytes = capacityBytes,
                diskUsagePct = usagePct,
                skewRatioVsMean = skewRatio,
                diskStatus = diskStatus,
                partitionCount = partitionCountByBroker[b.id] ?: 0,
                leaderCount = leaderCountByBroker[b.id] ?: 0,
                logDirs = logDirs,
                topTopicsByDisk = topicFootprints
            )
        }.sortedBy { it.id }

        val totalUsedBytes = brokerAudits.sumOf { it.diskUsedBytes }
        val totalCapacityBytes = brokerAudits.sumOf { it.diskCapacityBytes }
        val diskStats = ClusterDiskStats(
            totalUsedBytes = totalUsedBytes,
            totalCapacityBytes = totalCapacityBytes,
            avgUsagePct = if (brokerAudits.isNotEmpty()) round2(brokerAudits.map { it.diskUsagePct }.average()) else 0.0,
            maxUsagePct = brokerAudits.maxOfOrNull { it.diskUsagePct } ?: 0.0,
            minUsagePct = brokerAudits.minOfOrNull { it.diskUsagePct } ?: 0.0,
            skewRatioMaxToMean = brokerAudits.maxOfOrNull { it.skewRatioVsMean } ?: 1.0,
            hotBrokers = brokerAudits.filter { it.diskStatus == BrokerDiskStatus.HOT }.map { it.id }
        )

        // 2. Analyze Topics (URP, AZ Spread, Consumer Usage, Config Waste)
        val topicAudits = raw.topics.map { topic ->
            val rf = topic.partitions.maxOfOrNull { it.replicas.size } ?: 0
            val expectedAzCount = if (allAzs.isNotEmpty()) minOf(rf, allAzs.size) else 0

            val partitionAudits = topic.partitions.map { p ->
                val tpKey = TopicPartitionKey(topic.name, p.partition)
                val replicaRacks = p.replicas.map { brokerRackById[it] ?: "unassigned" }
                val distinctRacks = replicaRacks.filter { it != "unassigned" }.distinct().sorted()
                val preferredLeader = p.replicas.firstOrNull()
                val isOffline = p.leaderId == null || p.isr.isEmpty()
                val isUrp = p.isr.size < p.replicas.size
                val isPreferredImbalanced = preferredLeader != null && p.leaderId != null && p.leaderId != preferredLeader
                val isAzBalanced = expectedAzCount <= 1 || distinctRacks.size >= expectedAzCount

                PartitionAudit(
                    partition = p.partition,
                    leaderId = p.leaderId,
                    preferredLeaderId = preferredLeader,
                    replicas = p.replicas,
                    isr = p.isr,
                    replicaRacks = replicaRacks,
                    distinctRacks = distinctRacks,
                    isUnderReplicated = isUrp,
                    isOffline = isOffline,
                    isPreferredLeaderImbalanced = isPreferredImbalanced,
                    isAzBalanced = isAzBalanced,
                    sizeBytes = sizeByTopicPartition[tpKey] ?: 0L,
                    lastWrittenAt = p.lastWrittenTimestampMs?.takeIf { it > 0L }?.let { Instant.ofEpochMilli(it) }
                )
            }

            val totalSizeBytes = partitionAudits.sumOf { it.sizeBytes }
            val totalMessages = topic.partitions.sumOf { maxOf(0L, it.latestOffset - it.earliestOffset) }
            val lastWrittenAt = partitionAudits.mapNotNull { it.lastWrittenAt }.maxOrNull()
            val daysSinceLastWrite = lastWrittenAt?.let { maxOf(0L, Duration.between(it, raw.fetchedAt).toDays()) }
            val writeStalenessTag = when {
                daysSinceLastWrite == null -> null
                daysSinceLastWrite >= STALE_1Y_DAYS -> TAG_STALE_1Y
                daysSinceLastWrite >= STALE_6M_DAYS -> TAG_STALE_6M
                daysSinceLastWrite >= STALE_30D_DAYS -> TAG_STALE_30D
                else -> null
            }
            val urpCount = partitionAudits.count { it.isUnderReplicated }
            val offlineCount = partitionAudits.count { it.isOffline }
            val preferredImbalanceCount = partitionAudits.count { it.isPreferredLeaderImbalanced }
            val azImbalancedPartitions = partitionAudits.count { !it.isAzBalanced }

            val topicAzSpread = partitionAudits.flatMap { it.distinctRacks }.distinct().sorted()
            val missingAzs = if (allAzs.isNotEmpty() && rf >= 2) {
                allAzs.filter { it !in topicAzSpread }
            } else emptyList()
            val isTopicAzBalanced = azImbalancedPartitions == 0 && missingAzs.isEmpty()

            val activeGroups = topic.consumerGroups.count { it.state == "STABLE" || it.state == "REBALANCING" }
            val totalGroups = topic.consumerGroups.size
            val totalLag = topic.consumerGroups.sumOf { it.totalLag }

            val usageStatus = when {
                activeGroups > 0 -> TopicUsageStatus.ACTIVE
                totalMessages == 0L && totalSizeBytes < 1024L * 1024L -> TopicUsageStatus.EMPTY
                totalGroups == 0 -> TopicUsageStatus.UNUSED
                else -> TopicUsageStatus.IDLE
            }

            val wasteFlags = mutableListOf<String>()
            if (usageStatus == TopicUsageStatus.UNUSED) wasteFlags += "NO_CONSUMERS"
            if (usageStatus == TopicUsageStatus.IDLE) wasteFlags += "IDLE_CONSUMERS"
            if (usageStatus == TopicUsageStatus.EMPTY) wasteFlags += "EMPTY_TOPIC"
            if (writeStalenessTag != null) wasteFlags += writeStalenessTag
            if (!isTopicAzBalanced && allAzs.size >= 2) wasteFlags += "AZ_IMBALANCED"

            val retentionDays = if (topic.retentionMs > 0) topic.retentionMs / 86_400_000.0 else -1.0
            if (topic.cleanupPolicy == "delete" && (topic.retentionMs == -1L || retentionDays > config.highRetentionDaysThreshold) && totalSizeBytes > 5L * GB) {
                wasteFlags += "HIGH_RETENTION"
            }

            val avgPartitionMb = if (partitionAudits.isNotEmpty()) {
                (totalSizeBytes.toDouble() / partitionAudits.size) / MB.toDouble()
            } else 0.0
            if (partitionAudits.size >= config.overPartitionedMinPartitions && avgPartitionMb < config.overPartitionedMaxAvgPartitionMb) {
                wasteFlags += "OVER_PARTITIONED"
            }

            if (topic.compressionType.equals("uncompressed", ignoreCase = true) && totalSizeBytes > 2L * GB) {
                wasteFlags += "UNCOMPRESSED"
            }

            val monthlyCost = estimateMonthlyCost(totalSizeBytes)

            TopicAudit(
                name = topic.name,
                partitionCount = partitionAudits.size,
                replicationFactor = rf,
                totalSizeBytes = totalSizeBytes,
                totalMessages = totalMessages,
                minInSyncReplicas = topic.minInSyncReplicas,
                retentionMs = topic.retentionMs,
                retentionBytes = topic.retentionBytes,
                cleanupPolicy = topic.cleanupPolicy,
                compressionType = topic.compressionType,
                underReplicatedPartitions = urpCount,
                offlinePartitions = offlineCount,
                preferredLeaderImbalanceCount = preferredImbalanceCount,
                activeConsumerGroups = activeGroups,
                totalConsumerGroups = totalGroups,
                totalConsumerLag = totalLag,
                consumerGroups = topic.consumerGroups,
                azSpread = topicAzSpread,
                missingAzs = missingAzs,
                expectedAzCount = expectedAzCount,
                azImbalancedPartitions = azImbalancedPartitions,
                isAzBalanced = isTopicAzBalanced,
                usageStatus = usageStatus,
                lastWrittenAt = lastWrittenAt,
                daysSinceLastWrite = daysSinceLastWrite,
                writeStalenessTag = writeStalenessTag,
                estimatedMonthlyCostUsd = monthlyCost,
                wasteFlags = wasteFlags,
                partitions = partitionAudits
            )
        }.sortedByDescending { it.totalSizeBytes }

        // 3. Build Prioritized Recommendations & Remediation Plans
        val recommendations = buildRecommendations(raw, brokerAudits, topicAudits, allAzs)

        val totalUrps = topicAudits.sumOf { it.underReplicatedPartitions }
        val totalOffline = topicAudits.sumOf { it.offlinePartitions }
        val azViolationCount = topicAudits.count { !it.isAzBalanced && allAzs.size >= 2 }
        val unusedTopicCount = topicAudits.count { it.usageStatus != TopicUsageStatus.ACTIVE || it.writeStalenessTag != null }
        val reclaimableBytes = recommendations.sumOf { it.reclaimableBytes }.coerceAtMost(totalUsedBytes)
        val monthlySavings = round2(recommendations.sumOf { it.estimatedMonthlySavingsUsd })

        val health = when {
            raw.quorum.status == QuorumStatus.NO_QUORUM || totalOffline > 0 -> HealthStatus.CRITICAL
            totalUrps > 0 || raw.quorum.status == QuorumStatus.DEGRADED || diskStats.maxUsagePct >= 85.0 -> HealthStatus.DEGRADED
            diskStats.hotBrokers.isNotEmpty() || azViolationCount > 0 -> HealthStatus.DEGRADED
            else -> HealthStatus.HEALTHY
        }

        val summary = ClusterSummary(
            id = raw.clusterId,
            name = raw.clusterName,
            environment = raw.environment,
            region = raw.region,
            bootstrapServers = raw.bootstrapServers,
            health = health,
            quorumStatus = raw.quorum.status,
            metadataMode = raw.quorum.mode,
            brokerCount = brokerAudits.size,
            availabilityZones = allAzs,
            topicCount = topicAudits.size,
            partitionCount = topicAudits.sumOf { it.partitionCount },
            underReplicatedPartitions = totalUrps,
            offlinePartitions = totalOffline,
            azViolationCount = azViolationCount,
            hotBrokerCount = diskStats.hotBrokers.size,
            unusedTopicCount = unusedTopicCount,
            maxBrokerDiskPct = diskStats.maxUsagePct,
            totalStorageBytes = totalUsedBytes,
            reclaimableBytes = reclaimableBytes,
            estimatedMonthlySavingsUsd = monthlySavings,
            recommendationCount = recommendations.size,
            fetchedAt = raw.fetchedAt
        )

        return ClusterSnapshot(
            summary = summary,
            quorum = raw.quorum,
            brokers = brokerAudits,
            topics = topicAudits,
            recommendations = recommendations,
            diskStats = diskStats
        )
    }

    private fun buildRecommendations(
        raw: RawClusterTelemetry,
        brokers: List<BrokerAudit>,
        topics: List<TopicAudit>,
        allAzs: List<String>
    ): List<Recommendation> {
        val recs = mutableListOf<Recommendation>()
        val bs = raw.bootstrapServers.substringBefore(",")
        var seq = 1

        fun nextId(prefix: String) = "${raw.clusterId}-$prefix-${seq++}"

        // A. Quorum Risks (tailored for KRaft vs Kafka 3.9 ZooKeeper)
        if (raw.quorum.status == QuorumStatus.NO_QUORUM || raw.quorum.status == QuorumStatus.DEGRADED) {
            val severity = if (raw.quorum.status == QuorumStatus.NO_QUORUM) Severity.CRITICAL else Severity.HIGH
            val isZk = raw.quorum.mode.equals("ZOOKEEPER", ignoreCase = true)

            if (isZk) {
                val unhealthyZk = raw.quorum.zookeeperEnsemble.filter { !it.healthy }.joinToString { "${it.host}:${it.port}" }
                val firstZk = raw.quorum.zookeeperEnsemble.firstOrNull()
                val zkCmd = firstZk?.let { "echo mntr | nc ${it.host} ${it.port}" } ?: "echo mntr | nc <zk-host> 2181"
                recs += Recommendation(
                    id = nextId("quorum"),
                    clusterId = raw.clusterId,
                    category = RecommendationCategory.QUORUM_RISK,
                    severity = severity,
                    title = "ZooKeeper Ensemble Quorum ${raw.quorum.status.name.replace('_', ' ')}",
                    summary = raw.quorum.notes.joinToString(" ").ifBlank {
                        "ZooKeeper ensemble health issue detected on Kafka 3.9 cluster."
                    },
                    affectedResource = "zookeeper-quorum",
                    reclaimableBytes = 0L,
                    estimatedMonthlySavingsUsd = 0.0,
                    evidence = mapOf(
                        "metadataMode" to "ZOOKEEPER",
                        "activeControllerBroker" to (raw.quorum.leaderId?.toString() ?: "NONE"),
                        "healthyZkNodes" to "${raw.quorum.zookeeperEnsemble.count { it.healthy }}/${raw.quorum.zookeeperEnsemble.size}",
                        "unhealthyZkNodes" to unhealthyZk.ifBlank { "n/a" }
                    ),
                    remediation = RemediationPlan(
                        summary = "Verify ZooKeeper ensemble connectivity, leader election, and disk fsync latency on unhealthy ZK nodes.",
                        dryRunCommands = listOf(
                            zkCmd,
                            "kafka-broker-api-versions.sh --bootstrap-server $bs | head -n 5"
                        ),
                        executionCommands = listOf(
                            "# Inspect ZooKeeper logs (zookeeper.out) and disk I/O on unhealthy nodes before restarting any ZK member."
                        )
                    )
                )
            } else {
                val lagging = raw.quorum.voters.filter { !it.healthy }.joinToString { "controller-${it.replicaId} (lag=${it.lag})" }
                recs += Recommendation(
                    id = nextId("quorum"),
                    clusterId = raw.clusterId,
                    category = RecommendationCategory.QUORUM_RISK,
                    severity = severity,
                    title = "KRaft Metadata Quorum ${raw.quorum.status.name.replace('_', ' ')}",
                    summary = raw.quorum.notes.joinToString(" ").ifBlank {
                        "KRaft voter replication lag detected (max lag ${raw.quorum.maxVoterLag})."
                    },
                    affectedResource = "kraft-quorum",
                    reclaimableBytes = 0L,
                    estimatedMonthlySavingsUsd = 0.0,
                    evidence = mapOf(
                        "leaderId" to (raw.quorum.leaderId?.toString() ?: "NONE"),
                        "leaderEpoch" to raw.quorum.leaderEpoch.toString(),
                        "highWatermark" to raw.quorum.highWatermark.toString(),
                        "maxVoterLag" to raw.quorum.maxVoterLag.toString(),
                        "unhealthyVoters" to lagging.ifBlank { "n/a" }
                    ),
                    remediation = RemediationPlan(
                        summary = "Inspect controller voter replication status and network/disk latency on lagging voter nodes.",
                        dryRunCommands = listOf(
                            "kafka-metadata-quorum.sh --bootstrap-server $bs describe --status",
                            "kafka-metadata-quorum.sh --bootstrap-server $bs describe --replication"
                        ),
                        executionCommands = listOf(
                            "# Check controller logs and disk I/O wait on lagging voter nodes before triggering controller failover."
                        )
                    )
                )
            }
        }

        // B. URP & Offline Partitions
        for (topic in topics.filter { it.offlinePartitions > 0 || it.underReplicatedPartitions > 0 }) {
            val isOffline = topic.offlinePartitions > 0
            val urpPartitions = topic.partitions.filter { it.isUnderReplicated || it.isOffline }.map { it.partition }
            recs += Recommendation(
                id = nextId("urp"),
                clusterId = raw.clusterId,
                category = RecommendationCategory.URP_ALERT,
                severity = if (isOffline) Severity.CRITICAL else Severity.HIGH,
                title = if (isOffline) {
                    "Offline partitions on '${topic.name}' (${topic.offlinePartitions} offline)"
                } else {
                    "Under-replicated partitions on '${topic.name}' (${topic.underReplicatedPartitions} URPs)"
                },
                summary = "Partitions ${urpPartitions.take(10)} have ISR < RF (${topic.replicationFactor}). " +
                    "Producers with acks=all may fail if ISR drops below min.insync.replicas (${topic.minInSyncReplicas}).",
                affectedResource = topic.name,
                reclaimableBytes = 0L,
                estimatedMonthlySavingsUsd = 0.0,
                evidence = mapOf(
                    "underReplicatedPartitions" to topic.underReplicatedPartitions.toString(),
                    "offlinePartitions" to topic.offlinePartitions.toString(),
                    "replicationFactor" to topic.replicationFactor.toString(),
                    "minInSyncReplicas" to topic.minInSyncReplicas.toString()
                ),
                remediation = RemediationPlan(
                    summary = "Verify lagging follower broker health, fetcher threads, and replica.lag.time.max.ms before reassigning.",
                    dryRunCommands = listOf(
                        "kafka-topics.sh --bootstrap-server $bs --describe --topic ${topic.name} --under-replicated-partitions",
                        "kafka-topics.sh --bootstrap-server $bs --describe --topic ${topic.name} --unavailable-partitions"
                    ),
                    executionCommands = listOf(
                        "kafka-leader-election.sh --bootstrap-server $bs --election-type preferred --all-topic-partitions"
                    )
                )
            )
        }

        // C. AZ / Rack Imbalance
        if (allAzs.size >= 2) {
            for (topic in topics.filter { !it.isAzBalanced && it.replicationFactor >= 2 }) {
                val planJson = ReassignmentPlanner.planAzSpread(topic, brokers)
                val fileName = "reassign-az-${topic.name}.json"
                val severity = if (topic.azSpread.size <= 1) Severity.HIGH else Severity.MEDIUM
                recs += Recommendation(
                    id = nextId("az"),
                    clusterId = raw.clusterId,
                    category = RecommendationCategory.AZ_IMBALANCE,
                    severity = severity,
                    title = "Topic '${topic.name}' is not spread across all AZs",
                    summary = "${topic.azImbalancedPartitions}/${topic.partitionCount} partitions fail to span " +
                        "${topic.expectedAzCount} distinct AZs. Active AZs: ${topic.azSpread.joinToString(", ")}; " +
                        "Missing: ${topic.missingAzs.joinToString(", ").ifBlank { "partial partition skew" }}. " +
                        "A single AZ outage could cause data unavailability.",
                    affectedResource = topic.name,
                    reclaimableBytes = 0L,
                    estimatedMonthlySavingsUsd = 0.0,
                    evidence = mapOf(
                        "imbalancedPartitions" to "${topic.azImbalancedPartitions}/${topic.partitionCount}",
                        "currentAzs" to topic.azSpread.joinToString(", "),
                        "missingAzs" to topic.missingAzs.joinToString(", ").ifBlank { "none (per-partition imbalance)" },
                        "replicationFactor" to topic.replicationFactor.toString()
                    ),
                    remediation = RemediationPlan(
                        summary = "Reassign imbalanced partitions using the generated AZ-diverse plan with a safe replication throttle.",
                        dryRunCommands = listOf(
                            "kafka-reassign-partitions.sh --bootstrap-server $bs --reassignment-json-file $fileName --verify"
                        ),
                        executionCommands = listOf(
                            "kafka-reassign-partitions.sh --bootstrap-server $bs --reassignment-json-file $fileName --throttle 50000000 --execute",
                            "# After verify reports all partitions completed, remove throttle:",
                            "kafka-reassign-partitions.sh --bootstrap-server $bs --reassignment-json-file $fileName --verify"
                        ),
                        reassignmentJson = planJson,
                        reassignmentFileName = fileName
                    )
                )
            }
        }

        // D. Hot Brokers & Disk Skew
        for (hot in brokers.filter { it.diskStatus == BrokerDiskStatus.HOT }) {
            val (planJson, bytesToMove) = ReassignmentPlanner.planDiskRebalance(hot, brokers, topics)
            val fileName = "rebalance-disk-broker-${hot.id}.json"
            val severity = if (hot.diskUsagePct >= 85.0) Severity.CRITICAL else Severity.HIGH
            val topCulprit = hot.topTopicsByDisk.firstOrNull()?.let { "${it.topic} (${formatBytes(it.sizeBytes)})" } ?: "n/a"
            recs += Recommendation(
                id = nextId("disk"),
                clusterId = raw.clusterId,
                category = RecommendationCategory.DISK_SKEW,
                severity = severity,
                title = "Broker-${hot.id} (${hot.rack}) has elevated disk usage (${hot.diskUsagePct}%)",
                summary = "Broker-${hot.id} uses ${formatBytes(hot.diskUsedBytes)} (${hot.skewRatioVsMean}x cluster average). " +
                    "Heaviest contributor: $topCulprit. Moving top replicas offloads ~${formatBytes(bytesToMove)} while keeping AZ diversity.",
                affectedResource = "broker-${hot.id}",
                reclaimableBytes = 0L,
                estimatedMonthlySavingsUsd = 0.0,
                evidence = mapOf(
                    "diskUsagePct" to "${hot.diskUsagePct}%",
                    "diskUsed" to formatBytes(hot.diskUsedBytes),
                    "skewRatioVsMean" to "${hot.skewRatioVsMean}x",
                    "rack" to hot.rack,
                    "topTopic" to topCulprit,
                    "projectedOffload" to formatBytes(bytesToMove)
                ),
                remediation = RemediationPlan(
                    summary = "Rebalance heaviest partition replicas from Broker-${hot.id} to lower-utilization brokers in matching AZs.",
                    dryRunCommands = listOf(
                        "kafka-log-dirs.sh --bootstrap-server $bs --describe --broker-list ${hot.id}",
                        "kafka-reassign-partitions.sh --bootstrap-server $bs --reassignment-json-file $fileName --verify"
                    ),
                    executionCommands = listOf(
                        "kafka-reassign-partitions.sh --bootstrap-server $bs --reassignment-json-file $fileName --throttle 50000000 --execute",
                        "kafka-reassign-partitions.sh --bootstrap-server $bs --reassignment-json-file $fileName --verify"
                    ),
                    reassignmentJson = planJson,
                    reassignmentFileName = fileName
                )
            )
        }

        // E. Unused / Idle / Empty / Stale-Write Topics (Direct Cost & Storage Savings)
        for (topic in topics.filter { it.usageStatus != TopicUsageStatus.ACTIVE || it.writeStalenessTag != null }) {
            val reclaimable = topic.totalSizeBytes
            val savings = estimateMonthlyCost(reclaimable)
            val staleLabel = stalenessHumanLabel(topic.writeStalenessTag)
            val lastWrittenDate = topic.lastWrittenAt?.let { ISO_DATE_UTC.format(it) } ?: "Never"
            val severity = when {
                reclaimable >= 100L * GB || (topic.writeStalenessTag == TAG_STALE_1Y && reclaimable >= 10L * GB) -> Severity.HIGH
                reclaimable >= 10L * GB || topic.writeStalenessTag == TAG_STALE_1Y || topic.writeStalenessTag == TAG_STALE_6M -> Severity.MEDIUM
                else -> Severity.LOW
            }
            val stalenessSuffix = if (staleLabel != null && topic.daysSinceLastWrite != null) {
                " — no writes in ${topic.daysSinceLastWrite}d ($staleLabel)"
            } else ""
            val label = when {
                topic.usageStatus == TopicUsageStatus.UNUSED ->
                    "Unused topic '${topic.name}' has no consumer groups$stalenessSuffix"
                topic.usageStatus == TopicUsageStatus.IDLE ->
                    "Idle topic '${topic.name}' has only inactive/empty consumer groups$stalenessSuffix"
                topic.usageStatus == TopicUsageStatus.EMPTY ->
                    "Empty topic '${topic.name}' holds 0 messages (${topic.partitionCount} partitions)"
                else ->
                    "Stale topic '${topic.name}' has not been written to in ${topic.daysSinceLastWrite}d ($staleLabel)"
            }
            val summaryText = if (topic.usageStatus == TopicUsageStatus.ACTIVE) {
                "Last written on $lastWrittenDate (${topic.daysSinceLastWrite} days ago; $staleLabel). " +
                    "Consumes ${formatBytes(reclaimable)} across ${topic.partitionCount} partitions (RF=${topic.replicationFactor}). " +
                    "Although ${topic.activeConsumerGroups} consumer group(s) remain subscribed, no new records have been produced recently."
            } else {
                val writeNote = if (topic.lastWrittenAt != null) " Last written $lastWrittenDate (${topic.daysSinceLastWrite}d ago)." else ""
                "Status: ${topic.usageStatus.name}.$writeNote Consumes ${formatBytes(reclaimable)} across " +
                    "${topic.partitionCount} partitions (RF=${topic.replicationFactor}) with 0 active consumers. " +
                    "Confirm no batch/Spark/Flink direct-assign readers exist before archiving or deleting."
            }

            val evidence = linkedMapOf(
                "usageStatus" to topic.usageStatus.name,
                "lastWritten" to lastWrittenDate,
                "activeConsumerGroups" to topic.activeConsumerGroups.toString(),
                "storageUsed" to formatBytes(reclaimable),
                "storedMessages" to topic.totalMessages.toString()
            )
            if (staleLabel != null && topic.daysSinceLastWrite != null) {
                evidence["staleWindow"] = "$staleLabel (${topic.daysSinceLastWrite}d)"
            }

            recs += Recommendation(
                id = nextId("unused"),
                clusterId = raw.clusterId,
                category = RecommendationCategory.UNUSED_TOPIC,
                severity = severity,
                title = label,
                summary = summaryText,
                affectedResource = topic.name,
                reclaimableBytes = reclaimable,
                estimatedMonthlySavingsUsd = savings,
                evidence = evidence,
                remediation = RemediationPlan(
                    summary = "Verify producer traffic & consumer offsets, shrink retention first as a soft-decommission, then delete.",
                    dryRunCommands = listOf(
                        "kafka-topics.sh --bootstrap-server $bs --describe --topic ${topic.name}",
                        "kafka-get-offsets.sh --bootstrap-server $bs --topic ${topic.name} --time -3"
                    ),
                    executionCommands = listOf(
                        "# Step 1 (safe soft-decommission): lower retention to 24h and monitor",
                        "kafka-configs.sh --bootstrap-server $bs --entity-type topics --entity-name ${topic.name} --alter --add-config retention.ms=86400000",
                        "# Step 2 (after owner sign-off): delete topic",
                        "kafka-topics.sh --bootstrap-server $bs --delete --topic ${topic.name}"
                    )
                )
            )
        }

        // F. Retention & Compression Waste on Active Topics
        for (topic in topics.filter { it.usageStatus == TopicUsageStatus.ACTIVE }) {
            if ("HIGH_RETENTION" in topic.wasteFlags) {
                val retentionDays = if (topic.retentionMs == -1L) -1L else topic.retentionMs / 86_400_000L
                val targetDays = 14L
                val estFraction = if (retentionDays <= 0L) 0.70 else ((retentionDays - targetDays).toDouble() / retentionDays.toDouble()).coerceIn(0.25, 0.85)
                val reclaimable = (topic.totalSizeBytes * estFraction).roundToLong()
                val savings = estimateMonthlyCost(reclaimable)
                recs += Recommendation(
                    id = nextId("retention"),
                    clusterId = raw.clusterId,
                    category = RecommendationCategory.RETENTION_WASTE,
                    severity = if (reclaimable >= 200L * GB) Severity.HIGH else Severity.MEDIUM,
                    title = "Excessive retention on '${topic.name}' (${if (retentionDays < 0) "infinite" else "${retentionDays}d"})",
                    summary = "Active topic stores ${formatBytes(topic.totalSizeBytes)} with retention=${if (retentionDays < 0) "infinite (-1)" else "${retentionDays}d"}. " +
                        "Trimming retention to ${targetDays}d (or enabling Tiered Storage) can reclaim ~${formatBytes(reclaimable)}.",
                    affectedResource = topic.name,
                    reclaimableBytes = reclaimable,
                    estimatedMonthlySavingsUsd = savings,
                    evidence = mapOf(
                        "currentRetention" to if (retentionDays < 0) "infinite (-1)" else "${retentionDays} days",
                        "suggestedRetention" to "${targetDays} days",
                        "currentSize" to formatBytes(topic.totalSizeBytes),
                        "estimatedReclaimable" to formatBytes(reclaimable)
                    ),
                    remediation = RemediationPlan(
                        summary = "Reduce retention.ms to 14 days (1209600000 ms) or offload cold segments to S3/GCS via Kafka Tiered Storage.",
                        dryRunCommands = listOf(
                            "kafka-configs.sh --bootstrap-server $bs --entity-type topics --entity-name ${topic.name} --describe"
                        ),
                        executionCommands = listOf(
                            "kafka-configs.sh --bootstrap-server $bs --entity-type topics --entity-name ${topic.name} --alter --add-config retention.ms=1209600000"
                        )
                    )
                )
            }

            if ("UNCOMPRESSED" in topic.wasteFlags) {
                val reclaimable = (topic.totalSizeBytes * 0.55).roundToLong()
                val savings = estimateMonthlyCost(reclaimable)
                recs += Recommendation(
                    id = nextId("compression"),
                    clusterId = raw.clusterId,
                    category = RecommendationCategory.RETENTION_WASTE,
                    severity = Severity.MEDIUM,
                    title = "Uncompressed high-volume topic '${topic.name}' (${formatBytes(topic.totalSizeBytes)})",
                    summary = "compression.type is set to 'uncompressed'. Enabling lz4 or zstd typically reduces broker disk & inter-AZ replication traffic by 50–65%.",
                    affectedResource = topic.name,
                    reclaimableBytes = reclaimable,
                    estimatedMonthlySavingsUsd = savings,
                    evidence = mapOf(
                        "compressionType" to topic.compressionType,
                        "currentSize" to formatBytes(topic.totalSizeBytes),
                        "estimatedSavingsPct" to "~55%"
                    ),
                    remediation = RemediationPlan(
                        summary = "Set topic compression.type=zstd (best storage ratio) or lz4 (lowest CPU) and enable producer compression.",
                        dryRunCommands = listOf(
                            "kafka-configs.sh --bootstrap-server $bs --entity-type topics --entity-name ${topic.name} --describe"
                        ),
                        executionCommands = listOf(
                            "kafka-configs.sh --bootstrap-server $bs --entity-type topics --entity-name ${topic.name} --alter --add-config compression.type=zstd"
                        )
                    )
                )
            }

            if ("OVER_PARTITIONED" in topic.wasteFlags) {
                val avgMb = round2((topic.totalSizeBytes.toDouble() / topic.partitionCount.coerceAtLeast(1)) / MB.toDouble())
                recs += Recommendation(
                    id = nextId("overpart"),
                    clusterId = raw.clusterId,
                    category = RecommendationCategory.OVER_PROVISIONED,
                    severity = Severity.LOW,
                    title = "Over-partitioned topic '${topic.name}' (${topic.partitionCount} partitions, ${avgMb} MB avg)",
                    summary = "Topic allocates ${topic.partitionCount} partitions (${topic.partitionCount * topic.replicationFactor} total replicas) " +
                        "for only ${formatBytes(topic.totalSizeBytes)} of data. Excess partitions increase controller metadata, file handles, and failover latency.",
                    affectedResource = topic.name,
                    reclaimableBytes = 0L,
                    estimatedMonthlySavingsUsd = 0.0,
                    evidence = mapOf(
                        "partitionCount" to topic.partitionCount.toString(),
                        "avgPartitionSizeMb" to "$avgMb MB",
                        "totalReplicas" to (topic.partitionCount * topic.replicationFactor).toString()
                    ),
                    remediation = RemediationPlan(
                        summary = "Kafka does not support shrinking partitions in-place; migrate to a right-sized topic (e.g., 3–6 partitions) on next version/rollout.",
                        dryRunCommands = listOf(
                            "kafka-topics.sh --bootstrap-server $bs --describe --topic ${topic.name}"
                        ),
                        executionCommands = listOf(
                            "# Plan a v2 topic with 6 partitions and migrate producers/consumers when convenient."
                        )
                    )
                )
            }
        }

        return recs.sortedWith(
            compareBy<Recommendation> { it.severity.ordinal }
                .thenByDescending { it.reclaimableBytes }
                .thenBy { it.title }
        )
    }

    private fun estimateMonthlyCost(bytes: Long): Double {
        val gb = bytes.toDouble() / GB.toDouble()
        return round2(gb * config.storageCostPerGbMonthUsd)
    }

    private fun round2(v: Double): Double = (v * 100.0).roundToLong() / 100.0

    companion object {
        const val MB: Long = 1024L * 1024L
        const val GB: Long = 1024L * 1024L * 1024L

        const val STALE_30D_DAYS: Long = 30L
        const val STALE_6M_DAYS: Long = 180L
        const val STALE_1Y_DAYS: Long = 365L

        const val TAG_STALE_30D: String = "STALE_30D"
        const val TAG_STALE_6M: String = "STALE_6M"
        const val TAG_STALE_1Y: String = "STALE_1Y"

        private val ISO_DATE_UTC: DateTimeFormatter =
            DateTimeFormatter.ISO_LOCAL_DATE.withZone(ZoneOffset.UTC)

        fun stalenessHumanLabel(tag: String?): String? = when (tag) {
            TAG_STALE_1Y -> "> 1 year"
            TAG_STALE_6M -> "> 6 months"
            TAG_STALE_30D -> "> 30 days"
            else -> null
        }

        fun formatBytes(bytes: Long): String = when {
            bytes >= 1024L * GB -> String.format("%.2f TB", bytes.toDouble() / (1024.0 * GB))
            bytes >= GB -> String.format("%.1f GB", bytes.toDouble() / GB)
            bytes >= MB -> String.format("%.1f MB", bytes.toDouble() / MB)
            bytes >= 1024L -> String.format("%.1f KB", bytes.toDouble() / 1024.0)
            else -> "$bytes B"
        }
    }
}
