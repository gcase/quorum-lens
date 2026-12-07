package com.quorumlens.kafka

import com.quorumlens.config.ClusterDefinition
import com.quorumlens.model.ConsumerGroupSummary
import com.quorumlens.model.QuorumNode
import com.quorumlens.model.QuorumState
import com.quorumlens.model.QuorumStatus
import com.quorumlens.model.RawBroker
import com.quorumlens.model.RawClusterTelemetry
import com.quorumlens.model.RawLogDir
import com.quorumlens.model.RawPartition
import com.quorumlens.model.RawTopic
import com.quorumlens.model.TopicPartitionKey
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec
import org.apache.kafka.clients.admin.ListGroupsOptions
import org.apache.kafka.clients.admin.ListTopicsOptions
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.admin.QuorumInfo
import org.apache.kafka.common.GroupState
import org.apache.kafka.common.Node
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.ClusterAuthorizationException
import org.apache.kafka.common.errors.InvalidRequestException
import org.apache.kafka.common.errors.UnsupportedEndpointTypeException
import org.apache.kafka.common.errors.UnsupportedVersionException
import org.slf4j.LoggerFactory
import java.time.Duration
import java.time.Instant
import java.util.Properties
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit

/**
 * Read-only Apache Kafka AdminClient inspector.
 *
 * Strictly invokes read-only Describe/List APIs:
 *  - describeCluster()
 *  - describeMetadataQuorum()
 *  - listTopics() + describeTopics()
 *  - describeLogDirs()
 *  - describeConfigs()
 *  - listGroups(forConsumerGroups) + describeConsumerGroups() + listConsumerGroupOffsets()
 *  - listOffsets(EARLIEST / LATEST)
 */
class KafkaAdminClusterInspector(
    private val definition: ClusterDefinition,
    private val timeoutSeconds: Long = 15L
) : ClusterInspector {

    private val logger = LoggerFactory.getLogger(javaClass)

    override val clusterId: String = definition.id
    override val clusterName: String = definition.name
    override val environment = definition.environment
    override val region: String = definition.region
    override val bootstrapServers: String = definition.bootstrapServers

    private val adminClient: AdminClient by lazy {
        val props = Properties().apply {
            put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, definition.bootstrapServers)
            put(AdminClientConfig.CLIENT_ID_CONFIG, "quorum-lens-readonly-${definition.id}")
            put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (timeoutSeconds * 1000).toString())
            put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (timeoutSeconds * 1000).toString())
            definition.properties.forEach { (k, v) -> put(k, v) }
        }
        AdminClient.create(props)
    }

    override fun inspect(): RawClusterTelemetry {
        val now = Instant.now()
        val clusterResult = adminClient.describeCluster()
        val nodes: List<Node> = clusterResult.nodes().get(timeoutSeconds, TimeUnit.SECONDS).sortedBy { it.id() }
        val controller: Node? = runCatching {
            clusterResult.controller().get(timeoutSeconds, TimeUnit.SECONDS)
        }.getOrNull()

        val rackByNodeId = nodes.associate { it.id() to it.rack() }
        val brokerIds = nodes.map { it.id() }

        // 1. Metadata Quorum telemetry (supports both Kafka 4.x KRaft and Kafka 3.9 ZooKeeper clusters)
        val quorum = inspectQuorum(controller, nodes, rackByNodeId, now)

        // 2. Per-broker log-dir disk usage (exact per-partition byte footprints)
        val logDirsByBroker = inspectLogDirs(brokerIds)

        // 3. User topics + partition metadata (URP, offline, ISR, replicas)
        val topicNames = adminClient
            .listTopics(ListTopicsOptions().listInternal(false))
            .names()
            .get(timeoutSeconds, TimeUnit.SECONDS)
            .sorted()

        val topicDescriptions = if (topicNames.isNotEmpty()) {
            adminClient.describeTopics(topicNames).allTopicNames().get(timeoutSeconds, TimeUnit.SECONDS)
        } else {
            emptyMap()
        }

        // 4. Topic configurations (retention, min.insync.replicas, cleanup.policy, compression)
        val topicConfigs = inspectTopicConfigs(topicNames)

        // 5. Partition earliest, latest offsets & max record timestamps (to count messages & last-written date)
        val allTopicPartitions = topicDescriptions.values.flatMap { td ->
            td.partitions().map { TopicPartition(td.name(), it.partition()) }
        }
        val earliestOffsets = fetchOffsets(allTopicPartitions, OffsetSpec.earliest())
        val latestOffsets = fetchOffsets(allTopicPartitions, OffsetSpec.latest())
        val nonEmptyPartitions = allTopicPartitions.filter { tp ->
            val earliest = earliestOffsets[tp]
            val latest = latestOffsets[tp]
            earliest == null || latest == null || latest > earliest
        }
        val maxTimestamps = fetchMaxTimestamps(nonEmptyPartitions)

        // 6. Consumer groups & committed offsets (to detect unused/idle topics & consumer lag)
        val consumerGroupsByTopic = inspectConsumerGroupsByTopic(latestOffsets)

        val rawBrokers = nodes.map { node ->
            RawBroker(
                id = node.id(),
                host = node.host(),
                port = node.port(),
                rack = node.rack(),
                logDirs = logDirsByBroker[node.id()].orEmpty()
            )
        }

        val rawTopics = topicNames.mapNotNull { topicName ->
            val desc = topicDescriptions[topicName] ?: return@mapNotNull null
            val cfg = topicConfigs[topicName].orEmpty()

            val partitions = desc.partitions().sortedBy { it.partition() }.map { p ->
                val tp = TopicPartition(topicName, p.partition())
                val earliest = earliestOffsets[tp] ?: 0L
                val latest = latestOffsets[tp] ?: earliest
                RawPartition(
                    partition = p.partition(),
                    leaderId = p.leader()?.id()?.takeIf { it >= 0 },
                    replicas = p.replicas().map { it.id() },
                    isr = p.isr().map { it.id() },
                    earliestOffset = earliest,
                    latestOffset = maxOf(earliest, latest),
                    lastWrittenTimestampMs = maxTimestamps[tp]
                )
            }

            RawTopic(
                name = topicName,
                minInSyncReplicas = cfg["min.insync.replicas"]?.toIntOrNull() ?: 1,
                retentionMs = cfg["retention.ms"]?.toLongOrNull() ?: 604_800_000L, // 7d default
                retentionBytes = cfg["retention.bytes"]?.toLongOrNull() ?: -1L,
                cleanupPolicy = cfg["cleanup.policy"] ?: "delete",
                compressionType = cfg["compression.type"] ?: "producer",
                partitions = partitions,
                consumerGroups = consumerGroupsByTopic[topicName].orEmpty()
            )
        }

        return RawClusterTelemetry(
            clusterId = definition.id,
            clusterName = definition.name,
            environment = definition.environment,
            region = definition.region,
            bootstrapServers = definition.bootstrapServers,
            fetchedAt = now,
            defaultBrokerDiskCapacityBytes = definition.defaultBrokerDiskCapacityGb * 1024L * 1024L * 1024L,
            controllerId = controller?.id(),
            brokers = rawBrokers,
            quorum = quorum,
            topics = rawTopics
        )
    }

    private fun inspectQuorum(
        controller: Node?,
        allBrokers: List<Node>,
        rackByNodeId: Map<Int, String?>,
        now: Instant
    ): QuorumState {
        // Explicit ZooKeeper mode (Kafka 3.9 ZK) or zookeeperConnect configured in AUTO mode:
        // skip DescribeMetadataQuorum RPC and inspect ZooKeeper-elected controller + optional ZK ensemble directly.
        if (definition.metadataMode.equals("ZOOKEEPER", ignoreCase = true) ||
            (definition.metadataMode.equals("AUTO", ignoreCase = true) && !definition.zookeeperConnect.isNullOrBlank())
        ) {
            return ZooKeeperQuorumProber.buildZooKeeperQuorumState(
                controller = controller,
                allBrokers = allBrokers,
                zookeeperConnect = definition.zookeeperConnect
            )
        }

        return try {
            val info: QuorumInfo = adminClient.describeMetadataQuorum()
                .quorumInfo()
                .get(timeoutSeconds, TimeUnit.SECONDS)

            val nowMs = now.toEpochMilli()
            val leaderId = info.leaderId().takeIf { it >= 0 }
            val highWatermark = info.highWatermark()

            fun mapReplica(replica: QuorumInfo.ReplicaState, role: String): QuorumNode {
                val lag = maxOf(0L, highWatermark - replica.logEndOffset())
                val lastFetchAgo = if (replica.lastFetchTimestamp().isPresent) {
                    maxOf(0L, nowMs - replica.lastFetchTimestamp().asLong)
                } else null
                val lastCaughtUpAgo = if (replica.lastCaughtUpTimestamp().isPresent) {
                    maxOf(0L, nowMs - replica.lastCaughtUpTimestamp().asLong)
                } else null
                val healthy = replica.replicaId() == leaderId ||
                    (lag < 1000L && (lastCaughtUpAgo == null || lastCaughtUpAgo < 30_000L))
                return QuorumNode(
                    replicaId = replica.replicaId(),
                    role = role,
                    rack = rackByNodeId[replica.replicaId()],
                    logEndOffset = replica.logEndOffset(),
                    lag = lag,
                    lastFetchAgoMs = lastFetchAgo,
                    lastCaughtUpAgoMs = lastCaughtUpAgo,
                    healthy = healthy
                )
            }

            val voters = info.voters().map { v ->
                val role = if (v.replicaId() == leaderId) "LEADER" else "VOTER"
                mapReplica(v, role)
            }.sortedBy { it.replicaId }

            val observers = info.observers().map { o ->
                mapReplica(o, "OBSERVER")
            }.sortedBy { it.replicaId }

            val healthyVoters = voters.count { it.healthy }
            val majority = (voters.size / 2) + 1
            val maxVoterLag = voters.maxOfOrNull { it.lag } ?: 0L

            val notes = mutableListOf<String>()
            val status = when {
                leaderId == null || healthyVoters < majority -> {
                    notes += "Quorum has lost majority ($healthyVoters/${voters.size} healthy voters)."
                    QuorumStatus.NO_QUORUM
                }
                healthyVoters < voters.size || maxVoterLag > 500L -> {
                    notes += "One or more KRaft voters are lagging behind high watermark."
                    QuorumStatus.DEGRADED
                }
                voters.size < 3 -> {
                    notes += "Controller quorum has only ${voters.size} voter(s); 3+ recommended for HA."
                    QuorumStatus.DEGRADED
                }
                else -> QuorumStatus.HEALTHY
            }

            QuorumState(
                status = status,
                mode = "KRAFT",
                leaderId = leaderId,
                leaderEpoch = info.leaderEpoch(),
                highWatermark = highWatermark,
                voters = voters,
                observers = observers,
                maxVoterLag = maxVoterLag,
                notes = notes
            )
        } catch (ex: ExecutionException) {
            val cause = ex.cause
            when (cause) {
                is UnsupportedVersionException,
                is UnsupportedEndpointTypeException,
                is InvalidRequestException -> {
                    // Kafka 3.9 ZooKeeper brokers do not serve DescribeMetadataQuorum; gracefully fall back to ZK mode
                    logger.info("Cluster '${definition.id}' does not expose KRaft DescribeMetadataQuorum (${cause.javaClass.simpleName}); treating as Kafka 3.9 ZooKeeper mode.")
                    ZooKeeperQuorumProber.buildZooKeeperQuorumState(
                        controller = controller,
                        allBrokers = allBrokers,
                        zookeeperConnect = definition.zookeeperConnect
                    )
                }
                is ClusterAuthorizationException -> {
                    logger.warn("Missing Cluster DESCRIBE ACL for DescribeMetadataQuorum on cluster ${definition.id}")
                    QuorumState(
                        status = QuorumStatus.UNKNOWN,
                        mode = "UNKNOWN",
                        leaderId = controller?.id(),
                        leaderEpoch = 0L,
                        highWatermark = 0L,
                        voters = emptyList(),
                        observers = emptyList(),
                        maxVoterLag = 0L,
                        notes = listOf("Missing ACL: grant DESCRIBE on Cluster resource to inspect metadata quorum.")
                    )
                }
                else -> {
                    logger.warn("Failed to describe metadata quorum for cluster ${definition.id}: ${ex.message}")
                    QuorumState(
                        status = QuorumStatus.UNKNOWN,
                        mode = "UNKNOWN",
                        leaderId = controller?.id(),
                        leaderEpoch = 0L,
                        highWatermark = 0L,
                        voters = emptyList(),
                        observers = emptyList(),
                        maxVoterLag = 0L,
                        notes = listOf("DescribeMetadataQuorum error: ${cause?.message ?: ex.message}")
                    )
                }
            }
        } catch (ex: Exception) {
            logger.warn("Failed to describe metadata quorum for cluster ${definition.id}: ${ex.message}")
            QuorumState(
                status = QuorumStatus.UNKNOWN,
                mode = "UNKNOWN",
                leaderId = controller?.id(),
                leaderEpoch = 0L,
                highWatermark = 0L,
                voters = emptyList(),
                observers = emptyList(),
                maxVoterLag = 0L,
                notes = listOf("DescribeMetadataQuorum error: ${ex.message}")
            )
        }
    }

    private fun inspectLogDirs(brokerIds: List<Int>): Map<Int, List<RawLogDir>> {
        if (brokerIds.isEmpty()) return emptyMap()
        return runCatching {
            val response = adminClient.describeLogDirs(brokerIds)
                .allDescriptions()
                .get(timeoutSeconds, TimeUnit.SECONDS)

            response.mapValues { (_, dirs) ->
                dirs.map { (path, desc) ->
                    val sizes = desc.replicaInfos().entries.associate { (tp, info) ->
                        TopicPartitionKey(tp.topic(), tp.partition()) to info.size()
                    }
                    RawLogDir(
                        path = path,
                        totalBytes = if (desc.totalBytes().isPresent) desc.totalBytes().asLong else null,
                        usableBytes = if (desc.usableBytes().isPresent) desc.usableBytes().asLong else null,
                        error = desc.error()?.message,
                        replicaSizes = sizes
                    )
                }
            }
        }.onFailure {
            logger.warn("DescribeLogDirs failed for cluster ${definition.id}: ${it.message}")
        }.getOrDefault(emptyMap())
    }

    private fun inspectTopicConfigs(topicNames: List<String>): Map<String, Map<String, String>> {
        if (topicNames.isEmpty()) return emptyMap()
        return runCatching {
            val resources = topicNames.map { ConfigResource(ConfigResource.Type.TOPIC, it) }
            val result = adminClient.describeConfigs(resources).all().get(timeoutSeconds, TimeUnit.SECONDS)
            result.entries.associate { (resource, config) ->
                resource.name() to config.entries().associate { it.name() to (it.value() ?: "") }
            }
        }.onFailure {
            logger.warn("DescribeConfigs failed for cluster ${definition.id}: ${it.message}")
        }.getOrDefault(emptyMap())
    }

    private fun fetchOffsets(
        partitions: List<TopicPartition>,
        spec: OffsetSpec
    ): Map<TopicPartition, Long> {
        if (partitions.isEmpty()) return emptyMap()
        val combined = mutableMapOf<TopicPartition, Long>()
        for (batch in partitions.chunked(OFFSET_BATCH_SIZE)) {
            try {
                val request = batch.associateWith { spec }
                adminClient.listOffsets(request)
                    .all()
                    .get(timeoutSeconds, TimeUnit.SECONDS)
                    .forEach { (tp, info) -> combined[tp] = maxOf(0L, info.offset()) }
            } catch (ex: Exception) {
                logger.warn("ListOffsets failed for cluster ${definition.id} (batch of ${batch.size}): ${ex.message}")
            }
        }
        return combined
    }

    /**
     * Queries each partition's maximum record timestamp using Kafka's OffsetSpec.maxTimestamp() (KIP-734),
     * supported on both Kafka 3.9 and 4.3.x without consuming any message payloads.
     */
    private fun fetchMaxTimestamps(
        partitions: List<TopicPartition>
    ): Map<TopicPartition, Long> {
        if (partitions.isEmpty()) return emptyMap()
        val combined = mutableMapOf<TopicPartition, Long>()
        for (batch in partitions.chunked(OFFSET_BATCH_SIZE)) {
            try {
                val request = batch.associateWith { OffsetSpec.maxTimestamp() }
                adminClient.listOffsets(request)
                    .all()
                    .get(timeoutSeconds, TimeUnit.SECONDS)
                    .forEach { (tp, info) ->
                        if (info.timestamp() > 0L) {
                            combined[tp] = info.timestamp()
                        }
                    }
            } catch (ex: Exception) {
                logger.warn("ListOffsets(maxTimestamp) failed for cluster ${definition.id} (batch of ${batch.size}): ${ex.message}")
            }
        }
        return combined
    }

    private fun inspectConsumerGroupsByTopic(
        latestOffsets: Map<TopicPartition, Long>
    ): Map<String, List<ConsumerGroupSummary>> {
        return runCatching {
            val listings = try {
                adminClient.listGroups(ListGroupsOptions.forConsumerGroups())
                    .all()
                    .get(timeoutSeconds, TimeUnit.SECONDS)
            } catch (ex: ExecutionException) {
                if (ex.cause is UnsupportedVersionException) {
                    // Fallback for Kafka 3.9/older brokers that do not support ListGroups TypesFilter
                    adminClient.listGroups()
                        .all()
                        .get(timeoutSeconds, TimeUnit.SECONDS)
                } else {
                    throw ex
                }
            }
            if (listings.isEmpty()) return emptyMap()

            val groupIds = listings.map { it.groupId() }
            val descriptions = adminClient.describeConsumerGroups(groupIds)
                .all()
                .get(timeoutSeconds, TimeUnit.SECONDS)

            val offsetsByGroup = try {
                val specs = groupIds.associateWith { ListConsumerGroupOffsetsSpec() }
                adminClient.listConsumerGroupOffsets(specs)
                    .all()
                    .get(timeoutSeconds, TimeUnit.SECONDS)
            } catch (ex: Exception) {
                logger.debug("Batched listConsumerGroupOffsets failed on cluster ${definition.id}, falling back per group: ${ex.message}")
                groupIds.associateWith { gid ->
                    runCatching {
                        adminClient.listConsumerGroupOffsets(mapOf(gid to ListConsumerGroupOffsetsSpec()))
                            .partitionsToOffsetAndMetadata(gid)
                            .get(timeoutSeconds, TimeUnit.SECONDS)
                    }.getOrDefault(emptyMap())
                }
            }

            val byTopic = mutableMapOf<String, MutableList<ConsumerGroupSummary>>()

            for ((groupId, desc) in descriptions) {
                val offsets = offsetsByGroup[groupId].orEmpty()

                val assignedTopics = desc.members()
                    .flatMap { it.assignment().topicPartitions() }
                    .map { it.topic() }
                    .toSet()

                val committedTopics = offsets.keys.map { it.topic() }.toSet()
                val relatedTopics = assignedTopics + committedTopics

                val stateName = when (desc.groupState()) {
                    GroupState.STABLE -> "STABLE"
                    GroupState.ASSIGNING,
                    GroupState.RECONCILING,
                    GroupState.PREPARING_REBALANCE,
                    GroupState.COMPLETING_REBALANCE -> "REBALANCING"
                    GroupState.EMPTY -> "EMPTY"
                    GroupState.DEAD -> "DEAD"
                    else -> desc.groupState().name
                }

                for (topic in relatedTopics) {
                    val topicOffsets = offsets.filterKeys { it.topic() == topic }
                    val lag = topicOffsets.entries.sumOf { (tp, om) ->
                        val endOffset = latestOffsets[tp] ?: om.offset()
                        maxOf(0L, endOffset - om.offset())
                    }
                    byTopic.computeIfAbsent(topic) { mutableListOf() }.add(
                        ConsumerGroupSummary(
                            groupId = groupId,
                            state = stateName,
                            memberCount = desc.members().size,
                            totalLag = lag
                        )
                    )
                }
            }
            byTopic
        }.onFailure {
            logger.warn("Consumer group inspection failed for cluster ${definition.id}: ${it.message}")
        }.getOrDefault(emptyMap())
    }

    override fun close() {
        try { adminClient.close(Duration.ofSeconds(3)) } catch (_: Exception) {}
    }

    companion object {
        private const val OFFSET_BATCH_SIZE = 2000
    }
}
