package com.quorumlens.analysis

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.quorumlens.model.BrokerAudit
import com.quorumlens.model.TopicAudit

data class PartitionAssignmentEntry(
    val topic: String,
    val partition: Int,
    val replicas: List<Int>,
    val log_dirs: List<String>
)

data class KafkaReassignmentDocument(
    val version: Int = 1,
    val partitions: List<PartitionAssignmentEntry>
)

/**
 * Generates valid, AZ-aware Kafka partition reassignment JSON plans
 * compatible with `kafka-reassign-partitions.sh --reassignment-json-file`.
 */
object ReassignmentPlanner {

    private val prettyJson: ObjectMapper = ObjectMapper()
        .registerKotlinModule()
        .enable(SerializationFeature.INDENT_OUTPUT)

    /**
     * Produces a rack-diverse reassignment plan for a topic whose partitions are not spread across AZs.
     * Picks the lowest-disk-utilization broker from each distinct AZ, rotating leader AZ per partition.
     */
    fun planAzSpread(topic: TopicAudit, brokers: List<BrokerAudit>): String {
        val brokersByRack = brokers.groupBy { it.rack }
        val distinctRacks = brokersByRack.keys.sorted()
        if (distinctRacks.isEmpty() || brokers.isEmpty()) {
            return prettyJson.writeValueAsString(KafkaReassignmentDocument(partitions = emptyList()))
        }

        // Track simulated disk footprint so consecutive partitions balance across brokers within an AZ
        val simulatedBytes = brokers.associate { it.id to it.diskUsedBytes }.toMutableMap()

        val entries = topic.partitions
            .filter { !it.isAzBalanced }
            .ifEmpty { topic.partitions }
            .mapIndexed { idx, part ->
                val rf = part.replicas.size.coerceAtLeast(1).coerceAtMost(brokers.size)
                val chosen = mutableListOf<Int>()
                val usedRacks = mutableSetOf<String>()

                // Rotate starting rack per partition so leaders are also spread across AZs
                val rotatedRacks = distinctRacks.indices.map { offset ->
                    distinctRacks[(idx + offset) % distinctRacks.size]
                }

                // Pass 1: pick at most 1 broker per distinct AZ (least loaded in that AZ)
                for (rack in rotatedRacks) {
                    if (chosen.size >= rf) break
                    val candidate = brokersByRack[rack]
                        .orEmpty()
                        .filter { it.id !in chosen }
                        .minByOrNull { simulatedBytes[it.id] ?: 0L }
                    if (candidate != null) {
                        chosen += candidate.id
                        usedRacks += rack
                    }
                }

                // Pass 2: if RF > number of AZs, fill remaining replicas with least-loaded brokers
                if (chosen.size < rf) {
                    brokers
                        .filter { it.id !in chosen }
                        .sortedBy { simulatedBytes[it.id] ?: 0L }
                        .take(rf - chosen.size)
                        .forEach { chosen += it.id }
                }

                // Update simulated usage for newly assigned brokers
                val perReplicaSize = part.sizeBytes / part.replicas.size.coerceAtLeast(1)
                chosen.forEach { brokerId ->
                    if (brokerId !in part.replicas) {
                        simulatedBytes[brokerId] = (simulatedBytes[brokerId] ?: 0L) + perReplicaSize
                    }
                }

                PartitionAssignmentEntry(
                    topic = topic.name,
                    partition = part.partition,
                    replicas = chosen,
                    log_dirs = List(chosen.size) { "any" }
                )
            }

        return prettyJson.writeValueAsString(KafkaReassignmentDocument(partitions = entries))
    }

    /**
     * Produces a disk-balancing reassignment plan that moves the heaviest partition replicas off a hot broker
     * onto cooler brokers while preserving AZ diversity whenever possible.
     */
    fun planDiskRebalance(
        hotBroker: BrokerAudit,
        allBrokers: List<BrokerAudit>,
        topics: List<TopicAudit>,
        maxPartitionsToMove: Int = 8
    ): Pair<String, Long> {
        val brokerById = allBrokers.associateBy { it.id }
        val simulatedBytes = allBrokers.associate { it.id to it.diskUsedBytes }.toMutableMap()
        val meanBytes = allBrokers.map { it.diskUsedBytes }.average().toLong()

        data class CandidateReplica(
            val topic: String,
            val partition: Int,
            val replicas: List<Int>,
            val replicaSizeBytes: Long
        )

        val candidates = topics.flatMap { topic ->
            topic.partitions
                .filter { hotBroker.id in it.replicas }
                .map { p ->
                    val perReplicaBytes = p.sizeBytes / p.replicas.size.coerceAtLeast(1)
                    CandidateReplica(topic.name, p.partition, p.replicas, perReplicaBytes)
                }
        }.sortedByDescending { it.replicaSizeBytes }

        val entries = mutableListOf<PartitionAssignmentEntry>()
        var bytesMoved = 0L

        for (candidate in candidates) {
            if (entries.size >= maxPartitionsToMove) break
            val currentHotBytes = simulatedBytes[hotBroker.id] ?: 0L
            if (currentHotBytes <= (meanBytes * 1.05).toLong() && entries.isNotEmpty()) break

            val existingBrokers = candidate.replicas.toSet()
            val otherRacks = candidate.replicas
                .filter { it != hotBroker.id }
                .mapNotNull { brokerById[it]?.rack }
                .toSet()

            // Prefer a cooler broker in the same rack (keeps exact AZ balance), else a cooler broker in a non-duplicate rack, else coolest available
            val eligible = allBrokers.filter {
                it.id != hotBroker.id && it.id !in existingBrokers &&
                    (simulatedBytes[it.id] ?: 0L) + candidate.replicaSizeBytes < currentHotBytes
            }

            val target = eligible
                .filter { it.rack == hotBroker.rack }
                .minByOrNull { simulatedBytes[it.id] ?: 0L }
                ?: eligible
                    .filter { it.rack !in otherRacks }
                    .minByOrNull { simulatedBytes[it.id] ?: 0L }
                ?: eligible.minByOrNull { simulatedBytes[it.id] ?: 0L }

            if (target != null) {
                val newReplicas = candidate.replicas.map { if (it == hotBroker.id) target.id else it }
                entries += PartitionAssignmentEntry(
                    topic = candidate.topic,
                    partition = candidate.partition,
                    replicas = newReplicas,
                    log_dirs = List(newReplicas.size) { "any" }
                )
                simulatedBytes[hotBroker.id] = maxOf(0L, currentHotBytes - candidate.replicaSizeBytes)
                simulatedBytes[target.id] = (simulatedBytes[target.id] ?: 0L) + candidate.replicaSizeBytes
                bytesMoved += candidate.replicaSizeBytes
            }
        }

        val json = prettyJson.writeValueAsString(KafkaReassignmentDocument(partitions = entries))
        return json to bytesMoved
    }
}
