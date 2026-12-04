package com.quorumlens.kafka

import com.quorumlens.model.Environment
import com.quorumlens.model.RawClusterTelemetry

/**
 * Strictly read-only abstraction for gathering telemetry from a Kafka cluster.
 * Implemented by [KafkaAdminClusterInspector] for live clusters and [DemoClusters] for local/demo mode.
 */
interface ClusterInspector : AutoCloseable {
    val clusterId: String
    val clusterName: String
    val environment: Environment get() = Environment.PROD
    val region: String get() = "unknown"
    val bootstrapServers: String get() = ""
    fun inspect(): RawClusterTelemetry
    override fun close() {}
}
