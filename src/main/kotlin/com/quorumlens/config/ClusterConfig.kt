package com.quorumlens.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.quorumlens.model.Environment
import java.io.File

data class AnalysisConfig(
    val storageCostPerGbMonthUsd: Double = 0.05,
    val brokerHotUsageThresholdPct: Double = 75.0,
    val brokerDiskSkewRatioThreshold: Double = 1.25,
    val highRetentionDaysThreshold: Int = 30,
    val overPartitionedMinPartitions: Int = 12,
    val overPartitionedMaxAvgPartitionMb: Double = 5.0,
    val cacheTtlSeconds: Long = 60,
    val maxConcurrentInspections: Int = 5,
    val dbPath: String = "data/quorumlens.db",
    val historyRetentionDays: Int = 30
)

data class ClusterDefinition(
    val id: String,
    val name: String,
    val environment: Environment = Environment.PROD,
    val region: String = "us-east-1",
    val bootstrapServers: String,
    val defaultBrokerDiskCapacityGb: Long = 1000,
    /**
     * Metadata mode: "AUTO" (auto-detect KRaft vs ZooKeeper), "KRAFT", or "ZOOKEEPER" (Kafka 3.9 ZK).
     */
    val metadataMode: String = "AUTO",
    /**
     * Optional ZooKeeper ensemble connection string (e.g. "zk-1:2181,zk-2:2181,zk-3:2181") for Kafka 3.9 ZK clusters.
     * When set, QuorumLens runs read-only 4-letter-word (`mntr`) probes to display live ZooKeeper quorum health.
     */
    val zookeeperConnect: String? = null,
    val properties: Map<String, String> = emptyMap()
)

data class AppConfig(
    val analysis: AnalysisConfig = AnalysisConfig(),
    val clusters: List<ClusterDefinition> = emptyList()
)

object ConfigLoader {
    private val yamlMapper = ObjectMapper(YAMLFactory()).registerKotlinModule()
    private val envVarRegex = Regex("""\$\{([A-Za-z0-9_]+)(?::([^}]*))?}""")

    fun load(path: String): AppConfig {
        val file = File(path)
        require(file.exists()) { "Configuration file not found: $path" }
        val rawText = file.readText()
        val interpolated = interpolateEnvVars(rawText)
        return yamlMapper.readValue(interpolated, AppConfig::class.java)
    }

    internal fun interpolateEnvVars(input: String, env: Map<String, String> = System.getenv()): String =
        envVarRegex.replace(input) { match ->
            val key = match.groupValues[1]
            val defaultVal = match.groupValues.getOrNull(2)?.takeIf { it.isNotEmpty() }
            env[key] ?: defaultVal ?: match.value
        }
}
