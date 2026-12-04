package com.quorumlens.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.quorumlens.model.Environment
import java.io.File

data class AnalysisConfig(
    val storageCostPerGbMonthUsd: Double = 0.12,
    val brokerHotUsageThresholdPct: Double = 75.0,
    val brokerDiskSkewRatioThreshold: Double = 1.25,
    val highRetentionDaysThreshold: Int = 30,
    val overPartitionedMinPartitions: Int = 12,
    val overPartitionedMaxAvgPartitionMb: Double = 5.0,
    val cacheTtlSeconds: Long = 60
)

data class ClusterDefinition(
    val id: String,
    val name: String,
    val environment: Environment = Environment.PROD,
    val region: String = "us-east-1",
    val bootstrapServers: String,
    val defaultBrokerDiskCapacityGb: Long = 1000,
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
