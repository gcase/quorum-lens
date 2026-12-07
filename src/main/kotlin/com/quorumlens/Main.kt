package com.quorumlens

import com.quorumlens.config.AnalysisConfig
import com.quorumlens.config.ConfigLoader
import com.quorumlens.http.QuorumLensApp
import com.quorumlens.kafka.ClusterInspector
import com.quorumlens.kafka.DemoClusters
import com.quorumlens.kafka.KafkaAdminClusterInspector
import com.quorumlens.service.ClusterRegistry
import com.quorumlens.storage.SqliteSnapshotRepository
import org.http4k.server.Undertow
import org.http4k.server.asServer
import org.slf4j.LoggerFactory
import java.io.File

fun main(args: Array<String>) {
    val logger = LoggerFactory.getLogger("com.quorumlens.Main")

    val parsed = args.associate { arg ->
        val cleaned = arg.removePrefix("--")
        val idx = cleaned.indexOf('=')
        if (idx > 0) cleaned.substring(0, idx) to cleaned.substring(idx + 1) else cleaned to "true"
    }

    val port = parsed["port"]?.toIntOrNull()
        ?: System.getenv("QUORUMLENS_PORT")?.toIntOrNull()
        ?: 8080

    val configPath = parsed["config"] ?: System.getenv("QUORUMLENS_CONFIG")
    val forceDemo = parsed["demo"]?.equals("true", ignoreCase = true) == true

    val (inspectors: List<ClusterInspector>, baseAnalysisConfig: AnalysisConfig, modeLabel: String) =
        if (!forceDemo && configPath != null && File(configPath).exists()) {
            val appConfig = ConfigLoader.load(configPath)
            logger.info("Loaded ${appConfig.clusters.size} Kafka cluster(s) from $configPath")
            Triple(
                appConfig.clusters.map { KafkaAdminClusterInspector(it) },
                appConfig.analysis,
                "LIVE"
            )
        } else {
            if (!forceDemo && configPath != null) {
                logger.warn("Config file '$configPath' not found; falling back to built-in Demo mode.")
            } else {
                logger.info("Starting QuorumLens in Demo mode (pass --config=config/clusters.yaml to connect to live Kafka clusters).")
            }
            Triple(DemoClusters.allInspectors(simulateLatency = true), AnalysisConfig(), "DEMO")
        }

    val dbPath = parsed["db"] ?: System.getenv("QUORUMLENS_DB") ?: baseAnalysisConfig.dbPath
    val analysisConfig = baseAnalysisConfig.copy(dbPath = dbPath)
    val repository = SqliteSnapshotRepository(
        dbPath = analysisConfig.dbPath,
        historyRetentionDays = analysisConfig.historyRetentionDays
    )

    val registry = ClusterRegistry(
        inspectors = inspectors,
        analysisConfig = analysisConfig,
        repository = repository,
        eagerStart = true,
        seedDemoHistory = (modeLabel == "DEMO")
    )
    val app = QuorumLensApp.create(registry, modeLabel = modeLabel)
    val server = app.asServer(Undertow(port)).start()

    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info("Shutting down QuorumLens...")
        try { server.stop() } catch (_: Exception) {}
        try { registry.close() } catch (_: Exception) {}
    })

    logger.info(
        "QuorumLens ($modeLabel, read-only, concurrency=${analysisConfig.maxConcurrentInspections}, db=${analysisConfig.dbPath}) listening on http://localhost:$port"
    )
}
