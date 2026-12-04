package com.quorumlens.service

import com.quorumlens.config.AnalysisConfig
import com.quorumlens.kafka.ClusterInspector
import com.quorumlens.model.ClusterLoadState
import com.quorumlens.model.Environment
import com.quorumlens.model.HealthStatus
import com.quorumlens.model.QuorumState
import com.quorumlens.model.QuorumStatus
import com.quorumlens.model.RawClusterTelemetry
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class ClusterRegistryAsyncTest {

    @Test
    fun `loads clusters in parallel bounded at maxConcurrentInspections and returns non-blocking LOADING state`() {
        val totalClusters = 12
        val maxConcurrent = 5
        val activeCount = AtomicInteger(0)
        val peakConcurrency = AtomicInteger(0)
        val firstWaveStarted = CountDownLatch(maxConcurrent)
        val releaseGate = CountDownLatch(1)

        val inspectors = (1..totalClusters).map { idx ->
            object : ClusterInspector {
                override val clusterId = "cluster-$idx"
                override val clusterName = "Cluster $idx"
                override val environment = if (idx % 2 == 0) Environment.PROD else Environment.STAGING
                override val region = "us-east-1"
                override val bootstrapServers = "b-$idx.internal:9092"

                override fun inspect(): RawClusterTelemetry {
                    val running = activeCount.incrementAndGet()
                    peakConcurrency.accumulateAndGet(running, ::maxOf)
                    firstWaveStarted.countDown()
                    releaseGate.await(5, TimeUnit.SECONDS)
                    Thread.sleep(25)
                    activeCount.decrementAndGet()
                    return RawClusterTelemetry(
                        clusterId = clusterId,
                        clusterName = clusterName,
                        environment = environment,
                        region = region,
                        bootstrapServers = bootstrapServers,
                        fetchedAt = Instant.now(),
                        defaultBrokerDiskCapacityBytes = 500L * 1024 * 1024 * 1024,
                        controllerId = 1,
                        brokers = emptyList(),
                        quorum = QuorumState(QuorumStatus.HEALTHY, "KRAFT", 1, 1L, 100L, emptyList(), emptyList(), 0L),
                        topics = emptyList()
                    )
                }
            }
        }

        val config = AnalysisConfig(maxConcurrentInspections = maxConcurrent)
        assertEquals(0.05, config.storageCostPerGbMonthUsd)

        ClusterRegistry(inspectors, config, eagerStart = true).use { registry ->
            // Wait for the first 5 workers to enter inspect()
            assertTrue(firstWaveStarted.await(5, TimeUnit.SECONDS), "Expected 5 parallel workers to start")

            // Non-blocking overview must return immediately while inspections are still blocked on releaseGate
            val midOverview = registry.getFleetOverview()
            assertEquals(totalClusters, midOverview.clusterCount)
            assertEquals(0, midOverview.readyClusters)
            assertEquals(totalClusters, midOverview.loadingClusters)
            assertTrue(midOverview.clusters.all { it.loadState == ClusterLoadState.LOADING && it.health == HealthStatus.LOADING })

            // Single cluster call also returns non-blocking LOADING state
            val loadingSnap = registry.getSnapshot("cluster-1")!!
            assertEquals(ClusterLoadState.LOADING, loadingSnap.summary.loadState)

            // Release all inspections and await completion
            releaseGate.countDown()
            registry.awaitAllReady(Duration.ofSeconds(10))

            val finalOverview = registry.getFleetOverview()
            assertEquals(totalClusters, finalOverview.readyClusters)
            assertEquals(0, finalOverview.loadingClusters)
            assertTrue(finalOverview.clusters.all { it.loadState == ClusterLoadState.READY })

            // Concurrency must be strictly bounded by maxConcurrent (5) and > 1 (parallel)
            assertTrue(peakConcurrency.get() in 2..maxConcurrent, "Peak concurrency was ${peakConcurrency.get()}, expected 2..$maxConcurrent")
        }
    }
}
