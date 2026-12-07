package com.quorumlens.http

import com.quorumlens.kafka.DemoClusters
import com.quorumlens.service.ClusterRegistry
import org.http4k.core.Method.GET
import org.http4k.core.Method.POST
import org.http4k.core.Request
import org.http4k.core.Status.Companion.NOT_FOUND
import org.http4k.core.Status.Companion.OK
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

/**
 * Pure in-memory http4k HttpHandler tests — zero ports opened, instant execution.
 */
class QuorumLensHttpTest {

    private lateinit var registry: ClusterRegistry
    private lateinit var app: org.http4k.core.HttpHandler

    @BeforeEach
    fun setUp() {
        registry = ClusterRegistry(
            inspectors = DemoClusters.allInspectors(simulateLatency = false),
            seedDemoHistory = true
        )
        registry.awaitAllReady()
        app = QuorumLensApp.create(registry, modeLabel = "DEMO")
    }

    @AfterEach
    fun tearDown() {
        registry.close()
    }

    @Test
    fun `health endpoint reports read-only UP status and bounded concurrency`() {
        val response = app(Request(GET, "/api/health"))
        assertEquals(OK, response.status)
        val body = response.bodyString()
        assertTrue(body.contains("\"readOnly\":true"))
        assertTrue(body.contains("\"clusters\":8"))
        assertTrue(body.contains("\"maxConcurrentInspections\":5"))
    }

    @Test
    fun `fleet overview aggregates all demo clusters and defaults cost to 0_05`() {
        val response = app(Request(GET, "/api/overview"))
        assertEquals(OK, response.status)
        val body = response.bodyString()
        assertTrue(body.contains("\"clusterCount\":8"))
        assertTrue(body.contains("\"readyClusters\":8"))
        assertTrue(body.contains("\"loadingClusters\":0"))
        assertTrue(body.contains("\"storageCostPerGbMonthUsd\":0.05"))
        assertTrue(body.contains("prod-us-east-orders"))
        assertTrue(body.contains("prod-eu-west-payments"))
    }

    @Test
    fun `fleet overview supports filtering clusters by name or region`() {
        val response = app(Request(GET, "/api/overview?search=payments"))
        assertEquals(OK, response.status)
        val body = response.bodyString()
        assertTrue(body.contains("\"clusterCount\":1"))
        assertTrue(body.contains("prod-eu-west-payments"))
        assertFalse(body.contains("prod-us-east-orders"))
    }

    @Test
    fun `topic filtering supports azIssue and urpOnly queries`() {
        val azRes = app(Request(GET, "/api/clusters/prod-us-east-orders/topics?azIssue=true"))
        assertEquals(OK, azRes.status)
        assertTrue(azRes.bodyString().contains("inventory.reservations.v1"))

        val urpRes = app(Request(GET, "/api/clusters/prod-us-east-orders/topics?urpOnly=true"))
        assertEquals(OK, urpRes.status)
        assertTrue(urpRes.bodyString().contains("clickstream.raw.ingested"))

        val stale6mRes = app(Request(GET, "/api/clusters/prod-us-east-orders/topics?stale=6m"))
        assertEquals(OK, stale6mRes.status)
        assertTrue(stale6mRes.bodyString().contains("orders.legacy.v1.deprecated"))
        assertFalse(stale6mRes.bodyString().contains("orders.events.v2"))

        val stale1yRes = app(Request(GET, "/api/clusters/prod-us-west-billing/topics?stale=1y"))
        assertEquals(OK, stale1yRes.status)
        assertTrue(stale1yRes.bodyString().contains("billing.legacy.exports.2024"))

        // Server-side paginated topics + lazy topic detail
        val paged = app(Request(GET, "/api/clusters/prod-us-east-orders/topics?page=1&pageSize=2"))
        assertEquals(OK, paged.status)
        assertTrue(paged.bodyString().contains("\"pageSize\":2"))
        assertTrue(paged.bodyString().contains("\"totalPages\":3"))

        val singleTopic = app(Request(GET, "/api/clusters/prod-us-east-orders/topics/clickstream.raw.ingested"))
        assertEquals(OK, singleTopic.status)
        assertTrue(singleTopic.bodyString().contains("\"partitions\":["))
    }

    @Test
    fun `cluster detail, history, and cross-cluster topic search endpoints return SQLite-backed results`() {
        val detail = app(Request(GET, "/api/clusters/prod-us-east-orders/detail?hours=168"))
        assertEquals(OK, detail.status)
        val detailBody = detail.bodyString()
        assertTrue(detailBody.contains("\"topicFacets\""))
        assertTrue(detailBody.contains("\"history\":["))

        val history = app(Request(GET, "/api/clusters/prod-us-east-orders/history?hours=168"))
        assertEquals(OK, history.status)
        assertTrue(history.bodyString().contains("\"totalStorageBytes\""))
        assertTrue(history.bodyString().contains("\"reclaimableBytes\""))

        val globalSearch = app(Request(GET, "/api/topics/search?q=billing"))
        assertEquals(OK, globalSearch.status)
        assertTrue(globalSearch.bodyString().contains("billing.legacy.exports.2024"))
        assertTrue(globalSearch.bodyString().contains("prod-us-west-billing"))
    }

    @Test
    fun `reassignment plan endpoint returns valid kafka reassignment json`() {
        val res = app(Request(GET, "/api/clusters/prod-us-east-orders/reassignment-plan?type=az-fix&topic=inventory.reservations.v1"))
        assertEquals(OK, res.status)
        assertTrue(res.bodyString().contains("reassign-az-inventory.reservations.v1.json"))

        val diskRes = app(Request(GET, "/api/clusters/prod-us-east-orders/reassignment-plan?type=disk-balance&brokerId=1"))
        assertEquals(OK, diskRes.status)
        assertTrue(diskRes.bodyString().contains("rebalance-disk-broker-1.json"))
    }

    @Test
    fun `unknown cluster returns 404 and refresh endpoints return 200`() {
        assertEquals(NOT_FOUND, app(Request(GET, "/api/clusters/does-not-exist")).status)
        assertEquals(OK, app(Request(POST, "/api/clusters/prod-us-east-orders/refresh")).status)
        assertEquals(OK, app(Request(POST, "/api/refresh")).status)
    }
}
