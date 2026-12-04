package com.quorumlens.http

import com.quorumlens.kafka.DemoClusters
import com.quorumlens.service.ClusterRegistry
import org.http4k.core.Method.GET
import org.http4k.core.Method.POST
import org.http4k.core.Request
import org.http4k.core.Status.Companion.NOT_FOUND
import org.http4k.core.Status.Companion.OK
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/**
 * Pure in-memory http4k HttpHandler tests — zero ports opened, instant execution.
 */
class QuorumLensHttpTest {

    private val registry = ClusterRegistry(DemoClusters.allInspectors())
    private val app = QuorumLensApp.create(registry, modeLabel = "DEMO")

    @Test
    fun `health endpoint reports read-only UP status`() {
        val response = app(Request(GET, "/api/health"))
        assertEquals(OK, response.status)
        assertTrue(response.bodyString().contains("\"readOnly\":true"))
        assertTrue(response.bodyString().contains("\"clusters\":4"))
    }

    @Test
    fun `fleet overview aggregates all demo clusters`() {
        val response = app(Request(GET, "/api/overview"))
        assertEquals(OK, response.status)
        val body = response.bodyString()
        assertTrue(body.contains("\"clusterCount\":4"))
        assertTrue(body.contains("prod-us-east-orders"))
        assertTrue(body.contains("prod-eu-west-payments"))
    }

    @Test
    fun `topic filtering supports azIssue and urpOnly queries`() {
        val azRes = app(Request(GET, "/api/clusters/prod-us-east-orders/topics?azIssue=true"))
        assertEquals(OK, azRes.status)
        assertTrue(azRes.bodyString().contains("inventory.reservations.v1"))

        val urpRes = app(Request(GET, "/api/clusters/prod-us-east-orders/topics?urpOnly=true"))
        assertEquals(OK, urpRes.status)
        assertTrue(urpRes.bodyString().contains("clickstream.raw.ingested"))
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
    fun `unknown cluster returns 404 and refresh returns 200`() {
        assertEquals(NOT_FOUND, app(Request(GET, "/api/clusters/does-not-exist")).status)
        assertEquals(OK, app(Request(POST, "/api/clusters/prod-us-east-orders/refresh")).status)
    }
}
