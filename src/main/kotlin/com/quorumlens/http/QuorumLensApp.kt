package com.quorumlens.http

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.KotlinModule
import com.quorumlens.analysis.ReassignmentPlanner
import com.quorumlens.http.QuorumLensJson.auto
import com.quorumlens.model.RecommendationCategory
import com.quorumlens.model.Severity
import com.quorumlens.model.TopicUsageStatus
import com.quorumlens.service.ClusterRegistry
import org.http4k.core.Body
import org.http4k.core.HttpHandler
import org.http4k.core.Method.GET
import org.http4k.core.Method.POST
import org.http4k.core.Request
import org.http4k.core.Response
import org.http4k.core.Status.Companion.BAD_REQUEST
import org.http4k.core.Status.Companion.NOT_FOUND
import org.http4k.core.Status.Companion.OK
import org.http4k.core.then
import org.http4k.core.with
import org.http4k.filter.CorsPolicy
import org.http4k.filter.ResponseFilters
import org.http4k.filter.ServerFilters
import org.http4k.format.ConfigurableJackson
import org.http4k.format.asConfigurable
import org.http4k.format.withStandardMappings
import org.http4k.routing.ResourceLoader
import org.http4k.routing.bind
import org.http4k.routing.path
import org.http4k.routing.routes
import org.http4k.routing.static
import org.slf4j.LoggerFactory
import java.time.Instant

object QuorumLensJson : ConfigurableJackson(
    KotlinModule.Builder().build()
        .asConfigurable()
        .withStandardMappings()
        .done()
        .registerModule(JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
)

data class ApiError(val error: String, val timestamp: Instant = Instant.now())
data class HealthResponse(
    val status: String,
    val mode: String,
    val readOnly: Boolean,
    val clusters: Int,
    val maxConcurrentInspections: Int,
    val persistence: String = "sqlite"
)
data class ReassignmentResponse(val clusterId: String, val type: String, val target: String, val fileName: String, val planJson: String)

/**
 * Pure http4k Server-as-a-Function router for QuorumLens.
 * Serves both the read-only SQLite-backed JSON API under /api/ and the static Web UI from classpath:/public.
 */
object QuorumLensApp {
    private val logger = LoggerFactory.getLogger(javaClass)

    private val anyJsonLens = Body.auto<Any>().toLens()

    fun create(registry: ClusterRegistry, modeLabel: String = "LIVE"): HttpHandler {
        val apiRoutes = routes(
            "/api/health" bind GET to {
                jsonOk(
                    HealthResponse(
                        status = "UP",
                        mode = modeLabel,
                        readOnly = true,
                        clusters = registry.listClusterIds().size,
                        maxConcurrentInspections = registry.maxConcurrentInspections()
                    )
                )
            },

            "/api/overview" bind GET to { req ->
                val refresh = req.query("refresh").equals("true", ignoreCase = true)
                val search = req.query("search")
                jsonOk(registry.getFleetOverview(forceRefresh = refresh, search = search))
            },

            "/api/refresh" bind POST to {
                jsonOk(registry.getFleetOverview(forceRefresh = true))
            },

            "/api/topics/search" bind GET to { req ->
                val q = req.query("q")?.trim().orEmpty()
                val limit = req.query("limit")?.toIntOrNull() ?: 50
                jsonOk(registry.searchTopicsAcrossClusters(q, limit))
            },

            "/api/clusters" bind GET to { req ->
                val refresh = req.query("refresh").equals("true", ignoreCase = true)
                val search = req.query("search")
                jsonOk(registry.getFleetOverview(forceRefresh = refresh, search = search).clusters)
            },

            "/api/clusters/{clusterId}" bind GET to { req ->
                val id = req.path("clusterId").orEmpty()
                val wait = req.query("wait").equals("true", ignoreCase = true)
                val snapshot = registry.getSnapshot(id, wait = wait)
                if (snapshot == null) notFound("Cluster '$id' not found") else jsonOk(snapshot)
            },

            "/api/clusters/{clusterId}/detail" bind GET to { req ->
                val id = req.path("clusterId").orEmpty()
                val hours = req.query("hours")?.toIntOrNull() ?: 168
                val wait = req.query("wait").equals("true", ignoreCase = true)
                val detail = registry.getClusterDetail(id, historyHours = hours, wait = wait)
                if (detail == null) notFound("Cluster '$id' not found") else jsonOk(detail)
            },

            "/api/clusters/{clusterId}/history" bind GET to { req ->
                val id = req.path("clusterId").orEmpty()
                val hours = req.query("hours")?.toIntOrNull() ?: 168
                val history = registry.getClusterHistory(id, hours)
                if (history == null) notFound("Cluster '$id' not found") else jsonOk(history)
            },

            "/api/clusters/{clusterId}/refresh" bind POST to { req ->
                val id = req.path("clusterId").orEmpty()
                val wait = req.query("wait").equals("true", ignoreCase = true)
                val detail = registry.getClusterDetail(id, forceRefresh = true, wait = wait)
                if (detail == null) notFound("Cluster '$id' not found") else jsonOk(detail)
            },

            "/api/clusters/{clusterId}/quorum" bind GET to { req ->
                val id = req.path("clusterId").orEmpty()
                val detail = registry.getClusterDetail(id)
                if (detail == null) notFound("Cluster '$id' not found") else jsonOk(detail.quorum)
            },

            "/api/clusters/{clusterId}/brokers" bind GET to { req ->
                val id = req.path("clusterId").orEmpty()
                val detail = registry.getClusterDetail(id)
                if (detail == null) notFound("Cluster '$id' not found") else jsonOk(
                    mapOf(
                        "diskStats" to detail.diskStats,
                        "brokers" to detail.brokers,
                        "brokerHistory" to detail.brokerHistory
                    )
                )
            },

            "/api/clusters/{clusterId}/topics" bind GET to { req ->
                val id = req.path("clusterId").orEmpty()
                val search = req.query("search")?.trim()
                val statusFilter = req.query("status")?.uppercase()?.let { s ->
                    runCatching { TopicUsageStatus.valueOf(s) }.getOrNull()
                }
                val urpOnly = req.query("urpOnly").equals("true", ignoreCase = true)
                val azIssueOnly = req.query("azIssue").equals("true", ignoreCase = true)
                val unusedOrStaleOnly = req.query("unusedOrStale").equals("true", ignoreCase = true)
                val wasteOnly = req.query("wasteOnly").equals("true", ignoreCase = true)
                val staleMinDays: Long? = when (req.query("stale")?.lowercase()) {
                    "30d" -> 30L
                    "6m", "180d" -> 180L
                    "1y", "365d" -> 365L
                    else -> null
                }
                val paginated = req.query("page") != null || req.query("pageSize") != null
                val page = req.query("page")?.toIntOrNull() ?: 1
                val pageSize = req.query("pageSize")?.toIntOrNull() ?: if (paginated) 100 else 500

                val result = registry.queryTopics(
                    clusterId = id,
                    search = search,
                    status = statusFilter,
                    urpOnly = urpOnly,
                    azIssueOnly = azIssueOnly,
                    unusedOrStaleOnly = unusedOrStaleOnly,
                    wasteOnly = wasteOnly,
                    staleMinDays = staleMinDays,
                    page = page,
                    pageSize = pageSize
                )
                if (result == null) {
                    notFound("Cluster '$id' not found")
                } else {
                    jsonOk(if (paginated) result else result.items)
                }
            },

            "/api/clusters/{clusterId}/topics/{topicName}" bind GET to { req ->
                val id = req.path("clusterId").orEmpty()
                val topicName = req.path("topicName").orEmpty()
                val topic = registry.getTopicDetail(id, topicName)
                if (topic == null) notFound("Topic '$topicName' not found in cluster '$id'") else jsonOk(topic)
            },

            "/api/clusters/{clusterId}/recommendations" bind GET to { req ->
                val id = req.path("clusterId").orEmpty()
                val categoryFilter = req.query("category")?.uppercase()?.let {
                    runCatching { RecommendationCategory.valueOf(it) }.getOrNull()
                }
                val severityFilter = req.query("severity")?.uppercase()?.let {
                    runCatching { Severity.valueOf(it) }.getOrNull()
                }
                val paginated = req.query("page") != null || req.query("pageSize") != null
                val page = req.query("page")?.toIntOrNull() ?: 1
                val pageSize = req.query("pageSize")?.toIntOrNull() ?: if (paginated) 50 else 500

                val result = registry.queryRecommendations(
                    clusterId = id,
                    category = categoryFilter,
                    severity = severityFilter,
                    page = page,
                    pageSize = pageSize
                )
                if (result == null) {
                    notFound("Cluster '$id' not found")
                } else {
                    jsonOk(if (paginated) result else result.items)
                }
            },

            "/api/clusters/{clusterId}/reassignment-plan" bind GET to { req ->
                handleReassignmentPlan(req, registry)
            },

            // Static Web UI served directly from src/main/resources/public
            "/" bind static(ResourceLoader.Classpath("public"))
        )

        return ServerFilters.CatchAll { ex ->
            logger.error("Unhandled HTTP error: ${ex.message}", ex)
            Response(org.http4k.core.Status.INTERNAL_SERVER_ERROR)
                .with(anyJsonLens of ApiError(ex.message ?: "Internal Server Error"))
        }
            .then(ServerFilters.Cors(CorsPolicy.UnsafeGlobalPermissive))
            .then(
                ResponseFilters.ReportHttpTransaction { tx ->
                    if (tx.request.uri.path.startsWith("/api/")) {
                        logger.info("${tx.request.method} ${tx.request.uri} -> ${tx.response.status.code} (${tx.duration.toMillis()}ms)")
                    }
                }
            )
            .then(apiRoutes)
    }

    private fun handleReassignmentPlan(req: Request, registry: ClusterRegistry): Response {
        val clusterId = req.path("clusterId").orEmpty()
        val type = req.query("type")?.lowercase() ?: return badRequest("Missing required query param 'type' (az-fix | disk-balance)")

        return when (type) {
            "az-fix" -> {
                val topicName = req.query("topic") ?: return badRequest("Missing query param 'topic'")
                val detail = registry.getClusterDetail(clusterId) ?: return notFound("Cluster '$clusterId' not found")
                val topic = registry.getTopicDetail(clusterId, topicName)
                    ?: return notFound("Topic '$topicName' not found in cluster '$clusterId'")
                val planJson = ReassignmentPlanner.planAzSpread(topic, detail.brokers)
                jsonOk(
                    ReassignmentResponse(
                        clusterId = clusterId,
                        type = "az-fix",
                        target = topicName,
                        fileName = "reassign-az-$topicName.json",
                        planJson = planJson
                    )
                )
            }
            "disk-balance" -> {
                val brokerId = req.query("brokerId")?.toIntOrNull()
                    ?: return badRequest("Missing or invalid query param 'brokerId'")
                val snapshot = registry.getSnapshot(clusterId) ?: return notFound("Cluster '$clusterId' not found")
                val broker = snapshot.brokers.find { it.id == brokerId }
                    ?: return notFound("Broker '$brokerId' not found in cluster '$clusterId'")
                val (planJson, _) = ReassignmentPlanner.planDiskRebalance(broker, snapshot.brokers, snapshot.topics)
                jsonOk(
                    ReassignmentResponse(
                        clusterId = clusterId,
                        type = "disk-balance",
                        target = "broker-$brokerId",
                        fileName = "rebalance-disk-broker-$brokerId.json",
                        planJson = planJson
                    )
                )
            }
            else -> badRequest("Unsupported plan type '$type'. Use 'az-fix' or 'disk-balance'.")
        }
    }

    private fun jsonOk(payload: Any): Response = Response(OK).with(anyJsonLens of payload)
    private fun notFound(message: String): Response = Response(NOT_FOUND).with(anyJsonLens of ApiError(message))
    private fun badRequest(message: String): Response = Response(BAD_REQUEST).with(anyJsonLens of ApiError(message))
}
