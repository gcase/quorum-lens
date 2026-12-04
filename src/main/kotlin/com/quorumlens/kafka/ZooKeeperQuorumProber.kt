package com.quorumlens.kafka

import com.quorumlens.model.QuorumNode
import com.quorumlens.model.QuorumState
import com.quorumlens.model.QuorumStatus
import com.quorumlens.model.ZooKeeperNodeStatus
import org.apache.kafka.common.Node
import java.io.BufferedReader
import java.io.InputStreamReader
import java.net.InetSocketAddress
import java.net.Socket
import java.nio.charset.StandardCharsets

/**
 * Zero-dependency, strictly read-only ZooKeeper ensemble prober for Kafka 3.9 ZooKeeper clusters.
 *
 * Queries each configured `host:port` using ZooKeeper's read-only 4-letter-word `mntr` command
 * (with fallback to `ruok`) over a short-timeout TCP socket. Never mutates ZooKeeper state.
 */
object ZooKeeperQuorumProber {

    private const val DEFAULT_ZK_PORT = 2181

    /**
     * Parses a standard ZooKeeper connection string (including optional `/chroot` suffix)
     * into host/port pairs, e.g. `"zk-1:2181,zk-2:2181,zk-3:2181/kafka"`.
     */
    fun parseConnectString(connectString: String): List<Pair<String, Int>> {
        val withoutChroot = connectString.substringBefore("/").trim()
        if (withoutChroot.isEmpty()) return emptyList()
        return withoutChroot.split(",")
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .map { entry ->
                val lastColon = entry.lastIndexOf(':')
                if (lastColon > 0 && lastColon < entry.length - 1) {
                    val host = entry.substring(0, lastColon).trim()
                    val port = entry.substring(lastColon + 1).trim().toIntOrNull() ?: DEFAULT_ZK_PORT
                    host to port
                } else {
                    entry to DEFAULT_ZK_PORT
                }
            }
    }

    /**
     * Probes all ZooKeeper ensemble endpoints and combines them with the active ZooKeeper-elected
     * Kafka controller broker to build a unified [QuorumState].
     */
    fun buildZooKeeperQuorumState(
        controller: Node?,
        allBrokers: List<Node>,
        zookeeperConnect: String?,
        timeoutMs: Int = 3000
    ): QuorumState {
        val controllerNode = controller?.let { c ->
            listOf(
                QuorumNode(
                    replicaId = c.id(),
                    role = "CONTROLLER",
                    rack = c.rack(),
                    logEndOffset = 0L,
                    lag = 0L,
                    lastFetchAgoMs = null,
                    lastCaughtUpAgoMs = null,
                    healthy = true
                )
            )
        }.orEmpty()

        val followerBrokers = allBrokers
            .filter { controller == null || it.id() != controller.id() }
            .map { b ->
                QuorumNode(
                    replicaId = b.id(),
                    role = "BROKER",
                    rack = b.rack(),
                    logEndOffset = 0L,
                    lag = 0L,
                    lastFetchAgoMs = null,
                    lastCaughtUpAgoMs = null,
                    healthy = true
                )
            }

        val endpoints = zookeeperConnect?.takeIf { it.isNotBlank() }?.let { parseConnectString(it) }.orEmpty()
        if (endpoints.isEmpty()) {
            val notes = mutableListOf(
                "Kafka 3.9 ZooKeeper mode (active broker controller: ${controller?.let { "Broker-${it.id()} (${it.host()})" } ?: "NONE"})."
            )
            if (controller == null) {
                notes += "No active ZooKeeper-elected Kafka controller reported by describeCluster()."
            } else {
                notes += "Configure optional 'zookeeperConnect' in clusters.yaml to enable live ZooKeeper ensemble quorum metrics."
            }
            return QuorumState(
                status = if (controller != null) QuorumStatus.ZOOKEEPER_LEGACY else QuorumStatus.NO_QUORUM,
                mode = "ZOOKEEPER",
                leaderId = controller?.id(),
                leaderEpoch = 0L,
                highWatermark = 0L,
                voters = controllerNode,
                observers = followerBrokers,
                maxVoterLag = 0L,
                notes = notes,
                zookeeperEnsemble = emptyList()
            )
        }

        val ensemble = endpoints.map { (host, port) -> probeNode(host, port, timeoutMs) }
        return evaluateEnsemble(controller, controllerNode, followerBrokers, ensemble)
    }

    internal fun evaluateEnsemble(
        controller: Node?,
        controllerNode: List<QuorumNode>,
        followerBrokers: List<QuorumNode>,
        ensemble: List<ZooKeeperNodeStatus>
    ): QuorumState {
        val healthyNodes = ensemble.count { it.healthy }
        val majority = (ensemble.size / 2) + 1
        val hasLeader = ensemble.any { it.healthy && (it.mode == "LEADER" || it.mode == "STANDALONE") }
        val maxPendingSyncs = ensemble.mapNotNull { it.pendingSyncs }.maxOrNull() ?: 0L
        val notes = mutableListOf<String>()

        val status = when {
            controller == null -> {
                notes += "No active ZooKeeper-elected Kafka controller reported."
                QuorumStatus.NO_QUORUM
            }
            healthyNodes < majority || !hasLeader -> {
                notes += "ZooKeeper ensemble lost quorum ($healthyNodes/${ensemble.size} healthy nodes; leader present=$hasLeader)."
                QuorumStatus.NO_QUORUM
            }
            healthyNodes < ensemble.size -> {
                val down = ensemble.filter { !it.healthy }.joinToString { "${it.host}:${it.port}" }
                notes += "ZooKeeper ensemble degraded ($healthyNodes/${ensemble.size} healthy). Unreachable/unhealthy: $down."
                QuorumStatus.DEGRADED
            }
            ensemble.size < 3 -> {
                notes += "ZooKeeper ensemble has only ${ensemble.size} node(s); 3+ nodes recommended for HA."
                QuorumStatus.DEGRADED
            }
            maxPendingSyncs > 10L -> {
                notes += "ZooKeeper leader reports $maxPendingSyncs pending follower syncs."
                QuorumStatus.DEGRADED
            }
            else -> {
                notes += "Kafka 3.9 ZooKeeper mode — ensemble quorum healthy ($healthyNodes/${ensemble.size} nodes, controller: Broker-${controller.id()})."
                QuorumStatus.HEALTHY
            }
        }

        return QuorumState(
            status = status,
            mode = "ZOOKEEPER",
            leaderId = controller?.id(),
            leaderEpoch = 0L,
            highWatermark = 0L,
            voters = controllerNode,
            observers = followerBrokers,
            maxVoterLag = maxPendingSyncs,
            notes = notes,
            zookeeperEnsemble = ensemble
        )
    }

    fun probeNode(host: String, port: Int, timeoutMs: Int = 3000): ZooKeeperNodeStatus {
        val mntrOutput = runFourLetterCommand(host, port, "mntr", timeoutMs)
        if (mntrOutput != null && mntrOutput.contains("zk_server_state")) {
            return parseMntr(host, port, mntrOutput)
        }

        // Fallback to `ruok` when `mntr` isn't whitelisted in ZooKeeper's 4lw.commands.whitelist
        val ruokOutput = runFourLetterCommand(host, port, "ruok", timeoutMs)
        if (ruokOutput != null && ruokOutput.trim().equals("imok", ignoreCase = true)) {
            return ZooKeeperNodeStatus(
                host = host,
                port = port,
                mode = "ONLINE",
                healthy = true,
                error = "4lw 'mntr' not whitelisted; verified via 'ruok' (imok)"
            )
        }

        val reason = when {
            mntrOutput != null && mntrOutput.contains("not executed because it is not in the whitelist", ignoreCase = true) ->
                "4lw commands disabled (add 'mntr,ruok' to 4lw.commands.whitelist)"
            mntrOutput == null && ruokOutput == null ->
                "Connection failed or timed out"
            else ->
                mntrOutput?.lines()?.firstOrNull()?.take(120) ?: "Unrecognized ZooKeeper response"
        }

        return ZooKeeperNodeStatus(
            host = host,
            port = port,
            mode = "UNREACHABLE",
            healthy = false,
            error = reason
        )
    }

    internal fun parseMntr(host: String, port: Int, output: String): ZooKeeperNodeStatus {
        val kv = output.lineSequence()
            .mapNotNull { line ->
                val parts = line.split('\t', limit = 2)
                if (parts.size == 2) parts[0].trim() to parts[1].trim() else null
            }
            .toMap()

        val rawState = kv["zk_server_state"]?.uppercase() ?: "UNKNOWN"
        val healthy = rawState in setOf("LEADER", "FOLLOWER", "OBSERVER", "STANDALONE")
        val avgLatency = kv["zk_avg_latency"]?.toDoubleOrNull()?.toLong()
        val syncedFollowers = kv["zk_synced_followers"]?.toIntOrNull()
        val pendingSyncs = kv["zk_pending_syncs"]?.toLongOrNull()
        val zxid = kv["zk_zxid"]

        return ZooKeeperNodeStatus(
            host = host,
            port = port,
            mode = rawState,
            zxid = zxid,
            avgLatencyMs = avgLatency,
            syncedFollowers = syncedFollowers,
            pendingSyncs = pendingSyncs,
            healthy = healthy,
            error = if (!healthy) "Unexpected server state: $rawState" else null
        )
    }

    private fun runFourLetterCommand(host: String, port: Int, command: String, timeoutMs: Int): String? {
        return try {
            Socket().use { socket ->
                socket.connect(InetSocketAddress(host, port), timeoutMs)
                socket.soTimeout = timeoutMs
                socket.getOutputStream().write(command.toByteArray(StandardCharsets.US_ASCII))
                socket.getOutputStream().flush()
                BufferedReader(InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII)).use { reader ->
                    reader.readText()
                }
            }
        } catch (_: Exception) {
            null
        }
    }
}
