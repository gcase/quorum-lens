package com.quorumlens.kafka

import com.quorumlens.model.QuorumStatus
import com.quorumlens.model.ZooKeeperNodeStatus
import org.apache.kafka.common.Node
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.net.ServerSocket
import java.nio.charset.StandardCharsets

class ZooKeeperQuorumProberTest {

    @Test
    fun `parses zookeeper connect strings including chroot and default port`() {
        val parsed = ZooKeeperQuorumProber.parseConnectString("zk-1:2181, zk-2:2182, zk-3/kafka-prod")
        assertEquals(listOf("zk-1" to 2181, "zk-2" to 2182, "zk-3" to 2181), parsed)
    }

    @Test
    fun `parses standard ZooKeeper mntr output for leader and follower`() {
        val leaderMntr = """
            zk_version	3.8.4-1, built on 2024-02-12
            zk_avg_latency	1.2
            zk_server_state	leader
            zk_synced_followers	2
            zk_pending_syncs	0
            zk_zxid	0x10000004a
        """.trimIndent()

        val status = ZooKeeperQuorumProber.parseMntr("zk-1.internal", 2181, leaderMntr)
        assertEquals("LEADER", status.mode)
        assertTrue(status.healthy)
        assertEquals("0x10000004a", status.zxid)
        assertEquals(1L, status.avgLatencyMs)
        assertEquals(2, status.syncedFollowers)
        assertEquals(0L, status.pendingSyncs)
    }

    @Test
    fun `evaluates healthy, degraded, and no-quorum ZooKeeper ensembles`() {
        val controller = Node(1, "b-1.internal", 9092, "us-west-2a")
        val healthyEnsemble = listOf(
            ZooKeeperNodeStatus("zk-1", 2181, "LEADER", "0x1", 1L, 2, 0L, true),
            ZooKeeperNodeStatus("zk-2", 2181, "FOLLOWER", "0x1", 2L, null, null, true),
            ZooKeeperNodeStatus("zk-3", 2181, "FOLLOWER", "0x1", 2L, null, null, true)
        )
        val okState = ZooKeeperQuorumProber.evaluateEnsemble(controller, emptyList(), emptyList(), healthyEnsemble)
        assertEquals(QuorumStatus.HEALTHY, okState.status)
        assertEquals("ZOOKEEPER", okState.mode)

        // 1 node down out of 3 -> still has majority (2/3) -> DEGRADED
        val degradedEnsemble = listOf(
            ZooKeeperNodeStatus("zk-1", 2181, "LEADER", "0x1", 1L, 1, 0L, true),
            ZooKeeperNodeStatus("zk-2", 2181, "FOLLOWER", "0x1", 2L, null, null, true),
            ZooKeeperNodeStatus("zk-3", 2181, "UNREACHABLE", null, null, null, null, false, "timeout")
        )
        val degradedState = ZooKeeperQuorumProber.evaluateEnsemble(controller, emptyList(), emptyList(), degradedEnsemble)
        assertEquals(QuorumStatus.DEGRADED, degradedState.status)

        // 2 nodes down out of 3 -> lost majority -> NO_QUORUM
        val lostQuorumEnsemble = listOf(
            ZooKeeperNodeStatus("zk-1", 2181, "FOLLOWER", "0x1", 1L, null, null, true),
            ZooKeeperNodeStatus("zk-2", 2181, "UNREACHABLE", null, null, null, null, false, "timeout"),
            ZooKeeperNodeStatus("zk-3", 2181, "UNREACHABLE", null, null, null, null, false, "timeout")
        )
        val noQuorumState = ZooKeeperQuorumProber.evaluateEnsemble(controller, emptyList(), emptyList(), lostQuorumEnsemble)
        assertEquals(QuorumStatus.NO_QUORUM, noQuorumState.status)
    }

    @Test
    fun `falls back cleanly to ZOOKEEPER_LEGACY when zookeeperConnect is omitted`() {
        val controller = Node(1, "b-1.internal", 9092, "us-east-1a")
        val brokers = listOf(controller, Node(2, "b-2.internal", 9092, "us-east-1b"))

        val state = ZooKeeperQuorumProber.buildZooKeeperQuorumState(controller, brokers, zookeeperConnect = null)
        assertEquals(QuorumStatus.ZOOKEEPER_LEGACY, state.status)
        assertEquals("ZOOKEEPER", state.mode)
        assertEquals(1, state.leaderId)
        assertEquals(1, state.voters.size)
        assertEquals(1, state.observers.size)

        // If controller is missing, report NO_QUORUM even without zookeeperConnect
        val noController = ZooKeeperQuorumProber.buildZooKeeperQuorumState(null, brokers, zookeeperConnect = null)
        assertEquals(QuorumStatus.NO_QUORUM, noController.status)
    }

    @Test
    fun `probes a live TCP socket responding to ZooKeeper mntr command`() {
        ServerSocket(0).use { server ->
            val port = server.localPort
            val responder = Thread {
                server.accept().use { client ->
                    val cmd = ByteArray(4)
                    val read = client.getInputStream().read(cmd)
                    val response = if (read == 4 && String(cmd, StandardCharsets.US_ASCII) == "mntr") {
                        "zk_server_state\tleader\nzk_zxid\t0x99\nzk_avg_latency\t2\nzk_synced_followers\t2\nzk_pending_syncs\t0\n"
                    } else {
                        "imok"
                    }
                    client.getOutputStream().write(response.toByteArray(StandardCharsets.US_ASCII))
                    client.getOutputStream().flush()
                }
            }.apply { isDaemon = true; start() }

            val result = ZooKeeperQuorumProber.probeNode("127.0.0.1", port, timeoutMs = 2000)
            responder.join(2000)

            assertTrue(result.healthy)
            assertEquals("LEADER", result.mode)
            assertEquals("0x99", result.zxid)
            assertFalse(result.error != null)
        }
    }
}
