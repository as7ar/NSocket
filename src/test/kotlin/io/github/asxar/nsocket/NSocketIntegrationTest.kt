package io.github.asxar.nsocket

import io.github.asxar.nsocket.client.NClient
import io.github.asxar.nsocket.client.NMessage
import io.github.asxar.nsocket.server.NConnection
import io.github.asxar.nsocket.server.NServer
import io.github.asxar.nsocket.internal.withBytes
import java.net.ServerSocket
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import java.lang.foreign.ValueLayout

class NSocketIntegrationTest {
    @Test
    fun initializesTheNativeLibrary() {
        NSocket.initialize()

        assertEquals(1, NSocket.abiVersion)
    }

    @Test
    fun clientAndServerExchangeTextAndBinaryMessages() {
        val port = ServerSocket(0).use { it.localPort }
        val server = NServer("127.0.0.1:$port")
        val client = NClient()
        val executor = Executors.newSingleThreadExecutor()
        var connection: NConnection? = null

        try {
            server.start()
            val accepted = executor.submit<NConnection> { server.accept() }
            client.connect("ws://127.0.0.1:$port")
            connection = accepted.get(10, TimeUnit.SECONDS)

            client.sendText("hello from Kotlin")
            assertEquals(NMessage.Text("hello from Kotlin"), connection.receive())

            val binary = byteArrayOf(0, 1, 2, -1)
            withBytes(binary) { memory, _ ->
                assertContentEquals(binary, memory.toArray(ValueLayout.JAVA_BYTE))
            }
            client.sendBinary(binary)
            val received = assertIs<NMessage.Binary>(connection.receive())
            assertContentEquals(binary, received.value)

            connection.sendText("reply")
            assertEquals(NMessage.Text("reply"), client.receive())

            val binaryReply = byteArrayOf(9, 8, 7)
            connection.sendBinary(binaryReply)
            val receivedReply = assertIs<NMessage.Binary>(client.receive())
            assertContentEquals(binaryReply, receivedReply.value)
        } finally {
            connection?.close()
            client.close()
            server.close()
            executor.shutdownNow()
        }
    }

    @Test
    fun genericListenersReceiveConnectAndReceiveEvents() {
        val port = ServerSocket(0).use { it.localPort }
        val server = NServer("127.0.0.1:$port")
        val client = NClient()
        val accepted = CompletableFuture<NConnection>()
        val clientConnected = CountDownLatch(1)
        val clientReceived = CountDownLatch(1)
        val serverReceived = CountDownLatch(1)
        val received = CopyOnWriteArrayList<NMessage>()
        var connection: NConnection? = null

        server.on<Connect> { event -> accepted.complete(checkNotNull(event.connection)) }
        client.on<Connect> { clientConnected.countDown() }
        client.on<Receive> {
            received += it.message
            clientReceived.countDown()
        }

        try {
            server.start()
            client.connect("ws://127.0.0.1:$port")
            assertTrue(clientConnected.await(5, TimeUnit.SECONDS))
            connection = accepted.get(5, TimeUnit.SECONDS)
            connection.on<Receive> { serverReceived.countDown() }

            connection.sendText("event to client")
            assertTrue(clientReceived.await(5, TimeUnit.SECONDS))
            assertEquals(NMessage.Text("event to client"), received.single())

            client.sendText("event to server")
            assertTrue(serverReceived.await(5, TimeUnit.SECONDS))
        } finally {
            connection?.close()
            client.close()
            server.close()
        }
    }
}
