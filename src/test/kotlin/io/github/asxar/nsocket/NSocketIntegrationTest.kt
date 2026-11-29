package io.github.asxar.nsocket

import io.github.asxar.nsocket.Closed
import io.github.asxar.nsocket.client.ConnectOptions
import io.github.asxar.nsocket.client.NClient
import io.github.asxar.nsocket.client.NMessage
import io.github.asxar.nsocket.client.ReconnectPolicy
import io.github.asxar.nsocket.server.NConnection
import io.github.asxar.nsocket.server.NServer
import io.github.asxar.nsocket.internal.withBytes
import java.net.ServerSocket
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.Base64
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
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

    @Test
    fun serverAndClientExchangePingAndAutomaticPong() {
        val port = ServerSocket(0).use { it.localPort }
        val server = NServer("127.0.0.1:$port")
        val client = NClient()
        val accepted = CompletableFuture<NConnection>()
        val serverReceivedPong = CountDownLatch(1)
        val clientReceivedPong = CountDownLatch(1)
        val serverSawPing = CountDownLatch(1)
        val clientSawPing = CountDownLatch(1)
        val clientPingPayload = AtomicReference<ByteArray?>()
        val serverPongPayload = AtomicReference<ByteArray?>()
        val serverPingPayload = AtomicReference<ByteArray?>()
        val clientPongPayload = AtomicReference<ByteArray?>()
        var connection: NConnection? = null

        server.on<Connect> { accepted.complete(checkNotNull(it.connection)) }
        client.on<Receive> { event ->
            when (event.message) {
                is NMessage.Ping -> {
                    clientPingPayload.set(event.message.payload)
                    clientSawPing.countDown()
                }
                is NMessage.Pong -> {
                    clientPongPayload.set(event.message.payload)
                    clientReceivedPong.countDown()
                }
                else -> Unit
            }
        }

        try {
            server.start()
            client.connect("ws://127.0.0.1:$port")
            connection = accepted.get(5, TimeUnit.SECONDS)
            connection.on<Receive> { event ->
                when (event.message) {
                    is NMessage.Ping -> {
                        serverPingPayload.set(event.message.payload)
                        serverSawPing.countDown()
                    }
                    is NMessage.Pong -> {
                        serverPongPayload.set(event.message.payload)
                        serverReceivedPong.countDown()
                    }
                    else -> Unit
                }
            }

            val serverPing = "server-ping".toByteArray()
            connection.ping(serverPing)
            assertTrue(clientSawPing.await(5, TimeUnit.SECONDS))
            assertTrue(serverReceivedPong.await(5, TimeUnit.SECONDS))
            assertContentEquals(serverPing, clientPingPayload.get())
            assertContentEquals(serverPing, serverPongPayload.get())

            val clientPing = "client-ping".toByteArray()
            client.ping(clientPing)
            assertTrue(serverSawPing.await(5, TimeUnit.SECONDS))
            assertTrue(clientReceivedPong.await(5, TimeUnit.SECONDS))
            assertContentEquals(clientPing, serverPingPayload.get())
            assertContentEquals(clientPing, clientPongPayload.get())
        } finally {
            connection?.close()
            client.close()
            server.close()
        }
    }

    @Test
    fun eventBasedClientReconnectsAfterServerRestart() {
        val port = ServerSocket(0).use { it.localPort }
        var server = NServer("127.0.0.1:$port")
        val client = NClient()
        val acceptedConnections = LinkedBlockingQueue<NConnection>()
        val connectedTwice = CountDownLatch(2)
        val disconnected = CountDownLatch(1)
        val chatReceived = CountDownLatch(1)
        val receivedMessage = AtomicReference<NMessage>()
        val connections = mutableListOf<NConnection>()

        server.on<Connect> { acceptedConnections.put(checkNotNull(it.connection)) }
        client.on<Connect> { connectedTwice.countDown() }
        client.on<Disconnect> { disconnected.countDown() }
        client.on<Receive> { event ->
            receivedMessage.set(event.message)
            chatReceived.countDown()
        }

        try {
            server.start()
            client.connect(
                "ws://127.0.0.1:$port",
                ReconnectPolicy(maxAttempts = 5, initialDelayMillis = 50, maxDelayMillis = 100),
            )
            connections += acceptedConnections.poll(5, TimeUnit.SECONDS)
                ?: error("initial client connection was not accepted")

            server.stop()
            connections.first().close(4001, "server shutdown")
            assertTrue(disconnected.await(5, TimeUnit.SECONDS), "client did not detect server shutdown")
            server.close()
            server = NServer("127.0.0.1:$port")
            server.on<Connect> { acceptedConnections.put(checkNotNull(it.connection)) }
            server.start()

            connections += acceptedConnections.poll(5, TimeUnit.SECONDS)
                ?: error("client did not reconnect")
            assertTrue(connectedTwice.await(5, TimeUnit.SECONDS), "reconnect event was not emitted")
            connections.last().sendText("reconnected")
            assertTrue(chatReceived.await(5, TimeUnit.SECONDS))
            assertEquals(NMessage.Text("reconnected"), receivedMessage.get())
        } finally {
            connections.forEach { runCatching { it.close() } }
            client.close()
            server.close()
        }
    }

    @Test
    fun clientSendsHeadersAndNegotiatesSubprotocol() {
        val serverSocket = ServerSocket(0)
        val executor = Executors.newSingleThreadExecutor()
        val receivedHeaders = CompletableFuture<Map<String, String>>()
        val keepSocketOpen = CountDownLatch(1)
        val client = NClient()

        val server = executor.submit {
            serverSocket.accept().use { socket ->
                val reader = socket.getInputStream().bufferedReader(StandardCharsets.ISO_8859_1)
                checkNotNull(reader.readLine())
                val headers = linkedMapOf<String, String>()
                while (true) {
                    val line = checkNotNull(reader.readLine())
                    if (line.isEmpty()) break
                    val separator = line.indexOf(':')
                    if (separator > 0) {
                        headers[line.substring(0, separator).lowercase()] =
                            line.substring(separator + 1).trim()
                    }
                }
                receivedHeaders.complete(headers)
                val key = checkNotNull(headers["sec-websocket-key"])
                val accept = Base64.getEncoder().encodeToString(
                    MessageDigest.getInstance("SHA-1")
                        .digest("${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11".toByteArray(StandardCharsets.ISO_8859_1)),
                )
                socket.getOutputStream().write(
                    (
                        "HTTP/1.1 101 Switching Protocols\r\n" +
                            "Upgrade: websocket\r\n" +
                            "Connection: Upgrade\r\n" +
                            "Sec-WebSocket-Accept: $accept\r\n" +
                            "Sec-WebSocket-Protocol: chat.v1\r\n\r\n"
                        ).toByteArray(StandardCharsets.ISO_8859_1),
                )
                socket.getOutputStream().flush()
                keepSocketOpen.await(5, TimeUnit.SECONDS)
            }
        }

        try {
            client.connect(
                "ws://127.0.0.1:${serverSocket.localPort}/chat",
                ConnectOptions(
                    headers = mapOf("Authorization" to "Bearer test-token"),
                    subprotocols = listOf("chat.v2", "chat.v1"),
                ),
            )

            val request = receivedHeaders.get(5, TimeUnit.SECONDS)
            assertEquals("Bearer test-token", request["authorization"])
            assertEquals("chat.v2, chat.v1", request["sec-websocket-protocol"])
            assertEquals("chat.v1", client.subprotocol)
        } finally {
            client.close()
            keepSocketOpen.countDown()
            serverSocket.close()
            server.get(5, TimeUnit.SECONDS)
            executor.shutdownNow()
        }
    }

    @Test
    fun serverNegotiatesConfiguredSubprotocol() {
        val port = ServerSocket(0).use { it.localPort }
        val server = NServer("127.0.0.1:$port", subprotocol = "chat.v1")
        val client = NClient()
        val accepted = CompletableFuture<NConnection>()
        var connection: NConnection? = null
        server.on<Connect> { accepted.complete(checkNotNull(it.connection)) }

        try {
            server.start()
            client.connect(
                "ws://127.0.0.1:$port",
                ConnectOptions(subprotocols = listOf("chat.v2", "chat.v1")),
            )
            connection = accepted.get(5, TimeUnit.SECONDS)
            assertEquals("chat.v1", client.subprotocol)
            assertEquals("chat.v1", connection.subprotocol)
        } finally {
            connection?.close()
            client.close()
            server.close()
        }
    }

    @Test
    fun clientAndServerCloseEventsCarryCodeAndReason() {
        val port = ServerSocket(0).use { it.localPort }
        val server = NServer("127.0.0.1:$port")
        val acceptedConnections = LinkedBlockingQueue<NConnection>()
        server.on<Connect> { acceptedConnections.put(checkNotNull(it.connection)) }
        server.start()

        val clientClosed = CompletableFuture<Closed>()
        val firstClient = NClient()
        firstClient.on<Closed> { clientClosed.complete(it) }
        firstClient.connect("ws://127.0.0.1:$port")
        val firstConnection = checkNotNull(acceptedConnections.poll(5, TimeUnit.SECONDS))
        val peerClosed = CompletableFuture<Closed>()
        firstConnection.on<Closed> { peerClosed.complete(it) }

        val clientReason = "client shutdown"
        firstClient.disconnect(4001, clientReason)
        assertEquals(Closed(4001, clientReason), clientClosed.get(5, TimeUnit.SECONDS))
        assertEquals(Closed(4001, clientReason), peerClosed.get(5, TimeUnit.SECONDS))

        val secondClient = NClient()
        val secondClientClosed = CompletableFuture<Closed>()
        secondClient.on<Closed> { secondClientClosed.complete(it) }
        secondClient.connect("ws://127.0.0.1:$port")
        val secondConnection = checkNotNull(acceptedConnections.poll(5, TimeUnit.SECONDS))
        try {
            val serverReason = "maintenance"
            secondConnection.close(4002, serverReason)
            assertEquals(Closed(4002, serverReason), secondClientClosed.get(5, TimeUnit.SECONDS))
        } finally {
            firstClient.close()
            secondClient.close()
            firstConnection.close()
            server.close()
        }
    }
}
