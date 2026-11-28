package io.github.asxar.nsocket

import io.github.asxar.nsocket.client.NClient
import io.github.asxar.nsocket.client.NMessage
import io.github.asxar.nsocket.server.NConnection
import io.github.asxar.nsocket.server.NServer
import java.net.ServerSocket
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** A small chat relay built with NSocket's generic Connect/Receive events. */
class WebSocketChatTest {
    @Test
    fun clientMessageIsBroadcastBackAsChatMessage() {
        val port = ServerSocket(0).use { it.localPort }
        val server = NServer("127.0.0.1:$port")

        val client = NClient()
        
        val accepted = CompletableFuture<NConnection>()
        val chatReceived = CountDownLatch(1)
        val receivedMessage = AtomicReference<NMessage.Text>()
        var connection: NConnection? = null

        server.on<Connect> { event ->
            val peer = checkNotNull(event.connection)
            accepted.complete(peer)
            peer.on<Receive> { event ->
                val text = (event.message as? NMessage.Text)?.value ?: return@on
                peer.sendText("alice: $text")
            }
        }
        client.on<Receive> { event ->
            (event.message as? NMessage.Text)?.let(receivedMessage::set)
            println(event.message.toString())
            chatReceived.countDown()
        }

        try {
            server.start()
            client.connect("ws://127.0.0.1:$port")
            connection = accepted.get(5, TimeUnit.SECONDS)

            client.sendText("hello, chat!")
            assertTrue(chatReceived.await(5, TimeUnit.SECONDS), "chat reply was not received")
            assertEquals(NMessage.Text("alice: hello, chat!"), receivedMessage.get())
        } finally {
            connection?.close()
            client.close()
            server.close()
        }
    }
}
