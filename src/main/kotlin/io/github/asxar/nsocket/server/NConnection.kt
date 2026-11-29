package io.github.asxar.nsocket.server

import io.github.asxar.nsocket.NativeNSocket
import io.github.asxar.nsocket.Disconnect
import io.github.asxar.nsocket.Closed
import io.github.asxar.nsocket.Failure
import io.github.asxar.nsocket.NSocketEvent
import io.github.asxar.nsocket.Receive
import io.github.asxar.nsocket.client.NMessage
import io.github.asxar.nsocket.internal.checkStatus
import io.github.asxar.nsocket.internal.EventDispatcher
import io.github.asxar.nsocket.internal.EventSubscription
import io.github.asxar.nsocket.internal.receiveMessage
import io.github.asxar.nsocket.internal.readNativeUtf8
import io.github.asxar.nsocket.internal.withBytes
import io.github.asxar.nsocket.internal.withUtf8
import io.github.asxar.nsocket.internal.validateCloseFrame
import java.util.concurrent.atomic.AtomicBoolean

/** A server-side WebSocket connection. */
class NConnection internal constructor(@Volatile private var handle: Long) : AutoCloseable {
    private val events = EventDispatcher()
    private val receivePumpRunning = AtomicBoolean(false)
    private val disconnectEmitted = AtomicBoolean(false)

    /** The subprotocol selected by the server for this connection, if any. */
    val subprotocol: String?
        get() = withHandle { id ->
            readNativeUtf8 { data, length ->
                NativeNSocket.nsocket_connection_get_subprotocol(id, data, length)
            }
        }

    inline fun <reified E : NSocketEvent> on(noinline listener: (E) -> Unit): EventSubscription =
        registerEvent(E::class.java, listener)

    @PublishedApi
    internal fun <E : NSocketEvent> registerEvent(
        type: Class<E>,
        listener: (E) -> Unit,
    ): EventSubscription {
        val subscription = events.on(type, listener)
        if (type in setOf(Receive::class.java, Closed::class.java, Disconnect::class.java, Failure::class.java)) {
            startReceivePump()
        }
        return subscription
    }

    @Synchronized
    fun sendText(text: String) = withHandle { id ->
        withUtf8(text) { memory, size ->
            checkStatus(NativeNSocket.nsocket_connection_send_text(id, memory, size), "send text")
        }
    }

    @Synchronized
    fun sendBinary(bytes: ByteArray) = withHandle { id ->
        withBytes(bytes) { memory, size ->
            checkStatus(NativeNSocket.nsocket_connection_send_binary(id, memory, size), "send binary data")
        }
    }

    /** Sends a WebSocket ping. The peer's pong is delivered as [NMessage.Pong]. */
    @Synchronized
    fun ping(payload: ByteArray = byteArrayOf()) = withHandle { id ->
        withBytes(payload) { memory, size ->
            checkStatus(NativeNSocket.nsocket_connection_send_ping(id, memory, size), "send ping")
        }
    }

    fun receive(): NMessage? {
        check(!hasReceiveInterest()) { "Use event listeners or receive(), not both" }
        return withHandle { receiveMessage(it, client = false) }
    }

    @Synchronized
    override fun close() = close(1000, "")

    @Synchronized
    fun close(code: Int, reason: String) {
        validateCloseFrame(code, reason)
        val id = handle
        if (id == 0L) return
        handle = 0L
        receivePumpRunning.set(false)
        val notifyClosed = disconnectEmitted.compareAndSet(false, true)
        try {
            withUtf8(reason) { memory, size ->
                checkStatus(
                    NativeNSocket.nsocket_connection_close_with_reason(id, code, memory, size),
                    "close connection",
                )
            }
        } finally {
            checkStatus(NativeNSocket.nsocket_connection_destroy(id), "destroy connection")
            if (notifyClosed) emitCloseEvents(Closed(code, reason))
        }
    }

    private inline fun <T> withHandle(block: (Long) -> T): T {
        check(handle != 0L) { "Connection is closed" }
        return block(handle)
    }

    private fun startReceivePump() {
        if (handle == 0L || !receivePumpRunning.compareAndSet(false, true)) return
        Thread({
            while (receivePumpRunning.get()) {
                try {
                    val message = withHandle { receiveMessage(it, client = false) }
                    if (message == null) {
                        emitDisconnected(Closed(null, ""))
                        break
                    }
                    if (message is NMessage.Close) {
                        emitDisconnected(Closed(message.code, message.reason))
                        break
                    }
                    events.emit(Receive(message))
                } catch (cause: Throwable) {
                    if (receivePumpRunning.get()) events.emit(Failure(cause))
                    emitDisconnected(Closed(null, cause.message.orEmpty()))
                    break
                }
            }
            receivePumpRunning.set(false)
        }, "nsocket-connection-receive").apply {
            isDaemon = true
            start()
        }
    }

    private fun emitDisconnected(close: Closed) {
        if (disconnectEmitted.compareAndSet(false, true)) {
            emitCloseEvents(close)
        }
    }

    private fun emitCloseEvents(close: Closed) {
        events.emit(close)
        events.emit(Disconnect)
    }

    private fun hasReceiveInterest(): Boolean =
        events.has(Receive::class.java) || events.has(Closed::class.java) ||
            events.has(Disconnect::class.java) || events.has(Failure::class.java)
}
