package io.github.asxar.nsocket.server

import io.github.asxar.nsocket.NativeNSocket
import io.github.asxar.nsocket.Disconnect
import io.github.asxar.nsocket.Failure
import io.github.asxar.nsocket.NSocketEvent
import io.github.asxar.nsocket.Receive
import io.github.asxar.nsocket.client.NMessage
import io.github.asxar.nsocket.internal.checkStatus
import io.github.asxar.nsocket.internal.EventDispatcher
import io.github.asxar.nsocket.internal.EventSubscription
import io.github.asxar.nsocket.internal.receiveMessage
import io.github.asxar.nsocket.internal.withBytes
import io.github.asxar.nsocket.internal.withUtf8
import java.util.concurrent.atomic.AtomicBoolean

/** A server-side WebSocket connection. */
class NConnection internal constructor(@Volatile private var handle: Long) : AutoCloseable {
    private val events = EventDispatcher()
    private val receivePumpRunning = AtomicBoolean(false)
    private val disconnectEmitted = AtomicBoolean(false)

    inline fun <reified E : NSocketEvent> on(noinline listener: (E) -> Unit): EventSubscription =
        registerEvent(E::class.java, listener)

    @PublishedApi
    internal fun <E : NSocketEvent> registerEvent(
        type: Class<E>,
        listener: (E) -> Unit,
    ): EventSubscription {
        val subscription = events.on(type, listener)
        if (type == Receive::class.java) startReceivePump()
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

    fun receive(): NMessage? {
        check(!events.has(Receive::class.java)) { "Use Receive events or receive(), not both" }
        return withHandle { receiveMessage(it, client = false) }
    }

    @Synchronized
    override fun close() {
        val id = handle
        if (id == 0L) return
        handle = 0L
        receivePumpRunning.set(false)
        try {
            checkStatus(NativeNSocket.nsocket_connection_close(id), "close connection")
        } finally {
            checkStatus(NativeNSocket.nsocket_connection_destroy(id), "destroy connection")
            emitDisconnect()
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
                        emitDisconnect()
                        break
                    }
                    events.emit(Receive(message))
                } catch (cause: Throwable) {
                    if (receivePumpRunning.get()) events.emit(Failure(cause))
                    emitDisconnect()
                    break
                }
            }
            receivePumpRunning.set(false)
        }, "nsocket-connection-receive").apply {
            isDaemon = true
            start()
        }
    }

    private fun emitDisconnect() {
        if (disconnectEmitted.compareAndSet(false, true)) events.emit(Disconnect)
    }
}
