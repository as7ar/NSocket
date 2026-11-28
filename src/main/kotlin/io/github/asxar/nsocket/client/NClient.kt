package io.github.asxar.nsocket.client

import io.github.asxar.nsocket.NativeNSocket
import io.github.asxar.nsocket.Connect
import io.github.asxar.nsocket.Disconnect
import io.github.asxar.nsocket.Failure
import io.github.asxar.nsocket.NSocketEvent
import io.github.asxar.nsocket.Receive
import io.github.asxar.nsocket.internal.EventDispatcher
import io.github.asxar.nsocket.internal.EventSubscription
import io.github.asxar.nsocket.internal.checkStatus
import io.github.asxar.nsocket.internal.receiveMessage
import io.github.asxar.nsocket.internal.withBytes
import io.github.asxar.nsocket.internal.withUtf8
import java.lang.foreign.Arena
import java.lang.foreign.ValueLayout
import java.util.concurrent.atomic.AtomicBoolean

/** Synchronous Kotlin wrapper around a native WebSocket client. */
class NClient : AutoCloseable {
    @Volatile
    private var handle: Long
    private val events = EventDispatcher()
    private val connected = AtomicBoolean(false)
    private val receivePumpRunning = AtomicBoolean(false)
    private val disconnectEmitted = AtomicBoolean(true)

    init {
        checkStatus(NativeNSocket.nsocket_init(), "initialize runtime")
        Arena.ofConfined().use { arena ->
            val out = arena.allocate(ValueLayout.JAVA_LONG)
            checkStatus(NativeNSocket.nsocket_client_create(out), "create client")
            handle = out.get(ValueLayout.JAVA_LONG, 0)
        }
    }

    inline fun <reified E : NSocketEvent> on(noinline listener: (E) -> Unit): EventSubscription {
        return registerEvent(E::class.java, listener)
    }

    @PublishedApi
    internal fun <E : NSocketEvent> registerEvent(
        type: Class<E>,
        listener: (E) -> Unit,
    ): EventSubscription {
        val subscription = events.on(type, listener)
        if (type == Receive::class.java && connected.get()) startReceivePump()
        return subscription
    }

    @Synchronized
    fun connect(url: String) = withHandle { id ->
        withUtf8(url) { memory, size ->
            checkStatus(NativeNSocket.nsocket_client_connect(id, memory, size), "connect client")
        }
        connected.set(true)
        disconnectEmitted.set(false)
        events.emit(Connect(url = url))
        startReceivePump()
    }

    @Synchronized
    fun sendText(text: String) = withHandle { id ->
        withUtf8(text) { memory, size ->
            checkStatus(NativeNSocket.nsocket_client_send_text(id, memory, size), "send text")
        }
    }

    @Synchronized
    fun sendBinary(bytes: ByteArray) = withHandle { id ->
        withBytes(bytes) { memory, size ->
            checkStatus(NativeNSocket.nsocket_client_send_binary(id, memory, size), "send binary data")
        }
    }

    /** Blocks until a message arrives or the peer closes the connection. */
    fun receive(): NMessage? {
        check(!events.has(Receive::class.java)) { "Use Receive events or receive(), not both" }
        return withHandle { receiveMessage(it, client = true) }
    }

    @Synchronized
    fun disconnect() = withHandle { id ->
        connected.set(false)
        receivePumpRunning.set(false)
        checkStatus(NativeNSocket.nsocket_client_disconnect(id), "disconnect client")
        emitDisconnect()
    }

    @Synchronized
    override fun close() {
        val id = handle
        if (id == 0L) return
        handle = 0L
        connected.set(false)
        receivePumpRunning.set(false)
        try {
            checkStatus(NativeNSocket.nsocket_client_disconnect(id), "disconnect client")
        } finally {
            checkStatus(NativeNSocket.nsocket_client_destroy(id), "destroy client")
            emitDisconnect()
        }
    }

    private inline fun <T> withHandle(block: (Long) -> T): T {
        check(handle != 0L) { "Client is closed" }
        return block(handle)
    }

    private fun startReceivePump() {
        if (!connected.get() || !events.has(Receive::class.java) ||
            !receivePumpRunning.compareAndSet(false, true)
        ) return

        Thread({
            while (receivePumpRunning.get() && connected.get()) {
                try {
                    val message = withHandle { receiveMessage(it, client = true) }
                    if (message == null) {
                        connected.set(false)
                        emitDisconnect()
                        break
                    }
                    events.emit(Receive(message))
                } catch (cause: Throwable) {
                    if (receivePumpRunning.get()) events.emit(Failure(cause))
                    connected.set(false)
                    emitDisconnect()
                    break
                }
            }
            receivePumpRunning.set(false)
        }, "nsocket-client-receive").apply {
            isDaemon = true
            start()
        }
    }

    private fun emitDisconnect() {
        if (disconnectEmitted.compareAndSet(false, true)) events.emit(Disconnect)
    }
}

