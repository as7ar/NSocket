package io.github.asxar.nsocket.client

import io.github.asxar.nsocket.NativeNSocket
import io.github.asxar.nsocket.Connect
import io.github.asxar.nsocket.Closed
import io.github.asxar.nsocket.Disconnect
import io.github.asxar.nsocket.Failure
import io.github.asxar.nsocket.NSocketEvent
import io.github.asxar.nsocket.Receive
import io.github.asxar.nsocket.internal.EventDispatcher
import io.github.asxar.nsocket.internal.EventSubscription
import io.github.asxar.nsocket.internal.checkStatus
import io.github.asxar.nsocket.internal.receiveMessage
import io.github.asxar.nsocket.internal.readNativeUtf8
import io.github.asxar.nsocket.internal.withBytes
import io.github.asxar.nsocket.internal.withUtf8
import io.github.asxar.nsocket.internal.validateCloseFrame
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
    private val reconnecting = AtomicBoolean(false)
    @Volatile private var reconnectPolicy: ReconnectPolicy? = null
    @Volatile private var reconnectUrl: String? = null
    @Volatile private var reconnectThread: Thread? = null
    @Volatile private var reconnectOptions = ConnectOptions()
    @Volatile private var selectedSubprotocol: String? = null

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
        if (type in setOf(Receive::class.java, Closed::class.java, Disconnect::class.java, Failure::class.java) &&
            connected.get()
        ) startReceivePump()
        return subscription
    }

    /**
     * Connects to [url]. Automatic retries after a disconnect are enabled when [reconnectPolicy]
     * is provided; in that mode, register a [Receive] listener before connecting.
     */
    @Synchronized
    fun connect(url: String, reconnectPolicy: ReconnectPolicy? = null) = withHandle { id ->
        connect(url, ConnectOptions(), reconnectPolicy)
    }

    @Synchronized
    fun connect(
        url: String,
        options: ConnectOptions,
        reconnectPolicy: ReconnectPolicy? = null,
    ) = withHandle { id ->
        check(reconnectPolicy == null || events.has(Receive::class.java)) {
            "Auto reconnect requires a Receive event listener; synchronous receive() cannot monitor disconnects"
        }
        val stableOptions = options.snapshot()
        selectedSubprotocol = connectNative(id, url, stableOptions)
        this.reconnectUrl = url
        this.reconnectOptions = stableOptions
        this.reconnectPolicy = reconnectPolicy
        connected.set(true)
        disconnectEmitted.set(false)
        events.emit(Connect(url = url))
        startReceivePump()
    }

    /** The subprotocol selected by the server during the latest successful connection. */
    val subprotocol: String?
        get() = selectedSubprotocol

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

    /** Sends a WebSocket ping. A reply is delivered as [NMessage.Pong]. */
    @Synchronized
    fun ping(payload: ByteArray = byteArrayOf()) = withHandle { id ->
        withBytes(payload) { memory, size ->
            checkStatus(NativeNSocket.nsocket_client_send_ping(id, memory, size), "send ping")
        }
    }

    /** Blocks until a message arrives or the peer closes the connection. */
    fun receive(): NMessage? {
        check(!hasReceiveInterest()) { "Use event listeners or receive(), not both" }
        return withHandle { receiveMessage(it, client = true) }
    }

    @Synchronized
    fun disconnect(code: Int = 1000, reason: String = "") = withHandle { id ->
        validateCloseFrame(code, reason)
        selectedSubprotocol = null
        reconnectPolicy = null
        reconnectThread?.interrupt()
        connected.set(false)
        receivePumpRunning.set(false)
        val notifyClosed = disconnectEmitted.compareAndSet(false, true)
        try {
            withUtf8(reason) { memory, size ->
                checkStatus(
                    NativeNSocket.nsocket_client_disconnect_with_reason(id, code, memory, size),
                    "disconnect client",
                )
            }
        } finally {
            if (notifyClosed) emitCloseEvents(Closed(code, reason))
        }
    }

    @Synchronized
    override fun close() = close(1000, "")

    @Synchronized
    fun close(code: Int, reason: String) {
        validateCloseFrame(code, reason)
        val id = handle
        if (id == 0L) return
        handle = 0L
        selectedSubprotocol = null
        reconnectPolicy = null
        reconnectThread?.interrupt()
        connected.set(false)
        receivePumpRunning.set(false)
        val notifyClosed = disconnectEmitted.compareAndSet(false, true)
        try {
            withUtf8(reason) { memory, size ->
                checkStatus(
                    NativeNSocket.nsocket_client_disconnect_with_reason(id, code, memory, size),
                    "disconnect client",
                )
            }
        } finally {
            checkStatus(NativeNSocket.nsocket_client_destroy(id), "destroy client")
            if (notifyClosed) emitCloseEvents(Closed(code, reason))
        }
    }

    private inline fun <T> withHandle(block: (Long) -> T): T {
        check(handle != 0L) { "Client is closed" }
        return block(handle)
    }

    private fun startReceivePump() {
        if (!connected.get() || (!hasReceiveInterest() && reconnectPolicy == null) ||
            !receivePumpRunning.compareAndSet(false, true)
        ) return

        Thread({
            while (receivePumpRunning.get() && connected.get()) {
                try {
                    val message = withHandle { receiveMessage(it, client = true) }
                    if (message == null) {
                        connected.set(false)
                        emitDisconnected(Closed(null, ""))
                        beginReconnect()
                        break
                    }
                    if (message is NMessage.Close) {
                        connected.set(false)
                        emitDisconnected(Closed(message.code, message.reason))
                        if (message.code != 1000) beginReconnect()
                        break
                    }
                    events.emit(Receive(message))
                } catch (cause: Throwable) {
                    if (receivePumpRunning.get()) events.emit(Failure(cause))
                    connected.set(false)
                    emitDisconnected(Closed(null, cause.message.orEmpty()))
                    beginReconnect()
                    break
                }
            }
            receivePumpRunning.set(false)
            if (connected.get()) startReceivePump()
        }, "nsocket-client-receive").apply {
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

    private fun beginReconnect() {
        val policy = reconnectPolicy ?: return
        val url = reconnectUrl ?: return
        val options = reconnectOptions
        if (!reconnecting.compareAndSet(false, true)) return

        reconnectThread = Thread({
            try {
                for (attempt in 1..policy.maxAttempts) {
                    if (!shouldReconnect(policy)) break
                    try {
                        Thread.sleep(policy.delayMillis(attempt))
                    } catch (_: InterruptedException) {
                        Thread.currentThread().interrupt()
                        break
                    }
                    if (!shouldReconnect(policy)) break

                    try {
                        val reconnected = synchronized(this) {
                            if (!shouldReconnect(policy)) return@synchronized false
                            val id = handle
                            if (id == 0L) return@synchronized false
                            checkStatus(NativeNSocket.nsocket_client_disconnect(id), "prepare reconnect")
                            selectedSubprotocol = connectNative(id, url, options)
                            connected.set(true)
                            disconnectEmitted.set(false)
                            events.emit(Connect(url = url))
                            startReceivePump()
                            true
                        }
                        if (reconnected) return@Thread
                    } catch (cause: Throwable) {
                        if (shouldReconnect(policy)) events.emit(Failure(cause))
                    }
                }
            } finally {
                reconnecting.set(false)
            }
        }, "nsocket-client-reconnect").apply {
            isDaemon = true
            start()
        }
    }

    private fun shouldReconnect(policy: ReconnectPolicy): Boolean =
        handle != 0L && reconnectPolicy === policy && !Thread.currentThread().isInterrupted

    private fun hasReceiveInterest(): Boolean =
        events.has(Receive::class.java) || events.has(Closed::class.java) ||
            events.has(Disconnect::class.java) || events.has(Failure::class.java)

    private fun connectNative(id: Long, url: String, options: ConnectOptions): String? {
        val headers = options.encodeHeaders()
        val protocols = options.encodeSubprotocols()
        withUtf8(url) { urlMemory, urlLength ->
            withBytes(headers) { headersMemory, headersLength ->
                withBytes(protocols) { protocolsMemory, protocolsLength ->
                    checkStatus(
                        NativeNSocket.nsocket_client_connect_with_options(
                            id,
                            urlMemory,
                            urlLength,
                            headersMemory,
                            headersLength,
                            protocolsMemory,
                            protocolsLength,
                        ),
                        "connect client",
                    )
                }
            }
        }
        return readNativeUtf8 { data, length ->
            NativeNSocket.nsocket_client_get_subprotocol(id, data, length)
        }
    }
}

