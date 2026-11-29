package io.github.asxar.nsocket.server

import io.github.asxar.nsocket.NativeNSocket
import io.github.asxar.nsocket.Connect
import io.github.asxar.nsocket.Disconnect
import io.github.asxar.nsocket.Failure
import io.github.asxar.nsocket.NSocketEvent
import io.github.asxar.nsocket.internal.EventDispatcher
import io.github.asxar.nsocket.internal.EventSubscription
import io.github.asxar.nsocket.internal.checkStatus
import io.github.asxar.nsocket.internal.receiveMessage
import io.github.asxar.nsocket.internal.withUtf8
import java.lang.foreign.Arena
import java.lang.foreign.ValueLayout
import java.util.concurrent.atomic.AtomicBoolean

/** Synchronous Kotlin wrapper around a native WebSocket server. */
class NServer @JvmOverloads constructor(
    address: String,
    private val subprotocol: String? = null,
) : AutoCloseable {
    @Volatile
    private var handle: Long
    private val events = EventDispatcher()
    private val started = AtomicBoolean(false)
    private val acceptPumpRunning = AtomicBoolean(false)

    init {
        checkStatus(NativeNSocket.nsocket_init(), "initialize runtime")
        Arena.ofConfined().use { arena ->
            val out = arena.allocate(ValueLayout.JAVA_LONG)
            withUtf8(address) { memory, size ->
                withUtf8(subprotocol.orEmpty()) { protocolMemory, protocolSize ->
                    checkStatus(
                        NativeNSocket.nsocket_server_create_with_subprotocol(
                            memory,
                            size,
                            protocolMemory,
                            protocolSize,
                            out,
                        ),
                        "create server",
                    )
                }
            }
            handle = out.get(ValueLayout.JAVA_LONG, 0)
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
        if (type == Connect::class.java && started.get()) startAcceptPump()
        return subscription
    }

    @Synchronized
    fun start() = withHandle {
        checkStatus(NativeNSocket.nsocket_server_start(it), "start server")
        started.set(true)
        startAcceptPump()
    }

    /** Blocks until a client connects or the server is stopped. */
    fun accept(): NConnection {
        check(!events.has(Connect::class.java)) { "Use Connect events or accept(), not both" }
        return acceptOne()
    }

    private fun acceptOne(): NConnection = withHandle { id ->
        Arena.ofConfined().use { arena ->
            val out = arena.allocate(ValueLayout.JAVA_LONG)
            checkStatus(NativeNSocket.nsocket_server_accept(id, out), "accept connection")
            NConnection(out.get(ValueLayout.JAVA_LONG, 0))
        }
    }

    @Synchronized
    fun stop() = withHandle {
        started.set(false)
        acceptPumpRunning.set(false)
        checkStatus(NativeNSocket.nsocket_server_stop(it), "stop server")
        events.emit(Disconnect)
    }

    @Synchronized
    override fun close() {
        val id = handle
        if (id == 0L) return
        handle = 0L
        started.set(false)
        acceptPumpRunning.set(false)
        try {
            checkStatus(NativeNSocket.nsocket_server_stop(id), "stop server")
        } finally {
            checkStatus(NativeNSocket.nsocket_server_destroy(id), "destroy server")
            events.emit(Disconnect)
        }
    }

    private inline fun <T> withHandle(block: (Long) -> T): T {
        check(handle != 0L) { "Server is closed" }
        return block(handle)
    }

    private fun startAcceptPump() {
        if (!started.get() || !events.has(Connect::class.java) ||
            !acceptPumpRunning.compareAndSet(false, true)
        ) return
        Thread({
            while (acceptPumpRunning.get() && started.get()) {
                try {
                    events.emit(Connect(connection = acceptOne()))
                } catch (cause: Throwable) {
                    if (acceptPumpRunning.get()) events.emit(Failure(cause))
                    break
                }
            }
            acceptPumpRunning.set(false)
        }, "nsocket-server-accept").apply {
            isDaemon = true
            start()
        }
    }
}

