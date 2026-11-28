package io.github.asxar.nsocket.internal

import io.github.asxar.nsocket.ListenerFailure
import io.github.asxar.nsocket.NSocketEvent
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList

class EventSubscription internal constructor(private val cancelAction: () -> Unit) : AutoCloseable {
    override fun close() = cancelAction()
}

@PublishedApi
internal class EventDispatcher {
    private class Listener<E : NSocketEvent>(
        val type: Class<E>,
        val callback: (E) -> Unit,
    ) {
        fun invoke(event: NSocketEvent) = callback(type.cast(event))
    }

    private val listeners = ConcurrentHashMap<Class<out NSocketEvent>, CopyOnWriteArrayList<Listener<*>>>()

    @PublishedApi
    internal fun <E : NSocketEvent> on(
        type: Class<E>,
        callback: (E) -> Unit,
    ): EventSubscription {
        val listener = Listener(type, callback)
        val bucket = listeners.computeIfAbsent(type) { CopyOnWriteArrayList() }
        bucket += listener
        return EventSubscription { bucket.remove(listener) }
    }

    fun has(type: Class<out NSocketEvent>): Boolean = !listeners[type].isNullOrEmpty()

    fun emit(event: NSocketEvent) {
        listeners[event.javaClass]?.forEach { listener ->
            try {
                listener.invoke(event)
            } catch (cause: Throwable) {
                if (event !is ListenerFailure) emit(ListenerFailure(event, cause))
                else Thread.currentThread().uncaughtExceptionHandler
                    ?.uncaughtException(Thread.currentThread(), cause)
            }
        }
    }
}
