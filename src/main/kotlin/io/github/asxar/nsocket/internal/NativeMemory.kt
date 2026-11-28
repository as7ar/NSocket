package io.github.asxar.nsocket.internal

import io.github.asxar.nsocket.NativeNSocket
import io.github.asxar.nsocket.NSocketException
import io.github.asxar.nsocket.client.NMessage
import java.lang.foreign.Arena
import java.lang.foreign.MemorySegment
import java.lang.foreign.ValueLayout

internal fun checkStatus(status: Int, operation: String) {
    if (status != 0) throw NSocketException(status, operation)
}

internal inline fun <T> withUtf8(value: String, block: (MemorySegment, Long) -> T): T =
    withBytes(value.toByteArray(Charsets.UTF_8), block)

internal inline fun <T> withBytes(value: ByteArray, block: (MemorySegment, Long) -> T): T =
    Arena.ofConfined().use { arena ->
        val memory = if (value.isEmpty()) MemorySegment.NULL else arena.allocate(value.size.toLong()).also {
            it.asByteBuffer().put(value)
        }
        block(memory, value.size.toLong())
    }

internal fun receiveMessage(handle: Long, client: Boolean): NMessage? = Arena.ofConfined().use { arena ->
    val kind = arena.allocate(ValueLayout.JAVA_INT)
    val data = arena.allocate(ValueLayout.ADDRESS)
    val length = arena.allocate(ValueLayout.JAVA_LONG)
    val status = if (client) {
        NativeNSocket.nsocket_client_receive(handle, kind, data, length)
    } else {
        NativeNSocket.nsocket_connection_receive(handle, kind, data, length)
    }
    checkStatus(status, "receive message")

    val size = length.get(ValueLayout.JAVA_LONG, 0)
    val pointer = data.get(ValueLayout.ADDRESS, 0)
    if (pointer.address() == 0L) return@use null
    try {
        val bytes = pointer.reinterpret(size).toArray(ValueLayout.JAVA_BYTE)
        when (kind.get(ValueLayout.JAVA_INT, 0)) {
            1 -> NMessage.Text(bytes.toString(Charsets.UTF_8))
            2 -> NMessage.Binary(bytes)
            else -> error("Unknown NSocket message kind")
        }
    } finally {
        NativeNSocket.nsocket_buffer_free(pointer, size)
    }
}
