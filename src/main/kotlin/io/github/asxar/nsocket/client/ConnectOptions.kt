package io.github.asxar.nsocket.client

import java.io.ByteArrayOutputStream

/** Optional HTTP headers and WebSocket subprotocols for the opening handshake. */
data class ConnectOptions(
    val headers: Map<String, String> = emptyMap(),
    val subprotocols: List<String> = emptyList(),
) {
    internal fun snapshot() = copy(headers = headers.toMap(), subprotocols = subprotocols.toList())

    internal fun encodeHeaders(): ByteArray = encodeNulDelimited(headers.flatMap { listOf(it.key, it.value) })

    internal fun encodeSubprotocols(): ByteArray = encodeNulDelimited(subprotocols)

    private fun encodeNulDelimited(values: Iterable<String>): ByteArray {
        val output = ByteArrayOutputStream()
        values.forEach { value ->
            require('\u0000' !in value) { "Handshake values cannot contain NUL characters" }
            output.write(value.toByteArray(Charsets.UTF_8))
            output.write(0)
        }
        return output.toByteArray()
    }
}
