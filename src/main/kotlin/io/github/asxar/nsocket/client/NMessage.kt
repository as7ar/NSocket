package io.github.asxar.nsocket.client

/** A text or binary WebSocket message. */
sealed interface NMessage {
    data class Text(val value: String) : NMessage {
        override fun toString() = value
    }
    data class Binary(val value: ByteArray) : NMessage {
        override fun toString() = value.contentToString()
    }

    data class Ping(val payload: ByteArray) : NMessage {
        override fun toString() = "Ping(${payload.contentToString()})"
    }

    data class Pong(val payload: ByteArray) : NMessage {
        override fun toString() = "Pong(${payload.contentToString()})"
    }

    data class Close(val code: Int?, val reason: String) : NMessage
}
