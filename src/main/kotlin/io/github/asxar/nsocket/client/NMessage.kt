package io.github.asxar.nsocket.client

/** A text or binary WebSocket message. */
sealed interface NMessage {
    data class Text(val value: String) : NMessage {
        override fun toString() = value
    }
    data class Binary(val value: ByteArray) : NMessage {
        override fun toString() = value.contentToString()
    }
}
