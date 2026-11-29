package io.github.asxar.nsocket

import io.github.asxar.nsocket.client.NMessage
import io.github.asxar.nsocket.server.NConnection

sealed interface NSocketEvent

data class Connect(
    val url: String? = null,
    val connection: NConnection? = null,
) : NSocketEvent

data class Receive(val message: NMessage) : NSocketEvent

data object Disconnect : NSocketEvent

data class Closed(val code: Int?, val reason: String) : NSocketEvent

data class Failure(val cause: Throwable) : NSocketEvent

data class ListenerFailure(
    val event: NSocketEvent,
    val cause: Throwable,
) : NSocketEvent
