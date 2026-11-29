# NSocket

NSocket is a Kotlin WebSocket library built on a Rust core.

## Client

```kotlin
import io.github.asxar.nsocket.Receive
import io.github.asxar.nsocket.Closed
import io.github.asxar.nsocket.client.ConnectOptions
import io.github.asxar.nsocket.client.NClient
import io.github.asxar.nsocket.client.NMessage
import io.github.asxar.nsocket.client.ReconnectPolicy

val client = NClient()

client.on<Receive> { event ->
    val message = event.message as? NMessage.Text ?: return@on
    println("Received: ${message.value}")
}

client.connect("ws://127.0.0.1:8080/chat")
client.sendText("Hello")
```

Register event listeners before calling `connect()` so they can receive messages sent
immediately after the connection is established. Use the `Connect`, `Disconnect`, and
`Failure` events to observe connection state and errors. Call `client.close()` when done.

Optional handshake headers and subprotocols can be passed with `ConnectOptions`:

```kotlin
val authenticatedClient = NClient()
authenticatedClient.connect(
    "wss://example.com/chat",
    ConnectOptions(
        headers = mapOf("Authorization" to "Bearer $token"),
        subprotocols = listOf("chat.v1"),
    ),
)
println("Selected protocol: ${authenticatedClient.subprotocol}")
```

Listen for close details and send a close code and reason when disconnecting:

```kotlin
client.on<Closed> { println("Closed: ${it.code} ${it.reason}") }
client.disconnect(1000, "Done")
```

To retry after an unexpected disconnect, register a `Receive` listener and pass a retry policy:

```kotlin
client.connect(
    "wss://example.com/chat",
    ReconnectPolicy(maxAttempts = 5),
)
```

Retries use randomized exponential backoff. Calling `disconnect()` or `close()` stops retries.

## Server

```kotlin
import io.github.asxar.nsocket.Connect
import io.github.asxar.nsocket.Receive
import io.github.asxar.nsocket.client.NMessage
import io.github.asxar.nsocket.server.NServer

val server = NServer("127.0.0.1:8080", subprotocol = "chat.v1")

server.on<Connect> { event ->
    val connection = event.connection ?: return@on
    println("Protocol: ${connection.subprotocol}")

    connection.on<Receive> { received ->
        val message = received.message as? NMessage.Text ?: return@on
        connection.sendText("echo: ${message.value}")
    }
}

server.start()
```

Inside the `Connect` handler, a server connection can initiate a ping. The peer's automatic
pong is delivered through `Receive` as `NMessage.Pong`:

```kotlin
connection.ping()
```

You can also receive messages synchronously with `receive()`. Do not combine event-based
receiving and `receive()` on the same connection. Call `server.close()` when the server
is no longer needed.
