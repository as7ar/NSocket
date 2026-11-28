# NSocket

NSocket is a Kotlin library based Rust for using WebSocket clients and servers 

## Client

```kotlin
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

## Server

```kotlin
val server = NServer("127.0.0.1:8080")

server.on<Connect> { event ->
    val connection = event.connection ?: return@on

    connection.on<Receive> { received ->
        val message = received.message as? NMessage.Text ?: return@on
        connection.sendText("echo: ${message.value}")
    }
}

server.start()
```

You can also receive messages synchronously with `receive()`. Do not combine event-based
receiving and `receive()` on the same connection. Call `server.close()` when the server
is no longer needed.
