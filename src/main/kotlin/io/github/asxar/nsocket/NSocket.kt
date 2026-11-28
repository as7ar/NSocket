package io.github.asxar.nsocket

import io.github.asxar.nsocket.internal.checkStatus

/** Entry point and common native status handling for NSocket. */
object NSocket {
    @JvmStatic
    fun initialize() {
        checkStatus(NativeNSocket.nsocket_init(), "initialize runtime")
    }

    @JvmStatic
    val abiVersion: Int
        get() = NativeNSocket.nsocket_abi_version()
}
