package io.github.asxar.nsocket

class NSocketException(
    val status: Int,
    operation: String,
) : IllegalStateException("NSocket failed to $operation (status=$status)")
