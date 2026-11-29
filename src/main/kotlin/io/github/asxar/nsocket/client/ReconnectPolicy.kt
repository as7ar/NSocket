package io.github.asxar.nsocket.client

import java.util.concurrent.ThreadLocalRandom

/** Retry settings for event-based clients after an established connection is lost. */
data class ReconnectPolicy(
    val maxAttempts: Int = 5,
    val initialDelayMillis: Long = 500,
    val maxDelayMillis: Long = 30_000,
) {
    init {
        require(maxAttempts >= 0) { "maxAttempts must be non-negative" }
        require(initialDelayMillis >= 0) { "initialDelayMillis must be non-negative" }
        require(maxDelayMillis >= initialDelayMillis) {
            "maxDelayMillis must be greater than or equal to initialDelayMillis"
        }
    }

    internal fun delayMillis(attempt: Int): Long {
        var cap = initialDelayMillis
        repeat((attempt - 1).coerceAtLeast(0)) {
            cap = if (cap >= maxDelayMillis / 2) maxDelayMillis else (cap * 2).coerceAtMost(maxDelayMillis)
        }
        return if (cap == 0L) 0 else ThreadLocalRandom.current().nextLong(cap)
    }
}
