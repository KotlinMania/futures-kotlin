// port-lint: source async_await/pending.rs
package io.github.kotlinmania.futures.util.asyncawait

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll

public fun pendingOnce(): PendingOnce = PendingOnce(isReady = false)

public open class PendingOnce(
    public var isReady: Boolean,
) : Future<Unit> {
    public open fun poll(arg0: Context): Poll<Unit> =
        if (this.isReady) {
            Poll.Ready(Unit)
        } else {
            this.isReady = true
            Poll.Pending
        }

    public companion object
}

private const val PENDING_TEMPLATE: String = "asyncAwait.pendingOnce().await"

/**
 * A macro which yields to the event loop once.
 *
 * This is equivalent to returning [`Poll.Pending`](futuresCore.task.Poll)
 * from a [`Future.poll`](futuresCore.future.Future.poll) implementation.
 * Similarly, when using this macro, it must be ensured that [`wake`](std.task.Waker.wake)
 * is called somewhere when further progress can be made.
 *
 * This macro is only usable inside of async functions, closures, and blocks.
 * It is also gated behind the `async - await` feature of this library, which is
 * activated by default.
 */

public fun pending(): String =
    PENDING_TEMPLATE
