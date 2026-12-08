// port-lint: source future/pending_once.rs
package io.github.kotlinmania.futures.test.future.pendingonce

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.pinproject.pinProject

/**
 * Combinator that guarantees one [Poll.Pending] before polling its inner
 * future.
 *
 * This is created by the
 * [`FutureTestExt.pendingOnce`](FutureTestExt.pendingOnce)
 * method.
 */
public open class PendingOnce<Fut>(
    public var future: Fut,
    public var polledBefore: Boolean,
) {
    public open fun clone(): PendingOnce<Fut> = PendingOnce(future, polledBefore)

    public companion object {
        public fun <Output, Fut : Future<Output>> new(future: Fut): PendingOnce<Fut> = PendingOnce(future = future, polledBefore = false)
    }
}

public fun <Output, Fut : Future<Output>> PendingOnce<Fut>.poll(cx: Context): Poll<Output> {
    val thisRef = this.project()
    return if (thisRef.polledBefore) {
        thisRef.future.poll(cx)
    } else {
        thisRef.polledBefore = true
        cx.waker().wakeByRef()
        Poll.Pending
    }
}

public fun <Fut : FusedFuture> PendingOnce<Fut>.isTerminated(): Boolean = this.polledBefore && this.future.isTerminated()
