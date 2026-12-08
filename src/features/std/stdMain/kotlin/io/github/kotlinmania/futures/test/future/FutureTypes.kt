package io.github.kotlinmania.futures.test.future

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.executor.blockOn
import io.github.kotlinmania.futures.test.assertunmoved.AssertUnmoved
import io.github.kotlinmania.futures.test.future.pendingonce.PendingOnce
import io.github.kotlinmania.futures.test.interleavepending.InterleavePending

/**
 * Additional combinators for testing futures.
 */
public interface FutureTestExt<T> : Future<Any?> {
    /**
     * Asserts that the given is not moved after being polled.
     *
     * A check for movement is performed each time the future is polled
     * and when `Drop` is called.
     *
     * Aside from keeping track of the location at which the future was first
     * polled and providing assertions, this future adds no runtime behavior
     * and simply delegates to the child future.
     */
    @Suppress("UNCHECKED_CAST")
    public fun assertUnmoved(): AssertUnmoved<T> = AssertUnmoved.new((this as T))

    /**
     * Introduces one [`Poll.Pending`](futuresCore.task.Poll.Pending)
     * before polling the given future.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.pinMut
     * import futures.task.Poll
     * import futurestest.task.noopContext
     *
     * val future = (5).pendingOnce()
     * pinMut(future)
     * var cx = noopContext()
     * check(future.pollUnpin(cx) == Poll.Pending)
     * check(future.pollUnpin(cx) == Poll.Ready(5))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun pendingOnce(): PendingOnce<T> = PendingOnce.new((this as T))

    /**
     * Runs this future on a dedicated executor running in a background thread.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.channel.oneshot.channel
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val (tx, rx) = channel<Int>()
     * (tx.send(5).unwrap()).runInBackground()
     * check((rx).rustEquals(Result.Ok(5)))
     * ```
     */
    public fun runInBackground() {
        Thread.spawn({ blockOn(this) })
    }

    /**
     * Introduces an extra [`Poll.Pending`](futuresCore.task.Poll.Pending)
     * in between each call to poll.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future
     * import futures.future.ready
     * import futures.pinMut
     * import futures.task.Poll
     * import futurestest.task.noopContext
     *
     * val future = ready(1).interleavePending()
     * pinMut(future)
     * var cx = noopContext()
     * check(future.asMut().poll(cx) == Poll.Pending)
     * check(future.asMut().poll(cx) == Poll.Ready(1))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun interleavePending(): InterleavePending<T> = InterleavePending.new((this as T))
}
