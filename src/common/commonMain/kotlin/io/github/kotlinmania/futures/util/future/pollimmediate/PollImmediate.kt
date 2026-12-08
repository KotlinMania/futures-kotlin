// port-lint: source future/poll_immediate.rs
package io.github.kotlinmania.futures.util.future.pollimmediate

import io.github.kotlinmania.futures.core.FusedFuture
import io.github.kotlinmania.futures.core.Future
import io.github.kotlinmania.futures.core.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.pinprojectlite.pinProject

public typealias Item<T> = Poll<T>

public fun <T, F> PollImmediate<F>.poll(cx: Context): Poll<T?> where F : Future<T> {
    val thisRef = this.project()
    val inner = thisRef.future.asMut().asPinMut().expect("PollImmediate polled after completion")
    return when (val matchVal = inner.poll(cx)) {
        is Poll.Ready -> {
            val (t) = matchVal
            thisRef.future.set(null)
            Poll.Ready(t)
        }
        Poll.Pending -> Poll.Ready(null)
    }
}

public fun <Output, T : Future<Output>> PollImmediate<T>.isTerminated(): Boolean = this.future == null

/**
 * A [Stream](stream.Stream) implementation that can be polled repeatedly until the future is done.
 * The stream will never return [Poll.Pending](core.task.Poll.Pending)
 * so polling it in a tight loop is worse than using a blocking synchronous function.
 * ```kotlin
 * import future.FusedFuture
 * import futures.StreamExt
 * import futures.future
 * import futures.future.pollImmediate
 * import futures.pending
 * import futures.pinMut
 * import futures.task.Poll
 *
 * val f = 1u
 * pinMut(f)
 * var r = pollImmediate(f)
 * check(r.next() == Poll.Ready(1))
 * val f1 = run {
 *     pending()
 *     42u.toUByte()
 * }
 * pinMut(f1)
 * var p = pollImmediate(f1)
 * check(p.next() == Poll.Pending)
 * check(!p.isTerminated())
 * check(p.next() == Poll.Ready(42))
 * check(p.isTerminated())
 * check(p.next() == null)
 * ```
 */
public fun <T, F> PollImmediate<F>.pollNext(cx: Context): Poll<Poll<T>?> where F : Future<T> {
    val thisRef = this.project()
    return when (val matchVal = thisRef.future.asMut().asPinMut()) {
        // inner is gone, so we can signal that the stream is closed.
        null -> Poll.Ready(null)
        else -> {
            val fut = matchVal
            Poll.Ready(fut.poll(cx).map({ t ->
                thisRef.future.set(null)
                t
            }))
        }
    }
}

/**
 * Creates a future that is immediately ready with an Option of a value.
 * Specifically this means that [poll](core.future.Future.poll()) always returns [Poll.Ready](core.task.Poll.Ready).
 *
 * # Caution
 *
 * When consuming the future by this function, note the following:
 *
 * - This function does not guarantee that the future will run to completion, so it is generally incompatible with passing the non-cancellation-safe future by value.
 * - Even if the future is cancellation-safe, creating and dropping new futures frequently may lead to performance problems.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.pending
 * import futures.future.pollImmediate
 *
 * val r = pollImmediate(1u)
 * check(r == 1)
 * val p = pollImmediate(pending<Int>())
 * check(p == null)
 * ```
 *
 * ### Reusing a future
 *
 * ```kotlin
 * import futures.future
 * import futures.future.pollImmediate
 * import futures.pending
 * import futures.pinMut
 *
 * val f = run {
 *     pending()
 *     42u.toUByte()
 * }
 * pinMut(f)
 * check(null == pollImmediate(f))
 * check(42 == f)
 * ```
 */
public fun <Output, F : Future<Output>> pollImmediate(f: F): PollImmediate<F> = assertFuture<PollImmediate<F>>(PollImmediate(future = f))
