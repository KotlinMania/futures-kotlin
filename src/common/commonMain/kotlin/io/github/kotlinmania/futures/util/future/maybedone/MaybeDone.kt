// port-lint: source future/maybe_done.rs
package io.github.kotlinmania.futures.util.future.maybedone

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.rustlang.core.mem.replace
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getUncheckedMut

// Definition of the MaybeDone combinator

/**
 * A future that may have completed.
 *
 * This is created by the [maybeDone] function.
 */
public sealed class MaybeDone<Fut : io.github.kotlinmania.futures.core.future.Future<Any?>, Output> : FusedFuture, io.github.kotlinmania.futures.core.future.Future {
    /**
     * A not-yet-completed future
     */
    public data class Future<Fut : io.github.kotlinmania.futures.core.future.Future<Any?>, Output>(public var value: Fut) : MaybeDone<Fut, Output>()
    /**
     * The output of the completed future
     */
    public data class Done<Fut : io.github.kotlinmania.futures.core.future.Future<Any?>, Output>(public var value: Output) : MaybeDone<Fut, Output>()
    /**
     * The empty variant after the result of a [MaybeDone] has been
     * taken using the [`takeOutput`](MaybeDone.takeOutput) method.
     */
    public class Gone<Fut : io.github.kotlinmania.futures.core.future.Future<Any?>, Output>() : MaybeDone<Fut, Output>()

    /**
     * Returns an [Option] containing a mutable reference to the output of the future.
     * The output of this method will be [Some] if and only if the inner
     * future has been completed and [`takeOutput`](MaybeDone.takeOutput)
     * has not yet been called.
     */
    public open fun outputMut(): Output? =
        when (val matchVal = this.getUncheckedMut()) {
            is MaybeDone.Done -> {
                val (res) = matchVal
                res
            }
            else -> null
        }

    /**
     * Attempt to take the output of a `MaybeDone` without driving it
     * towards completion.
     */
    public open fun takeOutput(): Output? {
        when (this) {
            is MaybeDone.Done -> {}
            is MaybeDone.Future -> { return null }
            is MaybeDone.Gone -> { return null }
        }
        return when (val matchVal = replace(this.getUncheckedMut(), MaybeDone.Gone())) {
            is MaybeDone.Done -> {
                val (output) = matchVal
                output
            }
            else -> error("unreachable")
        }
    }

    public open fun isTerminated(): Boolean =
        when (this) {
            is MaybeDone.Future -> false
            is MaybeDone.Done -> true
            is MaybeDone.Gone -> true
        }

    public open fun poll(cx: Context): Poll<Unit> {
        when (val matchVal = this.asMut().getUncheckedMut()) {
            is MaybeDone.Future -> {
                val (f) = matchVal
                val res = ready(Pin.newUnchecked(f).poll(cx))
                this.set(MaybeDone.Done(res))
            }
            is MaybeDone.Done -> {}
            is MaybeDone.Gone -> error("MaybeDone polled after value taken")
        }
        return Poll.Ready(Unit)
    }
}

/**
 * Wraps a future into a `MaybeDone`
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.maybeDone
 * import futures.pinMut
 *
 * val future = maybeDone(5)
 * pinMut(future)
 * check(future.asMut().takeOutput() == null)
 * val unused = future.asMut()
 * check(future.asMut().takeOutput() == 5)
 * check(future.asMut().takeOutput() == null)
 * ```
 */
public fun <Output, Fut : Future<Output>> maybeDone(future: Fut): MaybeDone<Fut, Output> = assertFuture<Any?>(MaybeDone.Future(future))
