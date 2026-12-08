// port-lint: source future/try_maybe_done.rs
package io.github.kotlinmania.futures.util.future.trymaybedone

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.mem.replace
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getUncheckedMut

// Definition of the TryMaybeDone combinator

/**
 * A future that may have completed with an error.
 *
 * This is created by the [tryMaybeDone] function.
 */
public sealed class TryMaybeDone<Fut : TryFuture> : FusedFuture, io.github.kotlinmania.futures.core.future.Future {
    /**
     * A not-yet-completed future
     */
    public data class Future<Fut : TryFuture>(public var value: Fut) : TryMaybeDone<Fut>()
    /**
     * The output of the completed future
     */
    public data class Done<Fut : TryFuture>(public var value: Ok) : TryMaybeDone<Fut>()
    /**
     * The empty variant after the result of a [TryMaybeDone] has been
     * taken using the [`takeOutput`](TryMaybeDone.takeOutput) method,
     * or if the future returned an error.
     */
    public class Gone<Fut : TryFuture>() : TryMaybeDone<Fut>()

    /**
     * Returns an [Option] containing a mutable reference to the output of the future.
     * The output of this method will be [Some] if and only if the inner
     * future has completed successfully and [`takeOutput`](TryMaybeDone.takeOutput)
     * has not yet been called.
     */
    public open fun outputMut(): Ok? =
        when (val matchVal = this.getUncheckedMut()) {
            is TryMaybeDone.Done -> {
                val (res) = matchVal
                res
            }
            else -> null
        }

    /**
     * Attempt to take the output of a `TryMaybeDone` without driving it
     * towards completion.
     */
    public open fun takeOutput(): Ok? {
        when (this) {
            is TryMaybeDone.Done -> {}
            is TryMaybeDone.Future -> { return null }
            is TryMaybeDone.Gone -> { return null }
        }
        return when (val matchVal = replace(this.getUncheckedMut(), TryMaybeDone.Gone())) {
            is TryMaybeDone.Done -> {
                val (output) = matchVal
                output
            }
            else -> error("unreachable")
        }
    }

    public open fun isTerminated(): Boolean =
        when (this) {
            is TryMaybeDone.Future -> false
            is TryMaybeDone.Done -> true
            is TryMaybeDone.Gone -> true
        }

    public open fun poll(cx: Context): Poll<Result<Unit, Error>> {
        when (val matchVal = this.asMut().getUncheckedMut()) {
            is TryMaybeDone.Future -> {
                val (f) = matchVal
                run {
                    val matchVal1 = ready(Pin.newUnchecked(f).tryPoll(cx))
                    when (matchVal1) { is Result.Ok -> {
                        val res = matchVal1.okValue()
                        this.set(TryMaybeDone.Done(res))
                    }; is Result.Err -> {
                        val e = matchVal1.errValue()
                        this.set(TryMaybeDone.Gone())
                        return Poll.Ready(err(e))
                    } }
                }
            }
            is TryMaybeDone.Done -> {}
            is TryMaybeDone.Gone -> error("TryMaybeDone polled after value taken")
        }
        return Poll.Ready(ok(Unit))
    }
}

/**
 * Wraps a future into a `TryMaybeDone`
 */
public fun <Fut : TryFuture> tryMaybeDone(future: Fut): TryMaybeDone<Fut> = assertFuture<Any?>(TryMaybeDone.Future(future))
