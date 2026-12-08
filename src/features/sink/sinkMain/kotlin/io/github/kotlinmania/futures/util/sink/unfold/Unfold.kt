// port-lint: source sink/unfold.rs
package io.github.kotlinmania.futures.util.sink.unfold

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.sink.assertSink
import io.github.kotlinmania.futures.util.unfoldstate.UnfoldState
import io.github.kotlinmania.futures.util.unfoldstate.projectFuture
import io.github.kotlinmania.futures.util.unfoldstate.takeValue
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Create a sink from a function which processes one item at a time.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.never.Never
 * import futures.pinMut
 * import futures.sink
 * import futures.sink.SinkExt
 * import futures.sink.unfold
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val unfold = unfold(0, { sumInit, i: Int ->
 *     var sum = sumInit
 *     run {
 *         sum += i
 *         println("$i")
 *         Result.Ok<Any?, Never>(sum)
 *     }
 * })
 * pinMut(unfold)
 * when (val tryResult = unfold.send(5)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * return Result.Ok(Unit)
 * ```
 */
public fun <T, R, Item, E> unfold(init: T, function: (T, Item) -> R): Unfold<T, (T, Item) -> R, R> where R : Future<Result<T, E>> = assertSink<Any?>(Unfold(function = function, state = UnfoldState.Value(value = init)))

public fun <T, R, Item, E> (Unfold<T, (T, Item) -> R, R>).pollReady(cx: Context): Poll<Result<Unit, E>> where R : Future<Result<T, E>> = this.pollFlush(cx)

public fun <T, R, Item, E> (Unfold<T, (T, Item) -> R, R>).startSend(item: Item): Result<Unit, E> where R : Future<Result<T, E>> {
    val thisRef = this.project()
    val future =
        when (val matchVal = thisRef.state.asMut().takeValue()) {
            null -> error("start_send called without poll_ready being called first")
            else -> {
                val value = matchVal
                (thisRef.function)(value, item)
            }
        }
    thisRef.state.set(UnfoldState.Future(future = future))
    return ok(Unit)
}

public fun <T, R, Item, E> (Unfold<T, (T, Item) -> R, R>).pollFlush(cx: Context): Poll<Result<Unit, E>> where R : Future<Result<T, E>> {
    val thisRef = this.project()
    return Poll.Ready(when (val matchVal = thisRef.state.asMut().projectFuture()) {
        null -> {
            ok(Unit)
        }
        else -> {
            val future = matchVal
            run {
                val matchVal1 = ready(future.poll(cx))
                when (matchVal1) { is Result.Ok -> {
                    val state = matchVal1.okValue()
                    thisRef.state.set(UnfoldState.Value(value = state))
                    ok(Unit)
                }; is Result.Err -> {
                    val err = matchVal1.errValue()
                    thisRef.state.set(UnfoldState.Empty())
                    err(err)
                } }
            }
        }
    })
}

public fun <T, R, Item, E> (Unfold<T, (T, Item) -> R, R>).pollClose(cx: Context): Poll<Result<Unit, E>> where R : Future<Result<T, E>> = this.pollFlush(cx)
