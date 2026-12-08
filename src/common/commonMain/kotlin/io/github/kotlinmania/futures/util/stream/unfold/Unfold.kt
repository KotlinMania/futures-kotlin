// port-lint: source stream/unfold.rs
package io.github.kotlinmania.futures.util.stream.unfold

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.futures.util.unfoldstate.UnfoldState
import io.github.kotlinmania.futures.util.unfoldstate.projectFuture
import io.github.kotlinmania.futures.util.unfoldstate.takeValue
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Creates a `Stream` from a seed and a closure returning a `Future`.
 *
 * This function is the dual for the `Stream.fold()` adapter: while
 * `Stream.fold()` reduces a `Stream` to one single value, `unfold()` creates a
 * `Stream` from a seed value.
 *
 * `unfold()` will call the provided closure with the provided seed, then wait
 * for the returned `Future` to complete with `(a, b)`. It will then yield the
 * value `a`, and use `b` as the next internal state.
 *
 * If the closure returns `None` instead of `Some(Future)`, then the `unfold()`
 * will stop producing items and return `Poll.Ready(None)` in future
 * calls to `poll()`.
 *
 * This function can typically be used when wanting to go from the "world of
 * futures" to the "world of streams": the provided closure can build a
 * `Future` using other library functions working on futures, and `unfold()`
 * will turn it into a `Stream` by repeating the operation.
 *
 * # Example
 *
 * ```kotlin
 * import futures.stream
 * import futures.stream.StreamExt
 * import futures.stream.unfold
 *
 * val stream = unfold(0, { state -> if (state <= 2) {
 *     val nextState = state + 1
 *     val yielded = state * 2
 *     Pair(yielded, nextState)
 * } else {
 *     null
 * } })
 * val result = Vec.from(stream.toList())
 * check(result == Vec.from(listOf(0, 2, 4)))
 * ```
 */
public fun <T, Fut, Item> unfold(init: T, f: (T) -> Fut): Unfold<T, (T) -> Fut, Fut> where Fut : Future<Pair<Item, T>?> = assertStream<Any?>(Unfold(f = f, state = UnfoldState.Value(value = init)))

public fun <T, F, Fut> Unfold<T, F, Fut>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Unfold").field("state", this.state).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <T, Fut, Item> (Unfold<T, (T) -> Fut, Fut>).isTerminated(): Boolean where Fut : Future<Pair<Item, T>?> =
    if (this.state is UnfoldState.Empty) {
        true
    } else {
        false
    }

public fun <T, Fut, Item> (Unfold<T, (T) -> Fut, Fut>).pollNext(cx: Context): Poll<Item?> where Fut : Future<Pair<Item, T>?> {
    val thisRef = this.project()
    when (val matchVal = thisRef.state.asMut().takeValue()) {
        null -> {}
        else -> {
            val state = matchVal
            thisRef.state.set(UnfoldState.Future(future = (thisRef.f)(state)))
        }
    }
    val step =
        when (val matchVal1 = thisRef.state.asMut().projectFuture()) {
            null -> error("Unfold must not be polled after it returned `Poll::Ready(None)`")
            else -> {
                val fut = matchVal1
                ready(fut.poll(cx))
            }
        }
    return if (step != null) {
        val item = step.first
        val nextState = step.second
        thisRef.state.set(UnfoldState.Value(value = nextState))
        Poll.Ready(item)
    } else {
        thisRef.state.set(UnfoldState.Empty())
        Poll.Ready(null)
    }
}
