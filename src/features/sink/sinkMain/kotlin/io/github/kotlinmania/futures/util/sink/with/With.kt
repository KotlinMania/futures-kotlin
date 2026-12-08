// port-lint: source sink/with.rs
package io.github.kotlinmania.futures.util.sink.with

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <Si, Item, U, Fut, F> With<Si, Item, U, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "With").field("sink", this.sink).field("state", this.state).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <Output, Si, Item, U, Fut, E> With.Companion.new(sink: Si, f: (U) -> Fut): With<Si, Item, U, Fut, (U) -> Fut> where Si : Sink<Item>, Fut : Future<Output>, Fut : Future<Result<Item, E>> = With(state = null, sink = sink, f = f, phantom = PhantomData())

public fun <Si, Item, U, Fut, F> With<Si, Item, U, Fut, F>.clone(): With<Si, Item, U, Fut, F> = With(state = this.state, sink = this.sink.clone(), f = this.f.clone(), phantom = PhantomData())

// Forwarding impl of Stream from the underlying sink
public fun <Output, S, Item, U, Fut> (With<S, Item, U, Fut, (U) -> Fut>).pollNext(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Item?> where S : Stream, S : Sink<Item>, Fut : Future<Output> = this.project().sink.pollNext(cx)

public fun <Output, S, Item, U, Fut> (With<S, Item, U, Fut, (U) -> Fut>).sizeHint(): Pair<Int, Int?> where S : Stream, S : Sink<Item>, Fut : Future<Output> = this.sink.sizeHint()

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <Si, Item, U, Fut, E> (With<Si, Item, U, Fut, (U) -> Fut>).getRef(): Si where Si : Sink<Item>, Fut : Future<Result<Item, E>> = (this.sink)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Si, Item, U, Fut, E> (With<Si, Item, U, Fut, (U) -> Fut>).getMut(): kotlin.reflect.KMutableProperty0<Si> where Si : Sink<Item>, Fut : Future<Result<Item, E>> {
    return this::sink
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Si, Item, U, Fut, E> (With<Si, Item, U, Fut, (U) -> Fut>).getPinMut(): Pin<Si> where Si : Sink<Item>, Fut : Future<Result<Item, E>> = this.project().sink

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <Si, Item, U, Fut, E> (With<Si, Item, U, Fut, (U) -> Fut>).intoInner(): Si where Si : Sink<Item>, Fut : Future<Result<Item, E>> = this.sink

/**
 * Completes the processing of previous item if any.
 */
public fun <Si, Item, U, Fut, E> (With<Si, Item, U, Fut, (U) -> Fut>).poll(cx: Context): Poll<Result<Unit, E>> where Si : Sink<Item>, Fut : Future<Result<Item, E>> {
    val thisRef = this.project()
    val item =
        when (val matchVal = thisRef.state.asMut().asPinMut()) {
            null -> { return Poll.Ready(ok(Unit)) }
            else -> {
                val fut = matchVal
                when (val tryResult = ready(fut.poll(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
            }
        }
    thisRef.state.set(null)
    when (val tryResult = thisRef.sink.startSend(item)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return Poll.Ready(ok(Unit))
}

public fun <Si, Item, U, Fut, E> (With<Si, Item, U, Fut, (U) -> Fut>).pollReady(cx: Context): Poll<Result<Unit, E>> where Si : Sink<Item>, Fut : Future<Result<Item, E>> {
    when (val tryResult = ready(this.asMut().poll(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    ready(when (val tryResult = this.project().sink.pollReady(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
    return Poll.Ready(ok(Unit))
}

public fun <Si, Item, U, Fut, E> (With<Si, Item, U, Fut, (U) -> Fut>).startSend(item: U): Result<Unit, E> where Si : Sink<Item>, Fut : Future<Result<Item, E>> {
    val thisRef = this.project()
    check(thisRef.state == null)
    thisRef.state.set((thisRef.f)(item))
    return ok(Unit)
}

public fun <Si, Item, U, Fut, E> (With<Si, Item, U, Fut, (U) -> Fut>).pollFlush(cx: Context): Poll<Result<Unit, E>> where Si : Sink<Item>, Fut : Future<Result<Item, E>> {
    when (val tryResult = ready(this.asMut().poll(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    ready(when (val tryResult = this.project().sink.pollFlush(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
    return Poll.Ready(ok(Unit))
}

public fun <Si, Item, U, Fut, E> (With<Si, Item, U, Fut, (U) -> Fut>).pollClose(cx: Context): Poll<Result<Unit, E>> where Si : Sink<Item>, Fut : Future<Result<Item, E>> {
    when (val tryResult = ready(this.asMut().poll(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    ready(when (val tryResult = this.project().sink.pollClose(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
    return Poll.Ready(ok(Unit))
}
