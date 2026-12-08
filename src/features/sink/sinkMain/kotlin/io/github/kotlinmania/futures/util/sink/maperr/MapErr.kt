// port-lint: source sink/map_err.rs
package io.github.kotlinmania.futures.util.sink.maperr

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <Si, F> SinkMapErr.Companion.new(sink: Si, f: F): SinkMapErr<Si, F> = SinkMapErr(sink = sink, f = f)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <Si, F> SinkMapErr<Si, F>.getRef(): Si = (this.sink)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Si, F> SinkMapErr<Si, F>.getMut(): kotlin.reflect.KMutableProperty0<Si> {
    return this::sink
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Si, F> SinkMapErr<Si, F>.getPinMut(): Pin<Si> = this.project().sink

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <Si, F> SinkMapErr<Si, F>.intoInner(): Si = this.sink

public fun <Si, F> SinkMapErr<Si, F>.takeF(): F = (this.project().f.take() ?: error("polled MapErr after completion"))

public fun <Si, E, Item> (SinkMapErr<Si, (Error) -> E>).pollReady(cx: Context): Poll<Result<Unit, E>> where Si : Sink<Item> = this.asMut().project().sink.pollReady(cx).mapErr({ e -> this.asMut().takeF()(e) })

public fun <Si, E, Item> (SinkMapErr<Si, (Error) -> E>).startSend(item: Item): Result<Unit, E> where Si : Sink<Item> = this.asMut().project().sink.startSend(item).mapErr({ e -> this.asMut().takeF()(e) })

public fun <Si, E, Item> (SinkMapErr<Si, (Error) -> E>).pollFlush(cx: Context): Poll<Result<Unit, E>> where Si : Sink<Item> = this.asMut().project().sink.pollFlush(cx).mapErr({ e -> this.asMut().takeF()(e) })

public fun <Si, E, Item> (SinkMapErr<Si, (Error) -> E>).pollClose(cx: Context): Poll<Result<Unit, E>> where Si : Sink<Item> = this.asMut().project().sink.pollClose(cx).mapErr({ e -> this.asMut().takeF()(e) })

// Forwarding impl of Stream from the underlying sink
public fun <S : Stream, F> SinkMapErr<S, F>.pollNext(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Item?> = this.project().sink.pollNext(cx)

public fun <S : Stream, F> SinkMapErr<S, F>.sizeHint(): Pair<Int, Int?> = this.sink.sizeHint()

public fun <S : FusedStream, F> SinkMapErr<S, F>.isTerminated(): Boolean = this.sink.isTerminated()
