// port-lint: source sink/err_into.rs
package io.github.kotlinmania.futures.util.sink.errinto

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.sink.sinkMapErr
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

public fun <Si, E, Item> SinkErrInto.Companion.new(sink: Si): SinkErrInto<Si, Item, E> where Si : Sink<Item> = SinkErrInto(sink = sink.sinkMapErr(Into::into))

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <Si, E, Item> SinkErrInto<Si, Item, E>.getRef(): Si where Si : Sink<Item> = (this.sink).getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Si, E, Item> SinkErrInto<Si, Item, E>.getMut(): Si where Si : Sink<Item> = (this.sink).getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Si, E, Item> SinkErrInto<Si, Item, E>.getPinMut(): Pin<Si> where Si : Sink<Item> = this.project().sink.getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <Si, E, Item> SinkErrInto<Si, Item, E>.intoInner(): Si where Si : Sink<Item> = this.sink.intoInner()

public fun <Si, Item, E> SinkErrInto<Si, Item, E>.pollReady(cx: Context): Poll<Result<Unit, E>> where Si : Sink<Item> = this.project().sink.pollReady(cx)

public fun <Si, Item, E> SinkErrInto<Si, Item, E>.startSend(item: Item): Result<Unit, E> where Si : Sink<Item> = this.project().sink.startSend(item)

public fun <Si, Item, E> SinkErrInto<Si, Item, E>.pollFlush(cx: Context): Poll<Result<Unit, E>> where Si : Sink<Item> = this.project().sink.pollFlush(cx)

public fun <Si, Item, E> SinkErrInto<Si, Item, E>.pollClose(cx: Context): Poll<Result<Unit, E>> where Si : Sink<Item> = this.project().sink.pollClose(cx)

// Forwarding impl of Stream from the underlying sink
public fun <S, Item, E> SinkErrInto<S, Item, E>.pollNext(cx: Context): Poll<Item?> where S : Sink<Item>, S : Stream = this.project().sink.pollNext(cx)

public fun <S, Item, E> SinkErrInto<S, Item, E>.sizeHint(): Pair<Int, Int?> where S : Sink<Item>, S : Stream = this.sink.sizeHint()

public fun <S, Item, E> SinkErrInto<S, Item, E>.isTerminated(): Boolean where S : Sink<Item>, S : FusedStream = this.sink.isTerminated()
