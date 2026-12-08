// port-lint: source sink/buffer.rs
package io.github.kotlinmania.futures.util.sink.buffer

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public fun <Si : Sink<Item>, Item> Buffer.Companion.new(sink: Si, capacity: Int): Buffer<Si, Item> = Buffer(sink = sink, buf = VecDeque.withCapacity(capacity), capacity = capacity)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <Si : Sink<Item>, Item> Buffer<Si, Item>.getRef(): Si = (this.sink)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Si : Sink<Item>, Item> Buffer<Si, Item>.getMut(): kotlin.reflect.KMutableProperty0<Si> {
    return this::sink
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Si : Sink<Item>, Item> Buffer<Si, Item>.getPinMut(): Pin<Si> = this.project().sink

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <Si : Sink<Item>, Item> Buffer<Si, Item>.intoInner(): Si = this.sink

public fun <Si : Sink<Item>, Item> Buffer<Si, Item>.tryEmptyBuffer(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this.project()
    when (val tryResult = ready(thisRef.sink.asMut().pollReady(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    while (true) {
        val matchVal = thisRef.buf.removeFirstOrNull()
        if (matchVal == null) break
        val item = matchVal
        when (val tryResult = thisRef.sink.asMut().startSend(item)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        if (!thisRef.buf.isEmpty()) {
            when (val tryResult = ready(thisRef.sink.asMut().pollReady(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        }
    }
    return Poll.Ready(ok(Unit))
}

// Forwarding impl of Stream from the underlying sink
public fun <S, Item> Buffer<S, Item>.pollNext(cx: Context): Poll<Item?> where S : Sink<Item>, S : Stream = this.project().sink.pollNext(cx)

public fun <S, Item> Buffer<S, Item>.sizeHint(): Pair<Int, Int?> where S : Sink<Item>, S : Stream = this.sink.sizeHint()

public fun <S, Item> Buffer<S, Item>.isTerminated(): Boolean where S : Sink<Item>, S : FusedStream = this.sink.isTerminated()

public fun <Si : Sink<Item>, Item> Buffer<Si, Item>.pollReady(cx: Context): Poll<Result<Unit, Error>> {
    if (this.capacity == 0) {
        return this.project().sink.pollReady(cx)
    }
    when (val tryResult = this.asMut().tryEmptyBuffer(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return if (this.buf.len() >= this.capacity) {
        Poll.Pending()
    } else {
        Poll.Ready(ok(Unit))
    }
}

public fun <Si : Sink<Item>, Item> Buffer<Si, Item>.startSend(item: Item): Result<Unit, Error> =
    if (this.capacity == 0) {
        this.project().sink.startSend(item)
    } else {
        this.project().buf.addLast(item)
        ok(Unit)
    }

public fun <Si : Sink<Item>, Item> Buffer<Si, Item>.pollFlush(cx: Context): Poll<Result<Unit, Error>> {
    when (val tryResult = ready(this.asMut().tryEmptyBuffer(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    check(this.buf.isEmpty())
    return this.project().sink.pollFlush(cx)
}

public fun <Si : Sink<Item>, Item> Buffer<Si, Item>.pollClose(cx: Context): Poll<Result<Unit, Error>> {
    when (val tryResult = ready(this.asMut().tryEmptyBuffer(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    check(this.buf.isEmpty())
    return this.project().sink.pollClose(cx)
}
