// port-lint: source sink/with_flat_map.rs
package io.github.kotlinmania.futures.util.sink.withflatmap

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <Si, Item, U, St, F> WithFlatMap<Si, Item, U, St, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "WithFlatMap").field("sink", this.sink).field("stream", this.stream).field("buffer", this.buffer).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <Si, Item, U, St> WithFlatMap.Companion.new(sink: Si, f: (U) -> St): WithFlatMap<Si, Item, U, St, (U) -> St> where Si : Sink<Item>, St : Stream<Result<Item, Error>> = WithFlatMap(sink = sink, f = f, stream = null, buffer = null, marker = PhantomData())

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <Si, Item, U, St> (WithFlatMap<Si, Item, U, St, (U) -> St>).getRef(): Si where Si : Sink<Item>, St : Stream<Result<Item, Error>> = (this.sink)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Si, Item, U, St> (WithFlatMap<Si, Item, U, St, (U) -> St>).getMut(): kotlin.reflect.KMutableProperty0<Si> where Si : Sink<Item>, St : Stream<Result<Item, Error>> {
    return this::sink
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Si, Item, U, St> (WithFlatMap<Si, Item, U, St, (U) -> St>).getPinMut(): Pin<Si> where Si : Sink<Item>, St : Stream<Result<Item, Error>> = this.project().sink

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <Si, Item, U, St> (WithFlatMap<Si, Item, U, St, (U) -> St>).intoInner(): Si where Si : Sink<Item>, St : Stream<Result<Item, Error>> = this.sink

public fun <Si, Item, U, St> (WithFlatMap<Si, Item, U, St, (U) -> St>).tryEmptyStream(cx: Context): Poll<Result<Unit, Error>> where Si : Sink<Item>, St : Stream<Result<Item, Error>> {
    val thisRef = this.project()
    if (thisRef.buffer != null) {
        when (val tryResult = ready(thisRef.sink.asMut().pollReady(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        val item = thisRef.buffer.take()!!
        when (val tryResult = thisRef.sink.asMut().startSend(item)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    }
    when (val matchVal = thisRef.stream.asMut().asPinMut()) {
        null -> {}
        else -> {
            val someStream = matchVal
            while (true) {
                val matchVal1 = ready(when (val tryResult = someStream.asMut().pollNext(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
                if (matchVal1 == null) break
                val item1 = matchVal1
                when (when (val tryResult = thisRef.sink.asMut().pollReady(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }) {
                    is Poll.Ready -> when (val tryResult = thisRef.sink.asMut().startSend(item1)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                    Poll.Pending -> {
                        thisRef.buffer = item1
                        return Poll.Pending
                    }
                }
            }
        }
    }
    thisRef.stream.set(null)
    return Poll.Ready(ok(Unit))
}

// Forwarding impl of Stream from the underlying sink
public fun <S, Item, U, St> (WithFlatMap<S, Item, U, St, (U) -> St>).pollNext(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Item?> where S : Stream, S : Sink<Item>, St : Stream<Result<Item, Error>> = this.project().sink.pollNext(cx)

public fun <S, Item, U, St> (WithFlatMap<S, Item, U, St, (U) -> St>).sizeHint(): Pair<Int, Int?> where S : Stream, S : Sink<Item>, St : Stream<Result<Item, Error>> = this.sink.sizeHint()

public fun <S, Item, U, St> (WithFlatMap<S, Item, U, St, (U) -> St>).isTerminated(): Boolean where S : FusedStream, S : Sink<Item>, St : Stream<Result<Item, Error>> = this.sink.isTerminated()

public fun <Si, Item, U, St> (WithFlatMap<Si, Item, U, St, (U) -> St>).pollReady(cx: Context): Poll<Result<Unit, Error>> where Si : Sink<Item>, St : Stream<Result<Item, Error>> = this.tryEmptyStream(cx)

public fun <Si, Item, U, St> (WithFlatMap<Si, Item, U, St, (U) -> St>).startSend(item: U): Result<Unit, Error> where Si : Sink<Item>, St : Stream<Result<Item, Error>> {
    val thisRef = this.project()
    check(thisRef.stream == null)
    thisRef.stream.set((thisRef.f)(item))
    return ok(Unit)
}

public fun <Si, Item, U, St> (WithFlatMap<Si, Item, U, St, (U) -> St>).pollFlush(cx: Context): Poll<Result<Unit, Error>> where Si : Sink<Item>, St : Stream<Result<Item, Error>> {
    ready(when (val tryResult = this.asMut().tryEmptyStream(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
    return this.project().sink.pollFlush(cx)
}

public fun <Si, Item, U, St> (WithFlatMap<Si, Item, U, St, (U) -> St>).pollClose(cx: Context): Poll<Result<Unit, Error>> where Si : Sink<Item>, St : Stream<Result<Item, Error>> {
    ready(when (val tryResult = this.asMut().tryEmptyStream(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
    return this.project().sink.pollClose(cx)
}
