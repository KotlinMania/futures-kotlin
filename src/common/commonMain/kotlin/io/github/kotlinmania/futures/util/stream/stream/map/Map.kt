// port-lint: source stream/stream/map.rs
package io.github.kotlinmania.futures.util.stream.stream.map

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.fns.FnMut1
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <St, F> Map<St, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Map").field("stream", this.stream).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, F> new(stream: St, f: F): Map<St, F> = Map(stream = stream, f = f)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, F> Map<St, F>.getRef(): St = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, F> Map<St, F>.getMut(): kotlin.reflect.KMutableProperty0<St> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, F> Map<St, F>.getPinMut(): Pin<St> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, F> Map<St, F>.intoInner(): St = this.stream

public fun <Output, St, F> Map<St, F>.isTerminated(): Boolean where St : FusedStream, F : FnMut1<Item, Output> = this.stream.isTerminated()

public fun <Output, St, F> Map<St, F>.pollNext(cx: Context): Poll<Output?> where St : Stream, F : FnMut1<Item, Output> {
    val thisRef = this.project()
    val res = ready(thisRef.stream.asMut().pollNext(cx))
    return Poll.Ready(res.map({ x -> thisRef.f.callMut(x) }))
}

public fun <Output, St, F> Map<St, F>.sizeHint(): Pair<Int, Int?> where St : Stream, F : FnMut1<Item, Output> = this.stream.sizeHint()
