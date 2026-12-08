// port-lint: source stream/try_stream/into_stream.rs
package io.github.kotlinmania.futures.util.stream.trystream.intostream

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public typealias Item<St> = Result<St.Ok, St.Error>

public fun <St> IntoStream.Companion.new(stream: St): IntoStream<St> = IntoStream(stream = stream)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St> IntoStream<St>.getRef(): St = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> IntoStream<St>.getMut(): kotlin.reflect.KMutableProperty0<St> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> IntoStream<St>.getPinMut(): Pin<St> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St> IntoStream<St>.intoInner(): St = this.stream

public fun <St> IntoStream<St>.isTerminated(): Boolean where St : TryStream, St : FusedStream = this.stream.isTerminated()

public fun <St : TryStream> IntoStream<St>.pollNext(cx: Context): Poll<Result<Ok, Error>?> = this.project().stream.tryPollNext(cx)

public fun <St : TryStream> IntoStream<St>.sizeHint(): Pair<Int, Int?> = this.stream.sizeHint()
