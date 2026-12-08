// port-lint: source stream/try_stream/try_ready_chunks.rs
package io.github.kotlinmania.futures.util.stream.trystream.tryreadychunks

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.stream.trystream.intostream.IntoStream
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public typealias Item<St> = Result<Vec<St.Ok, Global>, TryReadyChunksStreamError<St>>

public fun <St : TryStream> TryReadyChunks.Companion.new(stream: St, capacity: Int): TryReadyChunks<St> {
    check(capacity > 0)
    return TryReadyChunks(stream = IntoStream.new(stream).fuse(), cap = capacity)
}

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St : TryStream> TryReadyChunks<St>.getRef(): St = (this.stream).getRef().getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : TryStream> TryReadyChunks<St>.getMut(): St = (this.stream).getMut().getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : TryStream> TryReadyChunks<St>.getPinMut(): Pin<St> = this.project().stream.getPinMut().getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St : TryStream> TryReadyChunks<St>.intoInner(): St = this.stream.intoInner().intoInner()

public typealias TryReadyChunksStreamError<St> = TryReadyChunksError<Ok, Error>

public fun <St : TryStream> TryReadyChunks<St>.pollNext(cx: Context): Poll<Result<Vec<Ok, Global>, TryReadyChunksStreamError<St>>?> {
    val thisRef = this.asMut().project()
    val items: Vec<Ok, Global> = Vec.new()
    while (true) {
        run {
            val matchVal = thisRef.stream.asMut().pollNext(cx)
            when {
                // Flush all the collected data if the underlying stream doesn't
                // contain more ready values
                matchVal is Poll.Pending -> {
                    return if (items.isEmpty()) {
                        Poll.Pending()
                    } else {
                        Poll.Ready(ok(items))
                    }
                }
                // Push the ready item into the buffer and check whether it is full.
                // If so, return the buffer.
                matchVal is Poll.Ready && matchVal.value != null && matchVal.value is Result.Ok -> {
                    val item = (matchVal.value!!).okValue()
                    if (items.isEmpty()) {
                        items.reserveExact(thisRef.cap)
                    }
                    items.push(item)
                    if (items.len() >= thisRef.cap) {
                        return Poll.Ready(ok(items))
                    }
                }
                // Return the already collected items and the error.
                matchVal is Poll.Ready && matchVal.value != null && matchVal.value is Result.Err -> {
                    val e = (matchVal.value!!).errValue()
                    return Poll.Ready(err(TryReadyChunksError(items, e)))
                }
                // Since the underlying stream ran out of values, return what we
                // have buffered, if we have anything.
                matchVal is Poll.Ready && matchVal.value == null -> {
                    val last =
                        if (items.isEmpty()) {
                            null
                        } else {
                            ok(items)
                        }
                    return Poll.Ready(last)
                }
                else -> error("unreachable")
            }
        }
    }
}

public fun <St : TryStream> TryReadyChunks<St>.sizeHint(): Pair<Int, Int?> {
    val (lower, upper) = this.stream.sizeHint()
    val lower1 = lower / this.cap
    return Pair(lower1, upper)
}

public fun <St> TryReadyChunks<St>.isTerminated(): Boolean where St : TryStream, St : FusedStream = this.stream.isTerminated()

/**
 * Error indicating, that while chunk was collected inner stream produced an error.
 *
 * Contains all items that were collected before an error occurred, and the stream error itself.
 */
public open class TryReadyChunksError<T, E> internal constructor(
    field0CtorArg: Vec<T, Global>,
    public var field1: E,
) {
    public var field0: Vec<T, Global> = field0CtorArg
        internal set

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = this.field1.fmt(f)

    public open fun fmtDisplay(f: StringBuilder): Result<Unit, Error> = this.field1.fmt(f)

    public companion object {
        public operator fun <T, E> invoke(
            field0: Vec<T, Global>,
            field1: E,
        ): TryReadyChunksError<T, E> = TryReadyChunksError<T, E>(
            field0CtorArg = field0,
            field1 = field1,
        )
    }
}
