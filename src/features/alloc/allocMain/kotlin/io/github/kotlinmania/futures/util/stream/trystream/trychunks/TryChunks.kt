// port-lint: source stream/try_stream/try_chunks.rs
package io.github.kotlinmania.futures.util.stream.trystream.trychunks

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.stream.trystream.intostream.IntoStream
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.withCapacity
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.mem.replace
import io.github.kotlinmania.rustlang.core.mem.take
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.saturatingAdd
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public typealias Item<St> = Result<Vec<St.Ok, Global>, TryChunksStreamError<St>>

public fun <St : TryStream> TryChunks.Companion.new(stream: St, capacity: Int): TryChunks<St> {
    check(capacity > 0)
    return TryChunks(stream = IntoStream.new(stream).fuse(), items = Vec.withCapacity(capacity), cap = capacity)
}

public fun <St : TryStream> TryChunks<St>.take(): Vec<Ok, Global> {
    val cap = this.cap
    return replace(this.project().items, Vec.withCapacity(cap))
}

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St : TryStream> TryChunks<St>.getRef(): St = (this.stream).getRef().getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : TryStream> TryChunks<St>.getMut(): St = (this.stream).getMut().getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : TryStream> TryChunks<St>.getPinMut(): Pin<St> = this.project().stream.getPinMut().getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St : TryStream> TryChunks<St>.intoInner(): St = this.stream.intoInner().intoInner()

public typealias TryChunksStreamError<St> = TryChunksError<Ok, Error>

public fun <St : TryStream> TryChunks<St>.pollNext(cx: Context): Poll<Result<Vec<Ok, Global>, TryChunksStreamError<St>>?> {
    val thisRef = this.asMut().project()
    while (true) {
        when (val matchVal = ready(thisRef.stream.asMut().tryPollNext(cx))) {
            // Since the underlying stream ran out of values, return what we
            // have buffered, if we have anything.
            null -> {
                val last =
                    if (thisRef.items.isEmpty()) {
                        null
                    } else {
                        val fullBuf = take(thisRef.items)
                        fullBuf
                    }
                return Poll.Ready(last.map({ Result.Ok(it) }))
            }
            // Push the item into the buffer and check whether it is full.
            // If so, replace our buffer with a new and empty one and return
            // the full one.
            else -> {
                val item = matchVal
                when (item) { is Result.Ok -> {
                    val item1 = item.okValue()
                    thisRef.items.push(item1)
                    if (thisRef.items.len() >= thisRef.cap) {
                        return Poll.Ready(ok(this.take()))
                    }
                }; is Result.Err -> {
                    val e = item.errValue()
                    return Poll.Ready(err(TryChunksError(this.take(), e)))
                } }
            }
        }
    }
}

public fun <St : TryStream> TryChunks<St>.sizeHint(): Pair<Int, Int?> {
    val chunkLen = (if (!this.items.isEmpty()) 1 else 0)
    val (lower, upper) = this.stream.sizeHint()
    val lower1 = (lower / this.cap).saturatingAdd(chunkLen)
    val upper1 =
        when (upper) {
            null -> null
            else -> {
                val x = upper
                x.checkedAdd(chunkLen)
            }
        }
    return Pair(lower1, upper1)
}

public fun <St> TryChunks<St>.isTerminated(): Boolean where St : TryStream, St : FusedStream = this.stream.isTerminated() && this.items.isEmpty()

/**
 * Error indicating, that while chunk was collected inner stream produced an error.
 *
 * Contains all items that were collected before an error occurred, and the stream error itself.
 */
public open class TryChunksError<T, E> internal constructor(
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
        ): TryChunksError<T, E> = TryChunksError<T, E>(
            field0CtorArg = field0,
            field1 = field1,
        )
    }
}
