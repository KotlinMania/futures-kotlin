// port-lint: source stream/try_stream/try_buffer_unordered.rs
package io.github.kotlinmania.futures.util.stream.trystream.trybufferunordered

import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.futuresunordered.FuturesUnordered
import io.github.kotlinmania.futures.util.stream.stream.fuse.isDone
import io.github.kotlinmania.futures.util.stream.trystream.intostream.IntoStream
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public typealias Item<St> = Result<Ok, St.Error>

public fun <St> TryBufferUnordered.Companion.new(stream: St, n: Int): TryBufferUnordered<St> where St : TryStream = TryBufferUnordered(stream = IntoStream.new(stream).fuse(), inProgressQueue = FuturesUnordered.new(), max = n)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St> TryBufferUnordered<St>.getRef(): St where St : TryStream = (this.stream).getRef().getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> TryBufferUnordered<St>.getMut(): St where St : TryStream = (this.stream).getMut().getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> TryBufferUnordered<St>.getPinMut(): Pin<St> where St : TryStream = this.project().stream.getPinMut().getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St> TryBufferUnordered<St>.intoInner(): St where St : TryStream = this.stream.intoInner().intoInner()

public fun <St> TryBufferUnordered<St>.pollNext(cx: Context): Poll<Result<Ok, Error>?> where St : TryStream {
    val thisRef = this.project()
    // First up, try to spawn off as many futures as possible by filling up
    // our queue of futures. Propagate errors from the stream immediately.
    while (thisRef.inProgressQueue.len() < thisRef.max) {
        run {
            val matchVal = when (val tryResult = thisRef.stream.asMut().pollNext(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
            when {
                matchVal is Poll.Ready && matchVal.value != null -> {
                    val fut = matchVal.value!!
                    thisRef.inProgressQueue.push(fut.intoFuture())
                }
                matchVal is Poll.Ready && matchVal.value == null -> { break }
                else -> { break }
            }
        }
    }
    // Attempt to pull the next value from the inProgressQueue
    run {
        val matchVal1 = thisRef.inProgressQueue.pollNextUnpin(cx)
        when {
            matchVal1 is Poll.Pending -> {
                val x = matchVal1
                return x
            }
            matchVal1 is Poll.Ready && matchVal1.value != null -> {
                val x1 = matchVal1
                return x1
            }
            matchVal1 is Poll.Ready && matchVal1.value == null -> {}
            else -> error("unreachable")
        }
    }
    // If more values are still coming from the stream, we're not done yet
    return if (thisRef.stream.isDone()) {
        Poll.Ready(null)
    } else {
        Poll.Pending()
    }
}
