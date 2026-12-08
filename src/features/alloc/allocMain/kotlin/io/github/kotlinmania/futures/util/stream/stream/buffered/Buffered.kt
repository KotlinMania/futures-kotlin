// port-lint: source stream/stream/buffered.rs
package io.github.kotlinmania.futures.util.stream.stream.buffered

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.stream.futuresordered.FuturesOrdered
import io.github.kotlinmania.futures.util.stream.stream.fuse.Fuse
import io.github.kotlinmania.futures.util.stream.stream.fuse.isDone
import io.github.kotlinmania.futures.util.stream.stream.fuse.new
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.saturatingAdd
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public typealias Item = Output

public fun <Output, St> Buffered<St>.fmt(f: StringBuilder): Result<Unit, Error> where St : Stream = run { DebugStruct(f, "Buffered").field("stream", this.stream).field("in_progress_queue", this.inProgressQueue).field("max", this.max).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <Output, St> Buffered.Companion.new(stream: St, n: Int): Buffered<St> where St : Stream = Buffered(stream = Fuse.new(stream), inProgressQueue = FuturesOrdered.new(), max = n)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <Output, St> Buffered<St>.getRef(): St where St : Stream = (this.stream).getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Output, St> Buffered<St>.getMut(): St where St : Stream = (this.stream).getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Output, St> Buffered<St>.getPinMut(): Pin<St> where St : Stream = this.project().stream.getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <Output, St> Buffered<St>.intoInner(): St where St : Stream = this.stream.intoInner()

public fun <Output, St> Buffered<St>.pollNext(cx: Context): Poll<Output?> where St : Stream {
    val thisRef = this.project()
    // First up, try to spawn off as many futures as possible by filling up
    // our queue of futures.
    while (thisRef.inProgressQueue.len() < thisRef.max) {
        run {
            val matchVal = thisRef.stream.asMut().pollNext(cx)
            when {
                matchVal is Poll.Ready && matchVal.value != null -> {
                    val fut = matchVal.value!!
                    thisRef.inProgressQueue.addLast(fut)
                }
                matchVal is Poll.Ready && matchVal.value == null -> { break }
                else -> { break }
            }
        }
    }
    // Attempt to pull the next value from the inProgressQueue
    val res = thisRef.inProgressQueue.pollNextUnpin(cx)
    when (val matchVal1 = ready(res)) {
        null -> {}
        else -> {
            val value = matchVal1
            return Poll.Ready(value)
        }
    }
    // If more values are still coming from the stream, we're not done yet
    return if (thisRef.stream.isDone()) {
        Poll.Ready(null)
    } else {
        Poll.Pending()
    }
}

public fun <Output, St> Buffered<St>.sizeHint(): Pair<Int, Int?> where St : Stream {
    val queueLen = this.inProgressQueue.len()
    val (lower, upper) = this.stream.sizeHint()
    val lower1 = lower.saturatingAdd(queueLen)
    val upper1 =
        when (upper) {
            null -> null
            else -> {
                val x = upper
                x.checkedAdd(queueLen)
            }
        }
    return Pair(lower1, upper1)
}

public fun <Output, St> Buffered<St>.isTerminated(): Boolean where St : Stream = this.stream.isDone() && this.inProgressQueue.isTerminated()
