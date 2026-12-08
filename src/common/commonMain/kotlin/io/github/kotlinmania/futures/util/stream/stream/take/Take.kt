// port-lint: source stream/stream/take.rs
package io.github.kotlinmania.futures.util.stream.stream.take

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.cmp.min
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <St : Stream> Take.Companion.new(stream: St, n: Int): Take<St> = Take(stream = stream, remaining = n)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St : Stream> Take<St>.getRef(): St = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> Take<St>.getMut(): kotlin.reflect.KMutableProperty0<St> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> Take<St>.getPinMut(): Pin<St> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St : Stream> Take<St>.intoInner(): St = this.stream

public fun <St> Take<St>.pollNext(cx: Context): Poll<Item?> where St : Stream =
    if (this.remaining == 0) {
        Poll.Ready(null)
    } else {
        val thisRef = this.project()
        val next = ready(thisRef.stream.pollNext(cx))
        if (next != null) {
            thisRef.remaining -= 1
        } else {
            thisRef.remaining = 0
        }
        Poll.Ready(next)
    }

public fun <St> Take<St>.sizeHint(): Pair<Int, Int?> where St : Stream {
    if (this.remaining == 0) {
        return Pair(0, 0)
    }
    val (lower, upper) = this.stream.sizeHint()
    val lower1 = min(lower, this.remaining)
    val upper1 =
        when {
            upper != null && upper < this.remaining -> {
                val x = upper
                x
            }
            else -> this.remaining
        }
    return Pair(lower1, upper1)
}

public fun <St> Take<St>.isTerminated(): Boolean where St : FusedStream = this.remaining == 0 || this.stream.isTerminated()
