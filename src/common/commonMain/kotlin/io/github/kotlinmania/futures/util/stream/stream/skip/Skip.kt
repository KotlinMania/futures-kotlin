// port-lint: source stream/stream/skip.rs
package io.github.kotlinmania.futures.util.stream.stream.skip

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.num.saturatingSub
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <St : Stream> Skip.Companion.new(stream: St, n: Int): Skip<St> = Skip(stream = stream, remaining = n)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St : Stream> Skip<St>.getRef(): St = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> Skip<St>.getMut(): kotlin.reflect.KMutableProperty0<St> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> Skip<St>.getPinMut(): Pin<St> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St : Stream> Skip<St>.intoInner(): St = this.stream

public fun <St : FusedStream> Skip<St>.isTerminated(): Boolean = this.stream.isTerminated()

public fun <St : Stream> Skip<St>.pollNext(cx: Context): Poll<Item?> {
    val thisRef = this.project()
    while (thisRef.remaining > 0) {
        if (ready(thisRef.stream.asMut().pollNext(cx)) != null) {
            thisRef.remaining -= 1
        } else {
            return Poll.Ready(null)
        }
    }
    return thisRef.stream.pollNext(cx)
}

public fun <St : Stream> Skip<St>.sizeHint(): Pair<Int, Int?> {
    val (lower, upper) = this.stream.sizeHint()
    val lower1 = lower.saturatingSub(this.remaining)
    val upper1 = upper.map({ x -> x.saturatingSub(this.remaining) })
    return Pair(lower1, upper1)
}
