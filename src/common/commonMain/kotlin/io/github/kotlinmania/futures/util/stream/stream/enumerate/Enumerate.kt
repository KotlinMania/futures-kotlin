// port-lint: source stream/stream/enumerate.rs
package io.github.kotlinmania.futures.util.stream.stream.enumerate

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getMut

public typealias Item<St> = Pair<Int, St.Item>

public fun <St : Stream> Enumerate.Companion.new(stream: St): Enumerate<St> = Enumerate(stream = stream, count = 0)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St : Stream> Enumerate<St>.getRef(): St = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> Enumerate<St>.getMut(): kotlin.reflect.KMutableProperty0<St> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> Enumerate<St>.getPinMut(): Pin<St> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St : Stream> Enumerate<St>.intoInner(): St = this.stream

public fun <St> Enumerate<St>.isTerminated(): Boolean where St : Stream, St : FusedStream = this.stream.isTerminated()

public fun <St : Stream> Enumerate<St>.pollNext(cx: Context): Poll<Pair<Int, Item>?> {
    val thisRef = this.project()
    return when (val matchVal = ready(thisRef.stream.pollNext(cx))) {
        null -> Poll.Ready(null)
        else -> {
            val item = matchVal
            val prevCount = thisRef.count
            thisRef.count += 1
            Poll.Ready(Pair(prevCount, item))
        }
    }
}

public fun <St : Stream> Enumerate<St>.sizeHint(): Pair<Int, Int?> = this.stream.sizeHint()
