// port-lint: source stream/stream/ready_chunks.rs
package io.github.kotlinmania.futures.util.stream.stream.readychunks

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public typealias Item<St> = Vec<St.Item, Global>

public fun <St : Stream> ReadyChunks.Companion.new(stream: St, capacity: Int): ReadyChunks<St> {
    check(capacity > 0)
    return ReadyChunks(stream = stream.fuse(), cap = capacity)
}

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St : Stream> ReadyChunks<St>.getRef(): St = (this.stream).getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> ReadyChunks<St>.getMut(): St = (this.stream).getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> ReadyChunks<St>.getPinMut(): Pin<St> = this.project().stream.getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St : Stream> ReadyChunks<St>.intoInner(): St = this.stream.intoInner()

public fun <St : Stream> ReadyChunks<St>.pollNext(cx: Context): Poll<Vec<Item, Global>?> {
    val thisRef = this.project()
    val items: Vec<Item, Global> = Vec.new()
    while (true) {
        run {
            val matchVal = thisRef.stream.asMut().pollNext(cx)
            when {
                // Flush all collected data if underlying stream doesn't contain
                // more ready values
                matchVal is Poll.Pending -> {
                    return if (items.isEmpty()) {
                        Poll.Pending()
                    } else {
                        Poll.Ready(items)
                    }
                }
                // Push the ready item into the buffer and check whether it is full.
                // If so, replace our buffer with a new and empty one and return
                // the full one.
                matchVal is Poll.Ready && matchVal.value != null -> {
                    val item = matchVal.value!!
                    if (items.isEmpty()) {
                        items.reserve(thisRef.cap)
                    }
                    items.push(item)
                    if (items.len() >= thisRef.cap) {
                        return Poll.Ready(items)
                    }
                }
                // Since the underlying stream ran out of values, return what we
                // have buffered, if we have anything.
                matchVal is Poll.Ready && matchVal.value == null -> {
                    val last =
                        if (items.isEmpty()) {
                            null
                        } else {
                            items
                        }
                    return Poll.Ready(last)
                }
                else -> error("unreachable")
            }
        }
    }
}

public fun <St : Stream> ReadyChunks<St>.sizeHint(): Pair<Int, Int?> {
    val (lower, upper) = this.stream.sizeHint()
    val lower1 = lower / this.cap
    return Pair(lower1, upper)
}

public fun <St : Stream> ReadyChunks<St>.isTerminated(): Boolean = this.stream.isTerminated()
