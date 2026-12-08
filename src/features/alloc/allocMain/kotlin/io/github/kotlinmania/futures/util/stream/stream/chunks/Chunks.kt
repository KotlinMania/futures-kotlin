// port-lint: source stream/stream/chunks.rs
package io.github.kotlinmania.futures.util.stream.stream.chunks

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.stream.stream.fuse.Fuse
import io.github.kotlinmania.futures.util.stream.stream.fuse.new
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.withCapacity
import io.github.kotlinmania.rustlang.core.mem.replace
import io.github.kotlinmania.rustlang.core.mem.take
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.saturatingAdd
import io.github.kotlinmania.rustlang.core.option.Option
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public typealias Item<St> = Vec<St.Item, Global>

public fun <St : Stream> Chunks.Companion.new(stream: St, capacity: Int): Chunks<St> {
    check(capacity > 0)
    return Chunks(stream = Fuse.new(stream), items = Vec.withCapacity(capacity), cap = capacity)
}

public fun <St : Stream> Chunks<St>.take(): Vec<Item, Global> {
    val cap = this.cap
    return replace(this.project().items, Vec.withCapacity(cap))
}

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St : Stream> Chunks<St>.getRef(): St = (this.stream).getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> Chunks<St>.getMut(): St = (this.stream).getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> Chunks<St>.getPinMut(): Pin<St> = this.project().stream.getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St : Stream> Chunks<St>.intoInner(): St = this.stream.intoInner()

public fun <St : Stream> Chunks<St>.pollNext(cx: Context): Poll<Vec<Item, Global>?> {
    val thisRef = this.asMut().project()
    while (true) {
        when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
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
                return Poll.Ready(last)
            }
            // Push the item into the buffer and check whether it is full.
            // If so, replace our buffer with a new and empty one and return
            // the full one.
            else -> {
                val item = matchVal
                thisRef.items.push(item)
                if (thisRef.items.len() >= thisRef.cap) {
                    return Poll.Ready(Option.Some<Vec<Item, Global>>(this.take()))
                }
            }
        }
    }
}

public fun <St : Stream> Chunks<St>.sizeHint(): Pair<Int, Int?> {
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

public fun <St : FusedStream> Chunks<St>.isTerminated(): Boolean = this.stream.isTerminated() && this.items.isEmpty()
