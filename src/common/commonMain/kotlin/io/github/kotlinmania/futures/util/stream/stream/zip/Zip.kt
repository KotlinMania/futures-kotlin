// port-lint: source stream/stream/zip.rs
package io.github.kotlinmania.futures.util.stream.stream.zip

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.stream.fuse.isDone
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.cmp.min
import io.github.kotlinmania.rustlang.core.convert.num.from
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.saturatingAdd
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getMut

public typealias Item<St1, St2> = Pair<St1.Item, St2.Item>

public fun <St1 : Stream, St2 : Stream> Zip.Companion.new(stream1: St1, stream2: St2): Zip<St1, St2> = Zip(stream1 = stream1.fuse(), stream2 = stream2.fuse(), queued1 = null, queued2 = null)

/**
 * Acquires a reference to the underlying streams that this combinator is
 * pulling from.
 */
public fun <St1 : Stream, St2 : Stream> Zip<St1, St2>.getRef(): Pair<St1, St2> = Pair(this.stream1.getRef(), this.stream2.getRef())

/**
 * Acquires a mutable reference to the underlying streams that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * stream which may otherwise confuse this combinator.
 */
public fun <St1 : Stream, St2 : Stream> Zip<St1, St2>.getMut(): Pair<St1, St2> = Pair(this.stream1.getMut(), this.stream2.getMut())

/**
 * Acquires a pinned mutable reference to the underlying streams that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * stream which may otherwise confuse this combinator.
 */
public fun <St1 : Stream, St2 : Stream> Zip<St1, St2>.getPinMut(): Pair<Pin<St1>, Pin<St2>> {
    val thisRef = this.project()
    return Pair(thisRef.stream1.getPinMut(), thisRef.stream2.getPinMut())
}

/**
 * Consumes this combinator, returning the underlying streams.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St1 : Stream, St2 : Stream> Zip<St1, St2>.intoInner(): Pair<St1, St2> = Pair(this.stream1.intoInner(), this.stream2.intoInner())

public fun <St1, St2> Zip<St1, St2>.isTerminated(): Boolean where St1 : Stream, St2 : Stream = this.stream1.isTerminated() && this.stream2.isTerminated()

public fun <St1, St2> Zip<St1, St2>.pollNext(cx: Context): Poll<Pair<Item, Item>?> where St1 : Stream, St2 : Stream {
    val thisRef = this.project()
    if (thisRef.queued1 == null) {
        run {
            val matchVal = thisRef.stream1.asMut().pollNext(cx)
            when {
                matchVal is Poll.Ready && matchVal.value != null -> {
                    val item1 = matchVal.value!!
                    thisRef.queued1 = item1
                }
                matchVal is Poll.Ready && matchVal.value == null -> {}
                else -> {}
            }
        }
    }
    if (thisRef.queued2 == null) {
        run {
            val matchVal1 = thisRef.stream2.asMut().pollNext(cx)
            when {
                matchVal1 is Poll.Ready && matchVal1.value != null -> {
                    val item2 = matchVal1.value!!
                    thisRef.queued2 = item2
                }
                matchVal1 is Poll.Ready && matchVal1.value == null -> {}
                else -> {}
            }
        }
    }
    return if (thisRef.queued1 != null && thisRef.queued2 != null) {
        val pair = Pair(thisRef.queued1.take()!!, thisRef.queued2.take()!!)
        Poll.Ready(pair)
    } else if (thisRef.stream1.isDone() || thisRef.stream2.isDone()) {
        Poll.Ready(null)
    } else {
        Poll.Pending
    }
}

public fun <St1, St2> Zip<St1, St2>.sizeHint(): Pair<Int, Int?> where St1 : Stream, St2 : Stream {
    val queued1Len = Int.from(this.queued1 != null)
    val queued2Len = Int.from(this.queued2 != null)
    val (stream1Lower, stream1Upper) = this.stream1.sizeHint()
    val (stream2Lower, stream2Upper) = this.stream2.sizeHint()
    val stream1Lower1 = stream1Lower.saturatingAdd(queued1Len)
    val stream2Lower1 = stream2Lower.saturatingAdd(queued2Len)
    val lower = min(stream1Lower1, stream2Lower1)
    val upper =
        run {
            val matchVal = Pair(stream1Upper, stream2Upper)
            when {
                matchVal.first != null && matchVal.second != null -> {
                    val x = matchVal.first!!
                    val y = matchVal.second!!
                    val x1 = x.saturatingAdd(queued1Len)
                    val y1 = y.saturatingAdd(queued2Len)
                    min(x1, y1)
                }
                matchVal.first != null && matchVal.second == null -> {
                    val x2 = matchVal.first!!
                    x2.checkedAdd(queued1Len)
                }
                matchVal.first == null && matchVal.second != null -> {
                    val y2 = matchVal.second!!
                    y2.checkedAdd(queued2Len)
                }
                else -> null
            }
        }
    return Pair(lower, upper)
}
