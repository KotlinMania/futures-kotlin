// port-lint: source stream/select.rs
package io.github.kotlinmania.futures.util.stream.select

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.futures.util.stream.selectwithstrategy.PollNext
import io.github.kotlinmania.futures.util.stream.selectwithstrategy.selectWithStrategy
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getMut

/**
 * This function will attempt to pull items from both streams. Each
 * stream will be polled in a round-robin fashion, and whenever a stream is
 * ready to yield an item that item is yielded.
 *
 * After one of the two input streams completes, the remaining one will be
 * polled exclusively. The returned stream completes when both input
 * streams have completed.
 *
 * Note that this function consumes both streams and returns a wrapped
 * version of them.
 *
 * ## Examples
 *
 * ```kotlin
 * import futures.stream.StreamExt
 * import futures.stream.repeat
 * import futures.stream.select
 *
 * val left = repeat(1)
 * val right = repeat(2)
 * var out = select(left, right)
 * for (unused in 0 until 100) {
 *     // We should be alternating.
 *     check(1 == out.selectNextSome())
 *     check(2 == out.selectNextSome())
 * }
 * ```
 */
public fun <St1, St2> select(stream1: St1, stream2: St2): Select<St1, St2> where St1 : Stream, St2 : Stream<Item> {
    fun roundRobin(last: PollNext): PollNext = last.toggle()
    return assertStream<Any?>(Select(inner = selectWithStrategy(stream1, stream2, ::roundRobin)))
}

/**
 * Acquires a reference to the underlying streams that this combinator is
 * pulling from.
 */
public fun <St1, St2> Select<St1, St2>.getRef(): Pair<St1, St2> = this.inner.getRef()

/**
 * Acquires a mutable reference to the underlying streams that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * stream which may otherwise confuse this combinator.
 */
public fun <St1, St2> Select<St1, St2>.getMut(): Pair<St1, St2> = this.inner.getMut()

/**
 * Acquires a pinned mutable reference to the underlying streams that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * stream which may otherwise confuse this combinator.
 */
public fun <St1, St2> Select<St1, St2>.getPinMut(): Pair<Pin<St1>, Pin<St2>> {
    val thisRef = this.project()
    return thisRef.inner.getPinMut()
}

/**
 * Consumes this combinator, returning the underlying streams.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St1, St2> Select<St1, St2>.intoInner(): Pair<St1, St2> = this.inner.intoInner()

public fun <St1, St2> Select<St1, St2>.isTerminated(): Boolean where St1 : Stream, St2 : Stream<Item> = this.inner.isTerminated()

public fun <St1, St2> Select<St1, St2>.pollNext(cx: Context): Poll<Item?> where St1 : Stream, St2 : Stream<Item> {
    val thisRef = this.project()
    return thisRef.inner.pollNext(cx)
}
