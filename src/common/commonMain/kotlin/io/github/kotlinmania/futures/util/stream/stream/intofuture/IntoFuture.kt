// port-lint: source stream/stream/into_future.rs
package io.github.kotlinmania.futures.util.stream.stream.intofuture

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getMut

/**
 * Future for the [`intoFuture`](StreamExt.intoFuture) method.
 */
public open class StreamFuture<St>(
    public var stream: St?,
) {
    public companion object {
        public fun <St : Stream> new(stream: St): StreamFuture<St> = StreamFuture(stream = stream)
    }
}

/**
 * Acquires a reference to the underlying stream that this combinator is
 * pulling from.
 *
 * This method returns an `Option` to account for the fact that `StreamFuture`s
 * implementation of `Future.poll` consumes the underlying stream during polling
 * in order to return it to the caller of `Future.poll` if the stream yielded
 * an element.
 */
public fun <St : Stream> StreamFuture<St>.getRef(): St? = this.stream

/**
 * Acquires a mutable reference to the underlying stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * stream which may otherwise confuse this combinator.
 *
 * This method returns an `Option` to account for the fact that `StreamFuture`s
 * implementation of `Future.poll` consumes the underlying stream during polling
 * in order to return it to the caller of `Future.poll` if the stream yielded
 * an element.
 */
public fun <St : Stream> StreamFuture<St>.getMut(): St? = this.stream

/**
 * Acquires a pinned mutable reference to the underlying stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * stream which may otherwise confuse this combinator.
 *
 * This method returns an `Option` to account for the fact that `StreamFuture`s
 * implementation of `Future.poll` consumes the underlying stream during polling
 * in order to return it to the caller of `Future.poll` if the stream yielded
 * an element.
 */
public fun <St : Stream> StreamFuture<St>.getPinMut(): Pin<St>? = this.getMut()!!.stream.asMut().map({ Pin.new(it) })

/**
 * Consumes this combinator, returning the underlying stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 *
 * This method returns an `Option` to account for the fact that `StreamFuture`s
 * implementation of `Future.poll` consumes the underlying stream during polling
 * in order to return it to the caller of `Future.poll` if the stream yielded
 * an element.
 */
public fun <St : Stream> StreamFuture<St>.intoInner(): St? = this.stream

public fun <St : Stream> StreamFuture<St>.isTerminated(): Boolean = this.stream == null

public fun <St : Stream> StreamFuture<St>.poll(cx: Context): Poll<Pair<Item?, St>> {
    val item = run {
        val s = (this.stream ?: error("polling StreamFuture twice"))
        ready(s.pollNextUnpin(cx))
    }
    val stream = (this.stream.also { this.stream = null })!!
    return Poll.Ready(Pair(item, stream))
}
