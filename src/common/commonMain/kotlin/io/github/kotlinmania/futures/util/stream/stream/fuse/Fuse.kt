// port-lint: source stream/stream/fuse.rs
package io.github.kotlinmania.futures.util.stream.stream.fuse

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <St> Fuse.Companion.new(stream: St): Fuse<St> = Fuse(stream = stream, done = false)

/**
 * Returns whether the underlying stream has finished or not.
 *
 * If this method returns `true`, then all future calls to poll are
 * guaranteed to return `None`. If this returns `false`, then the
 * underlying stream is still in use.
 */
public fun <St> Fuse<St>.isDone(): Boolean = this.done

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St> Fuse<St>.getRef(): St = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> Fuse<St>.getMut(): kotlin.reflect.KMutableProperty0<St> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> Fuse<St>.getPinMut(): Pin<St> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St> Fuse<St>.intoInner(): St = this.stream

public fun <S : Stream> Fuse<S>.isTerminated(): Boolean = this.done

public fun <S : Stream> Fuse<S>.pollNext(cx: Context): Poll<Item?> {
    val thisRef = this.project()
    if (thisRef.done) {
        return Poll.Ready(null)
    }
    val item = ready(thisRef.stream.pollNext(cx))
    if (item == null) {
        thisRef.done = true
    }
    return Poll.Ready(item)
}

public fun <S : Stream> Fuse<S>.sizeHint(): Pair<Int, Int?> =
    if (this.done) {
        Pair(0, 0)
    } else {
        this.stream.sizeHint()
    }
