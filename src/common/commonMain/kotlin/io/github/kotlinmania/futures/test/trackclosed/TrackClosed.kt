// port-lint: source track_closed.rs
package io.github.kotlinmania.futures.test.trackclosed

import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

/**
 * Async wrapper that tracks whether it has been closed.
 *
 * See the `trackClosed` methods on:
 * * [`SinkTestExt`](sink.SinkTestExt.trackClosed)
 * * [`AsyncWriteTestExt`](io.AsyncWriteTestExt.trackClosed)
 */
public open class TrackClosed<T>(
    public var inner: T,
    public var closed: Boolean,
) {
    /**
     * Check whether this object has been closed.
     */
    public open fun isClosed(): Boolean = this.closed

    /**
     * Acquires a reference to the underlying object that this adaptor is
     * wrapping.
     */
    public open fun getRef(): T = this.inner

    /**
     * Acquires a mutable reference to the underlying object that this
     * adaptor is wrapping.
     */
    public open fun getMut(): kotlin.reflect.KMutableProperty0<T> {
        return this::inner
    }

    /**
     * Acquires a pinned mutable reference to the underlying object that
     * this adaptor is wrapping.
     */
    public open fun getPinMut(): Pin<T> = this.project().inner

    /**
     * Consumes this adaptor returning the underlying object.
     */
    public open fun intoInner(): T = this.inner

    public companion object {
        public fun <T> new(inner: T): TrackClosed<T> = TrackClosed(inner = inner, closed = false)
    }
}

public fun <T : AsyncWrite> TrackClosed<T>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
    if (this.isClosed()) {
        return Poll.Ready(Result.Err(Error.new(ErrorKind.Other, "Attempted to write after stream was closed")))
    }
    return this.project().inner.pollWrite(cx, buf)
}

public fun <T : AsyncWrite> TrackClosed<T>.pollFlush(cx: Context): Poll<Result<Unit, Error>> {
    if (this.isClosed()) {
        return Poll.Ready(Result.Err(Error.new(ErrorKind.Other, "Attempted to flush after stream was closed")))
    }
    check(!this.isClosed())
    return this.project().inner.pollFlush(cx)
}

public fun <T : AsyncWrite> TrackClosed<T>.pollClose(cx: Context): Poll<Result<Unit, Error>> {
    if (this.isClosed()) {
        return Poll.Ready(Result.Err(Error.new(ErrorKind.Other, "Attempted to close after stream was closed")))
    }
    val thisRef = this.project()
    return run {
        val matchVal = thisRef.inner.pollClose(cx)
        when {
            matchVal is Poll.Ready && matchVal.value is Result.Ok -> {
                thisRef.closed = true
                Poll.Ready(Result.Ok(Unit))
            }
            else -> {
                val other = matchVal
                other
            }
        }
    }
}

public fun <T : AsyncWrite> TrackClosed<T>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> {
    if (this.isClosed()) {
        return Poll.Ready(Result.Err(Error.new(ErrorKind.Other, "Attempted to write after stream was closed")))
    }
    return this.project().inner.pollWriteVectored(cx, bufs)
}

public fun <T : Sink<Item>> TrackClosed<T>.pollReady(cx: Context): Poll<Result<Unit, Error>> {
    check(!this.isClosed())
    return this.project().inner.pollReady(cx)
}

public fun <Item, T : Sink<Item>> TrackClosed<T>.startSend(item: Item): Result<Unit, Error> {
    check(!this.isClosed())
    return this.project().inner.startSend(item)
}

public fun <T : Sink<Item>> TrackClosed<T>.pollFlushItem(cx: Context): Poll<Result<Unit, Error>> {
    check(!this.isClosed())
    return this.project().inner.pollFlush(cx)
}

public fun <T : Sink<Item>> TrackClosed<T>.pollCloseItem(cx: Context): Poll<Result<Unit, Error>> {
    check(!this.isClosed())
    val thisRef = this.project()
    return run {
        val matchVal = thisRef.inner.pollClose(cx)
        when {
            matchVal is Poll.Ready && matchVal.value is Result.Ok -> {
                thisRef.closed = true
                Poll.Ready(Result.Ok(Unit))
            }
            else -> {
                val other = matchVal
                other
            }
        }
    }
}
