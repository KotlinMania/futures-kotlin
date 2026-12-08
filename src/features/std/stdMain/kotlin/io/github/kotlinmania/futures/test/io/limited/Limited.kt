// port-lint: source io/limited.rs
package io.github.kotlinmania.futures.test.io.limited

import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.pinproject.pinProject
import io.github.kotlinmania.rustlang.core.cmp.min
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

/**
 * I/O wrapper that limits the number of bytes written or read on each call.
 *
 * See the [limited] and [limitedWrite] methods.
 */
public open class Limited<Io>(
    public var io: Io,
    public var limit: Int,
) {
    /**
     * Acquires a reference to the underlying I/O object that this adaptor is
     * wrapping.
     */
    public open fun getRef(): Io = this.io

    /**
     * Acquires a mutable reference to the underlying I/O object that this
     * adaptor is wrapping.
     */
    public open fun getMut(): kotlin.reflect.KMutableProperty0<Io> {
        return this::io
    }

    /**
     * Acquires a pinned mutable reference to the underlying I/O object that
     * this adaptor is wrapping.
     */
    public open fun getPinMut(): Pin<Io> = this.project().io

    /**
     * Consumes this adaptor returning the underlying I/O object.
     */
    public open fun intoInner(): Io = this.io

    public companion object {
        public fun <Io> new(io: Io, limit: Int): Limited<Io> = Limited(io = io, limit = limit)
    }
}

public fun <W : AsyncWrite> Limited<W>.pollWrite(cx: Context, buf: List<UByte>): Poll<io.github.kotlinmania.futures.io.Result<Int>> {
    val thisRef = this.project()
    return thisRef.io.pollWrite(cx, ((buf).subList(0, min(thisRef.limit, buf.size))))
}

public fun <W : AsyncWrite> Limited<W>.pollFlush(cx: Context): Poll<io.github.kotlinmania.futures.io.Result<Unit>> = this.project().io.pollFlush(cx)

public fun <W : AsyncWrite> Limited<W>.pollClose(cx: Context): Poll<io.github.kotlinmania.futures.io.Result<Unit>> = this.project().io.pollClose(cx)

public fun <R : AsyncRead> Limited<R>.pollRead(cx: Context, buf: MutableList<UByte>): Poll<io.github.kotlinmania.futures.io.Result<Int>> {
    val thisRef = this.project()
    val limit = min(thisRef.limit, buf.size)
    return thisRef.io.pollRead(cx, buf.subList(0, limit))
}

public fun <R : AsyncBufRead> Limited<R>.pollFillBuf(cx: Context): Poll<io.github.kotlinmania.futures.io.Result<List<UByte>>> = this.project().io.pollFillBuf(cx)

public fun <R : AsyncBufRead> Limited<R>.consume(amount: Int) {
    this.project().io.consume(amount)
}
