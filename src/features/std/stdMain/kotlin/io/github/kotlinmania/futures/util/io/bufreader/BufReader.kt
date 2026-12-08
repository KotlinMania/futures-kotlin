// port-lint: source io/buf_reader.rs
package io.github.kotlinmania.futures.util.io.bufreader

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.AsyncSeek
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.io.IoSliceMut
import io.github.kotlinmania.futures.io.SeekFrom
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.io.DEFAULT_BUF_SIZE
import io.github.kotlinmania.futures.util.io.allowstd.readVectored
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.cmp.min
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.checkedSub
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

/**
 * Creates a new `BufReader` with a default buffer capacity. The default is currently 8 KB,
 * but may change in the future.
 */
public fun <R : AsyncRead> BufReader.Companion.new(inner: R): BufReader<R> = BufReader.withCapacity(DEFAULT_BUF_SIZE, inner)

/**
 * Creates a new `BufReader` with the specified buffer capacity.
 */
public fun <R : AsyncRead> BufReader.Companion.withCapacity(capacity: Int, inner: R): BufReader<R> {
    // Note: consider using Holder<[u8]>::newUninitSlice once it stabilized
    val buffer = Vec.fromElem(0, capacity)
    return BufReader(inner = inner, buffer = buffer.intoBoxedSlice(), pos = 0, cap = 0)
}

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <R> BufReader<R>.getRef(): R = (this.inner)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <R> BufReader<R>.getMut(): kotlin.reflect.KMutableProperty0<R> {
    return this::inner
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <R> BufReader<R>.getPinMut(): Pin<R> = this.project().inner

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <R> BufReader<R>.intoInner(): R = this.inner

/**
 * Returns a reference to the internally buffered data.
 *
 * Unlike `fillBuf`, this will not attempt to fill the buffer if it is empty.
 */
public fun <R> BufReader<R>.buffer(): List<UByte> = this.buffer[this.pos until this.cap].deref()

/**
 * Invalidates all data in the internal buffer.
 */
public fun <R> BufReader<R>.discardBuffer() {
    val thisRef = this.project()
    thisRef.pos = 0
    thisRef.cap = 0
}

/**
 * Seeks relative to the current position. If the new position lies within the buffer,
 * the buffer will not be flushed, allowing for more efficient seeks.
 * This method does not return the location of the underlying reader, so the caller
 * must track this information themselves if it is required.
 */
public fun <R> BufReader<R>.seekRelative(offset: Long): SeeKRelative<R> where R : AsyncRead, R : AsyncSeek = SeeKRelative(inner = this, offset = offset, first = true)

/**
 * Attempts to seek relative to the current position. If the new position lies within the buffer,
 * the buffer will not be flushed, allowing for more efficient seeks.
 * This method does not return the location of the underlying reader, so the caller
 * must track this information themselves if it is required.
 */
public fun <R> BufReader<R>.pollSeekRelative(cx: Context, offset: Long): Poll<Result<Unit, Error>> where R : AsyncRead, R : AsyncSeek {
    val pos = this.pos.toULong()
    if (offset < 0L) {
        when (val matchVal = pos.checkedSub((-offset).toULong())) {
            null -> {}
            else -> {
                val newPos = matchVal
                this.project().pos = newPos.toInt()
                return Poll.Ready(ok(Unit))
            }
        }
    } else when (val matchVal1 = pos.checkedAdd(offset.toULong())) {
        null -> {}
        else -> {
            val newPos1 = matchVal1
            if (newPos1 <= this.cap.toULong()) {
                this.project().pos = newPos1.toInt()
                return Poll.Ready(ok(Unit))
            }
        }
    }
    return this.pollSeek(cx, SeekFrom.Current(offset)).map({ res -> res.map({ Unit }) })
}

public fun <R : AsyncRead> BufReader<R>.pollRead(cx: Context, buf: MutableList<UByte>): Poll<Result<Int, Error>> {
    // If we don't have any buffered data and we're doing a massive read
    // (larger than our internal buffer), bypass our internal buffer
    // entirely.
    if (this.pos == this.cap && buf.size >= this.buffer.deref().len()) {
        val res = ready(this.asMut().project().inner.pollRead(cx, buf))
        this.discardBuffer()
        return Poll.Ready(res)
    }
    val rem = when (val tryResult = ready(this.asMut().pollFillBuf(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    val nread = when (val tryResult = rem.read(buf)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    this.consume(nread)
    return Poll.Ready(ok(nread))
}

public fun <R : AsyncRead> BufReader<R>.pollReadVectored(cx: Context, bufs: MutableList<IoSliceMut>): Poll<Result<Int, Error>> {
    val totalLen = bufs.map({ b -> b.deref().size }).sum()
    if (this.pos == this.cap && totalLen >= this.buffer.deref().len()) {
        val res = ready(this.asMut().project().inner.pollReadVectored(cx, bufs))
        this.discardBuffer()
        return Poll.Ready(res)
    }
    val rem = when (val tryResult = ready(this.asMut().pollFillBuf(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    val nread = when (val tryResult = rem.readVectored(bufs)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    this.consume(nread)
    return Poll.Ready(ok(nread))
}

public fun <R : AsyncRead> BufReader<R>.pollFillBuf(cx: Context): Poll<Result<List<UByte>, Error>> {
    val thisRef = this.project()
    // If we've reached the end of our internal buffer then we need to fetch
    // some more data from the underlying reader.
    // Branch using `>=` instead of the more correct `==`
    // to tell the compiler that the pos..cap slice is always valid.
    if (thisRef.pos >= thisRef.cap) {
        check(thisRef.pos == thisRef.cap)
        thisRef.cap = when (val tryResult = ready(thisRef.inner.pollRead(cx, thisRef.buffer))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        thisRef.pos = 0
    }
    return Poll.Ready(ok(thisRef.buffer[thisRef.pos until thisRef.cap]))
}

public fun <R : AsyncRead> BufReader<R>.consume(amt: Int) {
    this.project().pos = min(this.pos + amt, this.cap)
}

public fun <R : AsyncWrite> BufReader<R>.pollWrite(cx: io.github.kotlinmania.rustlang.core.task.wake.Context, buf: List<UByte>): io.github.kotlinmania.rustlang.core.task.poll.Poll<Result<Int, Error>> = this.project().inner.pollWrite(cx, buf)

public fun <R : AsyncWrite> BufReader<R>.pollWriteVectored(cx: io.github.kotlinmania.rustlang.core.task.wake.Context, bufs: List<IoSlice>): io.github.kotlinmania.rustlang.core.task.poll.Poll<Result<Int, Error>> = this.project().inner.pollWriteVectored(cx, bufs)

public fun <R : AsyncWrite> BufReader<R>.pollFlush(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Result<Unit, Error>> = this.project().inner.pollFlush(cx)

public fun <R : AsyncWrite> BufReader<R>.pollClose(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Result<Unit, Error>> = this.project().inner.pollClose(cx)

public fun <R> BufReader<R>.fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = run { DebugStruct(f, "BufReader").field("reader", this.inner).field("buffer", "${this.cap - this.pos}/${this.buffer.deref().len()}").finish(); Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit) }

/**
 * Seek to an offset, in bytes, in the underlying reader.
 *
 * The position used for seeking with `SeekFrom.Current(_)` is the
 * position the underlying reader would be at if the `BufReader` had no
 * internal buffer.
 *
 * Seeking always discards the internal buffer, even if the seek position
 * would otherwise fall within it. This guarantees that calling
 * `.intoInner()` immediately after a seek yields the underlying reader
 * at the same position.
 *
 * To seek without discarding the internal buffer, use
 * [`BufReader.seekRelative`](BufReader.seekRelative) or
 * [`BufReader.pollSeekRelative`](BufReader.pollSeekRelative).
 *
 * See [`AsyncSeek`](futuresIo.AsyncSeek) for more details.
 *
 * Note: In the edge case where you're seeking with `SeekFrom.Current(n)`
 * where `n` minus the internal buffer length overflows an `Long`, two
 * seeks will be performed instead of one. If the second seek returns
 * `Err`, the underlying reader will be left at the same position it would
 * have if you called `seek` with `SeekFrom.Current(0)`.
 */
public fun <R> BufReader<R>.pollSeek(cx: Context, pos: SeekFrom): Poll<Result<ULong, Error>> where R : AsyncRead, R : AsyncSeek {
    val result: ULong
    if (pos is SeekFrom.Current) {
        val (n) = pos
        val remainder = (this.cap - this.pos).toLong()
        // it should be safe to assume that remainder fits within an i64 as the alternative
        // means we managed to allocate 8 exbibytes and that's absurd.
        // But it's not out of the realm of possibility for some weird underlying reader to
        // support seeking by i64.Min so we need to handle underflow when subtracting
        // remainder.
        when (val matchVal = n.checkedSub(remainder)) {
            null -> {
                // seek backwards by our remainder, and then by the offset
                when (val tryResult = ready(this.asMut().project().inner.pollSeek(cx, SeekFrom.Current(-remainder)))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                this.asMut().discardBuffer()
                result = when (val tryResult = ready(this.asMut().project().inner.pollSeek(cx, SeekFrom.Current(n)))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
            }
            else -> {
                val offset = matchVal
                result = when (val tryResult = ready(this.asMut().project().inner.pollSeek(cx, SeekFrom.Current(offset)))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
            }
        }
    } else {
        // Seeking with Start/End doesn't care about our buffer length.
        result = when (val tryResult = ready(this.asMut().project().inner.pollSeek(cx, pos))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    }
    this.discardBuffer()
    return Poll.Ready(ok(result))
}

/**
 * Future for the [`BufReader.seekRelative`](BufReader.seekRelative) method.
 */
public open class SeeKRelative<R> internal constructor(
    innerCtorArg: Pin<BufReader<R>>,
    public var offset: Long,
    public var first: Boolean,
) {
    public var inner: Pin<BufReader<R>> = innerCtorArg
        internal set

    public companion object {
        public operator fun <R> invoke(
            inner: Pin<BufReader<R>>,
            offset: Long,
            first: Boolean,
        ): SeeKRelative<R> = SeeKRelative<R>(
            innerCtorArg = inner,
            offset = offset,
            first = first,
        )
    }
}

public fun <R> SeeKRelative<R>.poll(cx: Context): Poll<Result<Unit, Error>> where R : AsyncRead, R : AsyncSeek {
    val offset = this.offset
    return if (this.first) {
        this.first = false
        this.inner.asMut().pollSeekRelative(cx, offset)
    } else {
        this.inner.asMut().asMut().pollSeek(cx, SeekFrom.Current(offset)).map({ res -> res.map({ Unit }) })
    }
}
