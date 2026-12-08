// port-lint: source io/buf_writer.rs
package io.github.kotlinmania.futures.util.io.bufwriter

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.AsyncSeek
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.io.IoSlice
import io.github.kotlinmania.futures.io.SeekFrom
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.io.DEFAULT_BUF_SIZE
import io.github.kotlinmania.futures.util.io.allowstd.writeVectored
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.withCapacity
import io.github.kotlinmania.rustlang.core.cmp.min
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSliceMut
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.ops.range.Bound
import io.github.kotlinmania.rustlang.core.ops.range.RangeBounds
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.constptr.add
import io.github.kotlinmania.rustlang.core.ptr.constptr.len
import io.github.kotlinmania.rustlang.core.ptr.copyNonoverlapping
import io.github.kotlinmania.rustlang.core.ptr.mutptr.add
import io.github.kotlinmania.rustlang.core.ptr.mutptr.asMut
import io.github.kotlinmania.rustlang.core.ptr.mutptr.len
import io.github.kotlinmania.rustlang.core.ptr.mutptr.write
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asMutPtr
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

/**
 * Creates a new `BufWriter` with a default buffer capacity. The default is currently 8 KB,
 * but may change in the future.
 */
public fun <W : AsyncWrite> BufWriter.Companion.new(inner: W): BufWriter<W> = BufWriter.withCapacity(DEFAULT_BUF_SIZE, inner)

/**
 * Creates a new `BufWriter` with the specified buffer capacity.
 */
public fun <W : AsyncWrite> BufWriter.Companion.withCapacity(cap: Int, inner: W): BufWriter<W> = BufWriter(inner = inner, buf = Vec.withCapacity(cap), written = 0)

public fun <W : AsyncWrite> BufWriter<W>.flushBuf(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this.project()
    val len = thisRef.buf.len()
    var ret = ok(Unit)
    while (thisRef.written < len) {
        run {
            val matchVal = ready(thisRef.inner.asMut().pollWrite(cx, thisRef.buf[thisRef.written until thisRef.buf.size]))
            when {
                matchVal is Result.Ok && matchVal.okValue() == 0 -> {
                    ret = err(Error.new(ErrorKind.WriteZero, "failed to write the buffered data"))
                    break
                }
                matchVal is Result.Ok -> {
                    val n = matchVal.okValue()
                    thisRef.written += n
                }
                matchVal is Result.Err -> {
                    val e = matchVal.errValue()
                    ret = err(e)
                    break
                }
                else -> error("unreachable")
            }
        }
    }
    if (thisRef.written > 0) {
        thisRef.buf.drain(run { val rEnd: Int = thisRef.written; object : RangeBounds<Int> { override fun startBound(): Bound<Int> = Bound.Unbounded(); override fun endBound(): Bound<Int> = Bound.Excluded(rEnd) } })
    }
    thisRef.written = 0
    return Poll.Ready(ret)
}

/**
 * Write directly using `inner`, bypassing buffering
 */
public fun <W : AsyncWrite> BufWriter<W>.innerPollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> = this.project().inner.pollWrite(cx, buf)

/**
 * Write directly using `inner`, bypassing buffering
 */
public fun <W : AsyncWrite> BufWriter<W>.innerPollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> = this.project().inner.pollWriteVectored(cx, bufs)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <W> BufWriter<W>.getRef(): W = (this.inner)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <W> BufWriter<W>.getMut(): kotlin.reflect.KMutableProperty0<W> {
    return this::inner
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <W> BufWriter<W>.getPinMut(): Pin<W> = this.project().inner

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <W> BufWriter<W>.intoInner(): W = this.inner

/**
 * Returns a reference to the internally buffered data.
 */
public fun <W> BufWriter<W>.buffer(): List<UByte> = this.buf

/**
 * Capacity of `buf`. how many chars can be held in buffer
 */
public fun <W> BufWriter<W>.capacity(): Int = this.buf.capacity()

/**
 * Remaining number of bytes to reach `buf` s capacity
 */
public fun <W> BufWriter<W>.spareCapacity(): Int = this.buf.capacity() - this.buf.len()

/**
 * Write a byte slice directly into buffer
 *
 * Will truncate the number of bytes written to `spareCapacity()` so you want to
 * calculate the size of your slice to avoid losing bytes
 *
 * Based on `std.io.BufWriter`
 */
public fun <W> BufWriter<W>.writeToBuf(buf: List<UByte>): Int {
    val available = this.spareCapacity()
    val amtToBuffer = available.min(buf.size)
    // SAFETY: `amtToBuffer` is <= buffer's spare capacity by construction.
    run {
        this.writeToBufferUnchecked(((buf).subList(0, amtToBuffer)))
    }
    return amtToBuffer
}

/**
 * Write byte slice directly into `self.buf`
 *
 * Based on `std.io.BufWriter`
 */
public fun <W> BufWriter<W>.writeToBufferUnchecked(buf: List<UByte>) {
    check(buf.size <= this.spareCapacity())
    val thisRef = this.project()
    val oldLen = thisRef.buf.len()
    val bufLen = buf.size
    val src = buf.asPtr()
    run {
        val dst = thisRef.buf.asMutPtr().add(oldLen)
        copyNonoverlapping<UByte>(src, dst, bufLen, typeLayoutT = PrimitiveLayouts.U8)
        thisRef.buf.setLen(oldLen + bufLen)
    }
}

public fun <W : AsyncWrite> BufWriter<W>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
    if (this.buf.len() + buf.size > this.buf.capacity()) {
        when (val tryResult = ready(this.asMut().flushBuf(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    }
    return if (buf.size >= this.buf.capacity()) {
        this.project().inner.pollWrite(cx, buf)
    } else {
        Poll.Ready(this.project().buf.write(buf))
    }
}

public fun <W : AsyncWrite> BufWriter<W>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> {
    val totalLen = bufs.map({ b -> b.deref().size }).sum()
    if (this.buf.len() + totalLen > this.buf.capacity()) {
        when (val tryResult = ready(this.asMut().flushBuf(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    }
    return if (totalLen >= this.buf.capacity()) {
        this.project().inner.pollWriteVectored(cx, bufs)
    } else {
        Poll.Ready(this.project().buf.writeVectored(bufs))
    }
}

public fun <W : AsyncWrite> BufWriter<W>.pollFlush(cx: Context): Poll<Result<Unit, Error>> {
    when (val tryResult = ready(this.asMut().flushBuf(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return this.project().inner.pollFlush(cx)
}

public fun <W : AsyncWrite> BufWriter<W>.pollClose(cx: Context): Poll<Result<Unit, Error>> {
    when (val tryResult = ready(this.asMut().flushBuf(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return this.project().inner.pollClose(cx)
}

public fun <W : AsyncRead> BufWriter<W>.pollRead(cx: io.github.kotlinmania.rustlang.core.task.wake.Context, buf: MutableList<UByte>): io.github.kotlinmania.rustlang.core.task.poll.Poll<Result<Int, Error>> = this.project().inner.pollRead(cx, buf)

public fun <W : AsyncRead> BufWriter<W>.pollReadVectored(cx: io.github.kotlinmania.rustlang.core.task.wake.Context, bufs: MutableList<IoSliceMut>): io.github.kotlinmania.rustlang.core.task.poll.Poll<Result<Int, Error>> = this.project().inner.pollReadVectored(cx, bufs)

public fun <W : AsyncBufRead> BufWriter<W>.pollFillBuf(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Result<List<UByte>, Error>> = this.project().inner.pollFillBuf(cx)

public fun <W : AsyncBufRead> BufWriter<W>.consume(amt: Int) {
    this.project().inner.consume(amt)
}

public fun <W> BufWriter<W>.fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = run { DebugStruct(f, "BufWriter").field("writer", this.inner).field("buffer", "${this.buf.len()}/${this.buf.capacity()}").field("written", this.written).finish(); Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit) }

/**
 * Seek to the offset, in bytes, in the underlying writer.
 *
 * Seeking always writes out the internal buffer before seeking.
 */
public fun <W> BufWriter<W>.pollSeek(cx: Context, pos: SeekFrom): Poll<Result<ULong, Error>> where W : AsyncWrite, W : AsyncSeek {
    when (val tryResult = ready(this.asMut().flushBuf(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return this.project().inner.pollSeek(cx, pos)
}
