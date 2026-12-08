// port-lint: source io/line_writer.rs
package io.github.kotlinmania.futures.util.io.linewriter

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.io.IoSlice
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.io.bufwriter.BufWriter
import io.github.kotlinmania.futures.util.io.bufwriter.capacity
import io.github.kotlinmania.futures.util.io.bufwriter.flushBuf
import io.github.kotlinmania.futures.util.io.bufwriter.innerPollWrite
import io.github.kotlinmania.futures.util.io.bufwriter.innerPollWriteVectored
import io.github.kotlinmania.futures.util.io.bufwriter.withCapacity
import io.github.kotlinmania.futures.util.io.bufwriter.writeToBuf
import io.github.kotlinmania.memchr.memchr
import io.github.kotlinmania.memchr.memchr.memrchr
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.splitAt

/**
 * Create a new `LineWriter` with default buffer capacity. The default is currently 1KB
 * which was taken from `std.io.LineWriter`
 */
public fun <W : AsyncWrite> LineWriter.Companion.new(inner: W): LineWriter<W> = LineWriter.withCapacity(1024, inner)

/**
 * Creates a new `LineWriter` with the specified buffer capacity.
 */
public fun <W : AsyncWrite> LineWriter.Companion.withCapacity(capacity: Int, inner: W): LineWriter<W> = LineWriter(bufWriter = BufWriter.withCapacity(capacity, inner))

/**
 * Flush `bufWriter` if last char is "new line"
 */
public fun <W : AsyncWrite> LineWriter<W>.flushIfCompletedLine(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this.project()
    return when (thisRef.bufWriter.buffer().last()) {
        10u.toUByte() -> thisRef.bufWriter.flushBuf(cx)
        else -> Poll.Ready(ok(Unit))
    }
}

/**
 * Returns a reference to `bufWriter`s internally buffered data.
 */
public fun <W : AsyncWrite> LineWriter<W>.buffer(): List<UByte> = this.bufWriter.buffer()

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <W : AsyncWrite> LineWriter<W>.getRef(): W = this.bufWriter.getRef()

public fun <W : AsyncWrite> LineWriter<W>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
    val thisRef = this.asMut().project()
    val newlineIndex1 =
        when (val matchVal = memrchr(10u.toUByte(), buf)) {
            null -> {
                ready(when (val tryResult = this.asMut().flushIfCompletedLine(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
                return this.project().bufWriter.pollWrite(cx, buf)
            }
            else -> {
                val newlineIndex = matchVal
                newlineIndex + 1
            }
        }
    ready(when (val tryResult = thisRef.bufWriter.asMut().pollFlush(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
    val lines = ((buf).subList(0, newlineIndex1))
    val flushed = when (val tryResult = ready(thisRef.bufWriter.asMut().innerPollWrite(cx, lines))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    if (flushed == 0) {
        return Poll.Ready(ok(0))
    }
    val tail =
        if (flushed >= newlineIndex1) {
            ((buf).subList(flushed, (buf).size))
        } else if (newlineIndex1 - flushed <= thisRef.bufWriter.capacity()) {
            ((buf).subList(flushed, newlineIndex1))
        } else {
            val scanArea = ((buf).subList(flushed, (buf).size))
            val scanArea1 = ((scanArea).subList(0, thisRef.bufWriter.capacity()))
            when (val matchVal1 = memrchr(10u.toUByte(), scanArea1)) {
                null -> scanArea1
                else -> {
                    val newlineIndex2 = matchVal1
                    ((scanArea1).subList(0, newlineIndex2 + 1))
                }
            }
        }
    val buffered = thisRef.bufWriter.asMut().writeToBuf(tail)
    return Poll.Ready(ok(flushed + buffered))
}

public fun <W : AsyncWrite> LineWriter<W>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> {
    val thisRef = this.asMut().project()
    // `isWriteVectored()` is handled in original code, but not in this crate
    // see https://github.com/rust-lang/rust/issues/70436
    val lastNewlineBufIdx = (bufs.mapIndexed { index, item -> Pair(index, item) }).asReversed().firstNotNullOfOrNull({ (i, buf) -> memchr(10u.toUByte(), buf.deref())?.let({ i }) })
    val lastNewlineBufIdx1 =
        when (lastNewlineBufIdx) {
            null -> {
                ready(when (val tryResult = this.asMut().flushIfCompletedLine(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
                return this.project().bufWriter.pollWriteVectored(cx, bufs)
            }
            else -> {
                val i = lastNewlineBufIdx
                i
            }
        }
    ready(when (val tryResult = thisRef.bufWriter.asMut().pollFlush(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
    val (lines, tail) = bufs.splitAt(lastNewlineBufIdx1 + 1)
    val flushed = when (val tryResult = ready(thisRef.bufWriter.asMut().innerPollWriteVectored(cx, lines))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    if (flushed == 0) {
        return Poll.Ready(ok(0))
    }
    val linesLen = lines.map({ buf -> buf.deref().size }).sum()
    if (flushed < linesLen) {
        return Poll.Ready(ok(flushed))
    }
    val buffered: Int = tail.filter({ buf -> !buf.deref().isEmpty() }).map({ buf -> thisRef.bufWriter.asMut().writeToBuf(buf) }).takeWhile({ n -> n > 0 }).sum()
    return Poll.Ready(ok(flushed + buffered))
}

/**
 * Forward to `bufWriter` s `BufWriter.pollFlush()`
 */
public fun <W : AsyncWrite> LineWriter<W>.pollFlush(cx: Context): Poll<Result<Unit, Error>> = this.asMut().project().bufWriter.pollFlush(cx)

/**
 * Forward to `bufWriter` s `BufWriter.pollClose()`
 */
public fun <W : AsyncWrite> LineWriter<W>.pollClose(cx: Context): Poll<Result<Unit, Error>> = this.asMut().project().bufWriter.pollClose(cx)
