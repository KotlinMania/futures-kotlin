// port-lint: source io/copy_buf_abortable.rs
package io.github.kotlinmania.futures.util.io.copybufabortable

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.util.AbortHandle
import io.github.kotlinmania.futures.util.Aborted
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.load

/**
 * Creates a future which copies all the bytes from one object to another, with its `AbortHandle`.
 *
 * The returned future will copy all the bytes read from this `AsyncBufRead` into the
 * `writer` specified. This future will only complete once abort has been requested or the `reader` has hit
 * EOF and all bytes have been written to and flushed from the `writer`
 * provided.
 *
 * On success the number of bytes is returned. If aborted, `Aborted` is returned. Otherwise, the underlying error is returned.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future.Aborted
 * import futures.io
 * import futures.io.AsyncWriteExt
 * import futures.io.Cursor
 * import futures.io.copyBufAbortable
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val reader = Cursor.new(listOf(1, 2, 3, 4))
 * var writer = Cursor.new(Vec.fromElem(0u.toUByte(), 5))
 * val (fut, abortHandle) = copyBufAbortable(reader, writer)
 * val bytes = fut
 * abortHandle.abort()
 * writer.close().unwrap()
 * when {
 *     bytes is Result.Ok && bytes.okValue() is Result.Ok -> {
 *         val okValueVal = bytes.okValue()
 *         val n = okValueVal.okValue()
 *         check(n == 4)
 *         check(writer.intoInner() == listOf(1, 2, 3, 4, 0))
 *         Result.Ok(n)
 *     }
 *     bytes is Result.Ok && bytes.okValue() is Result.Err -> {
 *         val okValueVal1 = bytes.okValue()
 *         val a = okValueVal1.errValue()
 *         Result.Err<ULong, Aborted>(a)
 *     }
 *     bytes is Result.Err -> {
 *         val e = bytes.errValue()
 *         error("$e")
 *     }
 *     else -> error("unreachable")
 * }
 * ```
 */
public fun <R, W> copyBufAbortable(reader: R, writer: W): Pair<CopyBufAbortable<R, W>, AbortHandle> where R : AsyncBufRead, W : AsyncWrite {
    val (handle, reg) = AbortHandle.newPair()
    return Pair(CopyBufAbortable(reader = reader, writer = writer, amt = 0uL, inner = reg.inner), handle)
}

public fun <R, W> CopyBufAbortable<R, W>.poll(cx: Context): Poll<Result<Result<ULong, Aborted>, Error>> where R : AsyncBufRead, W : AsyncWrite {
    val thisRef = this.project()
    while (true) {
        // Check if the task has been aborted
        if (thisRef.inner.aborted.load(Ordering.Relaxed)) {
            return Poll.Ready(ok(err(Aborted)))
        }
        // Read some bytes from the reader, and if we have reached EOF, return total bytes read
        val buffer =
            when (val tryResult = when (val matchVal = thisRef.reader.asMut().pollFillBuf(cx)) {
                else -> {
                    val t = matchVal.value
                    t
                }
                io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending -> { break }
            }) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        if (buffer.isEmpty()) {
            when (val tryResult = when (val matchVal1 = Pin.new(thisRef.writer).pollFlush(cx)) {
                else -> {
                    val t1 = matchVal1.value
                    t1
                }
                io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending -> { break }
            }) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
            return Poll.Ready(ok(ok(thisRef.amt)))
        }
        // Pass the buffer to the writer, and update the amount written
        val i =
            when (val tryResult = when (val matchVal2 = Pin.new(thisRef.writer).pollWrite(cx, buffer)) {
                else -> {
                    val t2 = matchVal2.value
                    t2
                }
                io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending -> { break }
            }) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        if (i == 0) {
            return Poll.Ready(err(ErrorKind.WriteZero.into()))
        }
        thisRef.amt += i.toULong()
        thisRef.reader.asMut().consume(i)
    }
    // Schedule the task to be woken up again.
    // Never called unless Poll.Pending is returned from io objects.
    thisRef.inner.waker.register(cx.waker())
    // Check to see if the task was aborted between the first check and
    // registration.
    // Checking with  `Relaxed` is sufficient because
    // `register` introduces an `AcqRel` barrier.
    if (thisRef.inner.aborted.load(Ordering.Relaxed)) {
        return Poll.Ready(ok(err(Aborted)))
    }
    return Poll.Pending
}
