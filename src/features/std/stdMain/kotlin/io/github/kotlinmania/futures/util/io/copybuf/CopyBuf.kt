// port-lint: source io/copy_buf.rs
package io.github.kotlinmania.futures.util.io.copybuf

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Creates a future which copies all the bytes from one object to another.
 *
 * The returned future will copy all the bytes read from this `AsyncBufRead` into the
 * `writer` specified. This future will only complete once the `reader` has hit
 * EOF and all bytes have been written to and flushed from the `writer`
 * provided.
 *
 * On success the number of bytes is returned.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io
 * import futures.io.AsyncWriteExt
 * import futures.io.Cursor
 * import futures.io.copyBuf
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val reader = Cursor.new(listOf(1, 2, 3, 4))
 * var writer = Cursor.new(Vec.fromElem(0u.toUByte(), 5))
 * val bytes = when (val tryResult = copyBuf(reader, writer)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * when (val tryResult = writer.close()) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * check(bytes == 4)
 * check(writer.intoInner() == listOf(1, 2, 3, 4, 0))
 * return Result.Ok(Unit)
 * ```
 */
public fun <R, W> copyBuf(reader: R, writer: W): CopyBuf<R, W> where R : AsyncBufRead, W : AsyncWrite = CopyBuf(reader = reader, writer = writer, amt = 0uL)

public fun <R, W> CopyBuf<R, W>.poll(cx: Context): Poll<Result<ULong, Error>> where R : AsyncBufRead, W : AsyncWrite {
    val thisRef = this.project()
    while (true) {
        val buffer = when (val tryResult = ready(thisRef.reader.asMut().pollFillBuf(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        if (buffer.isEmpty()) {
            when (val tryResult = ready(Pin.new(thisRef.writer).pollFlush(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
            return Poll.Ready(ok(thisRef.amt))
        }
        val i = when (val tryResult = ready(Pin.new(thisRef.writer).pollWrite(cx, buffer))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        if (i == 0) {
            return Poll.Ready(err(ErrorKind.WriteZero.into()))
        }
        thisRef.amt += i.toULong()
        thisRef.reader.asMut().consume(i)
    }
}
