// port-lint: source io/copy.rs
package io.github.kotlinmania.futures.util.io.copy

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.util.io.bufreader.BufReader
import io.github.kotlinmania.futures.util.io.bufreader.new
import io.github.kotlinmania.futures.util.io.copybuf.copyBuf
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Creates a future which copies all the bytes from one object to another.
 *
 * The returned future will copy all the bytes read from this `AsyncRead` into the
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
 * import futures.io.copy
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val reader = Cursor.new(listOf(1, 2, 3, 4))
 * var writer = Cursor.new(Vec.fromElem(0u.toUByte(), 5))
 * val bytes = when (val tryResult = copy(reader, writer)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * when (val tryResult = writer.close()) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * check(bytes == 4)
 * check(writer.intoInner() == listOf(1, 2, 3, 4, 0))
 * return Result.Ok(Unit)
 * ```
 */
public fun <R, W> copy(reader: R, writer: W): Copy<R, W> where R : AsyncRead, W : AsyncWrite = Copy(inner = copyBuf(BufReader.new(reader), writer))

public fun <R : AsyncRead, W : AsyncWrite> Copy<R, W>.poll(cx: Context): Poll<Result<ULong, Error>> = this.project().inner.poll(cx)
