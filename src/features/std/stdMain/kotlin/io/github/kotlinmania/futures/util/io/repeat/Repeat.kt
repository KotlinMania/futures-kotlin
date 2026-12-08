// port-lint: source io/repeat.rs
package io.github.kotlinmania.futures.util.io.repeat

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.IoSliceMut
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Reader for the [repeat] function.
 */
public open class Repeat(
    public var byte: UByte,
) : AsyncRead {
    public open fun pollRead(arg0: Context, buf: MutableList<UByte>): Poll<Result<Int, Error>> {
        for (idx in buf.indices) {
            buf[idx] = this.byte
        }
        return Poll.Ready(ok(buf.size))
    }

    public open fun pollReadVectored(cx: Context, bufs: MutableList<IoSliceMut>): Poll<Result<Int, Error>> {
        var nwritten = 0
        for (buf in bufs) {
            nwritten += when (val tryResult = ready(this.asMut().pollRead(cx, buf))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        }
        return Poll.Ready(ok(nwritten))
    }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = run { f.append("Repeat { .. }"); Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit) }

    public companion object
}

/**
 * Creates an instance of a reader that infinitely repeats one byte.
 *
 * All reads from this reader will succeed by filling the specified buffer with
 * the given byte.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io
 * import futures.io.AsyncReadExt
 * import futures.io.repeat
 *
 * val buffer = MutableList(3) { 0 }
 * var reader = repeat(0x5)
 * reader.readExact(buffer).unwrap()
 * check(buffer == listOf(0x5, 0x5, 0x5))
 * ```
 */
public fun repeat(byte: UByte): Repeat = Repeat(byte = byte)
