// port-lint: source io/write_all.rs
package io.github.kotlinmania.futures.util.io.writeall

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.splitAt

/**
 * Future for the [`writeAll`](AsyncWriteExt.writeAll) method.
 */
public open class WriteAll<W>(
    public var writer: W,
    public var buf: List<UByte>,
) {
    public companion object {
        public fun <W : AsyncWrite> new(writer: W, buf: List<UByte>): WriteAll<W> = WriteAll(writer = writer, buf = buf)
    }
}

public fun <W : AsyncWrite> WriteAll<W>.poll(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this
    while (!thisRef.buf.isEmpty()) {
        val n = when (val tryResult = ready(Pin.new(thisRef.writer).pollWrite(cx, thisRef.buf))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        run {
            val (_, rest) = (thisRef.buf).also { thisRef.buf = emptyList() }.splitAt(n)
            thisRef.buf = rest
        }
        if (n == 0) {
            return Poll.Ready(err(ErrorKind.WriteZero.into()))
        }
    }
    return Poll.Ready(ok(Unit))
}
