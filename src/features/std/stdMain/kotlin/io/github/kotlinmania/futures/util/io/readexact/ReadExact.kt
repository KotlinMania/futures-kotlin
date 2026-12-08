// port-lint: source io/read_exact.rs
package io.github.kotlinmania.futures.util.io.readexact

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.splitAtMut

/**
 * Future for the [`readExact`](AsyncReadExt.readExact) method.
 */
public open class ReadExact<R>(
    public var reader: R,
    public var buf: MutableList<UByte>,
) {
    public companion object {
        public fun <R : AsyncRead> new(reader: R, buf: MutableList<UByte>): ReadExact<R> = ReadExact(reader = reader, buf = buf)
    }
}

public fun <R : AsyncRead> ReadExact<R>.poll(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this
    while (!thisRef.buf.isEmpty()) {
        val n = when (val tryResult = ready(Pin.new(thisRef.reader).pollRead(cx, thisRef.buf))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        run {
            val (_, rest) = (thisRef.buf).also { thisRef.buf = mutableListOf() }.splitAtMut(n)
            thisRef.buf = rest
        }
        if (n == 0) {
            return Poll.Ready(err(ErrorKind.UnexpectedEof.into()))
        }
    }
    return Poll.Ready(ok(Unit))
}
