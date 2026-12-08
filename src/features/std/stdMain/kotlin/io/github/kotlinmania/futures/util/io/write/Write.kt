// port-lint: source io/write.rs
package io.github.kotlinmania.futures.util.io.write

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`write`](AsyncWriteExt.write) method.
 */
public open class Write<W>(
    public var writer: W,
    public var buf: List<UByte>,
) {
    public companion object {
        public fun <W : AsyncWrite> new(writer: W, buf: List<UByte>): Write<W> = Write(writer = writer, buf = buf)
    }
}

public fun <W : AsyncWrite> Write<W>.poll(cx: Context): Poll<Result<Int, Error>> {
    val thisRef = this
    return Pin.new(thisRef.writer).pollWrite(cx, thisRef.buf)
}
