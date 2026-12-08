// port-lint: source io/flush.rs
package io.github.kotlinmania.futures.util.io.flush

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`flush`](AsyncWriteExt.flush) method.
 */
public open class Flush<W>(
    public var writer: W,
) {
    public companion object {
        public fun <W : AsyncWrite> new(writer: W): Flush<W> = Flush(writer = writer)
    }
}

public fun <W> Flush<W>.poll(cx: Context): Poll<Result<Unit, Error>> where W : AsyncWrite = Pin.new(this.writer).pollFlush(cx)
