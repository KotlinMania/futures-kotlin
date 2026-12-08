// port-lint: source io/close.rs
package io.github.kotlinmania.futures.util.io.close

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`close`](AsyncWriteExt.close) method.
 */
public open class Close<W>(
    public var writer: W,
) {
    public companion object {
        public fun <W : AsyncWrite> new(writer: W): Close<W> = Close(writer = writer)
    }
}

public fun <W : AsyncWrite> Close<W>.poll(cx: Context): Poll<Result<Unit, Error>> = Pin.new(this.writer).pollClose(cx)
