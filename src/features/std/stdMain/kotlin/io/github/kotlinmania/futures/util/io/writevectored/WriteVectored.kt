// port-lint: source io/write_vectored.rs
package io.github.kotlinmania.futures.util.io.writevectored

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`writeVectored`](AsyncWriteExt.writeVectored) method.
 */
public open class WriteVectored<W>(
    public var writer: W,
    public var bufs: List<IoSlice>,
) {
    public companion object {
        public fun <W : AsyncWrite> new(writer: W, bufs: List<IoSlice>): WriteVectored<W> = WriteVectored(writer = writer, bufs = bufs)
    }
}

public fun <W : AsyncWrite> WriteVectored<W>.poll(cx: Context): Poll<Result<Int, Error>> {
    val thisRef = this
    return Pin.new(thisRef.writer).pollWriteVectored(cx, thisRef.bufs)
}
