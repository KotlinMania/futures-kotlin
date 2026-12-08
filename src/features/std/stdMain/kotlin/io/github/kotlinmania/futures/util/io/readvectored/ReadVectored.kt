// port-lint: source io/read_vectored.rs
package io.github.kotlinmania.futures.util.io.readvectored

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSliceMut
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`readVectored`](AsyncReadExt.readVectored) method.
 */
public open class ReadVectored<R>(
    public var reader: R,
    public var bufs: MutableList<IoSliceMut>,
) {
    public companion object {
        public fun <R : AsyncRead> new(reader: R, bufs: MutableList<IoSliceMut>): ReadVectored<R> = ReadVectored(reader = reader, bufs = bufs)
    }
}

public fun <R : AsyncRead> ReadVectored<R>.poll(cx: Context): Poll<Result<Int, Error>> {
    val thisRef = this
    return Pin.new(thisRef.reader).pollReadVectored(cx, thisRef.bufs)
}
