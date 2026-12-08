// port-lint: source io/write_all_vectored.rs
package io.github.kotlinmania.futures.util.io.writeallvectored

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.io.IoSlice
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the
 * [`writeAllVectored`](AsyncWriteExt.writeAllVectored) method.
 */
public open class WriteAllVectored<W>(
    public var writer: W,
    public var bufs: MutableList<IoSlice>,
) {
    public companion object {
        public fun <W : AsyncWrite> new(writer: W, bufs: MutableList<IoSlice>): WriteAllVectored<W> {
            IoSlice.advanceSlices(bufs, 0)
            return WriteAllVectored(writer = writer, bufs = bufs)
        }
    }
}

public fun <W : AsyncWrite> WriteAllVectored<W>.poll(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this
    while (!thisRef.bufs.isEmpty()) {
        val n = when (val tryResult = ready(Pin.new(thisRef.writer).pollWriteVectored(cx, thisRef.bufs))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        if (n == 0) {
            return Poll.Ready(err(ErrorKind.WriteZero.into()))
        } else {
            IoSlice.advanceSlices(thisRef.bufs, n)
        }
    }
    return Poll.Ready(ok(Unit))
}
