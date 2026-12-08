// port-lint: source io/fill_buf.rs
package io.github.kotlinmania.futures.util.io.fillbuf

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.constptr.len
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

/**
 * Future for the [`fillBuf`](AsyncBufReadExt.fillBuf) method.
 */
public open class FillBuf<R>(
    public var reader: R?,
) {
    public companion object {
        public fun <R : AsyncBufRead> new(reader: R): FillBuf<R> = FillBuf(reader = reader)
    }
}

public fun <R> FillBuf<R>.poll(cx: Context): Poll<Result<List<UByte>, Error>> where R : AsyncBufRead {
    val thisRef = this
    val reader = (thisRef.reader.also { thisRef.reader = null } ?: error("Polled FillBuf after completion"))
    return run {
        val matchVal = Pin.new(reader).pollFillBuf(cx)
        when {
            matchVal is Poll.Ready && matchVal.value is Result.Ok -> {
                val slice = matchVal.value.okValue()
                // With polonius it is possible to remove this scope transmutation and just have
                // the correct scope of the reference inferred based on which branch is taken
                val slice1: List<UByte> = Slice.fromRawParts(slice.asPtr(), slice.len())
                Poll.Ready(ok(slice1))
            }
            matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                val err = matchVal.value.errValue()
                Poll.Ready(err(err))
            }
            else -> {
                thisRef.reader = reader
                Poll.Pending
            }
        }
    }
}
