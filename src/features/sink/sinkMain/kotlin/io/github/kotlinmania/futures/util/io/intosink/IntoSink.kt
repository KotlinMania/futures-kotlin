// port-lint: source io/into_sink.rs
package io.github.kotlinmania.futures.util.io.intosink

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public open class Block<Item>(
    public var offset: Int,
    public var bytes: Item,
) {
    public companion object
}

public fun <W : AsyncWrite> IntoSink.Companion.new(writer: W): IntoSink<W, List<UByte>> = IntoSink(writer = writer, buffer = null)

/**
 * If we have an outstanding block in `buffer` attempt to push it into the writer, does _not_
 * flush the writer after it succeeds in pushing the block into it.
 */
public fun <W : AsyncWrite> IntoSink<W, List<UByte>>.pollFlushBuffer(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this.project()
    when (val matchVal = thisRef.buffer) {
        null -> {}
        else -> {
            val buffer = matchVal
            while (true) {
                val bytes = buffer.bytes.asRef()
                val written = when (val tryResult = ready(thisRef.writer.asMut().pollWrite(cx, bytes[buffer.offset until bytes.size]))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                buffer.offset += written
                if (buffer.offset == bytes.len()) {
                    break
                }
            }
        }
    }
    thisRef.buffer = null
    return Poll.Ready(ok(Unit))
}

public fun <W : AsyncWrite> IntoSink<W, List<UByte>>.pollReady(cx: Context): Poll<Result<Unit, Error>> {
    when (val tryResult = ready(this.pollFlushBuffer(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return Poll.Ready(ok(Unit))
}

public fun <W : AsyncWrite> IntoSink<W, List<UByte>>.startSend(item: List<UByte>): Result<Unit, Error> {
    check(this.buffer == null)
    this.project().buffer = Block(offset = 0, bytes = item)
    return ok(Unit)
}

public fun <W : AsyncWrite> IntoSink<W, List<UByte>>.pollFlush(cx: Context): Poll<Result<Unit, Error>> {
    when (val tryResult = ready(this.asMut().pollFlushBuffer(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    when (val tryResult = ready(this.project().writer.pollFlush(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return Poll.Ready(ok(Unit))
}

public fun <W : AsyncWrite> IntoSink<W, List<UByte>>.pollClose(cx: Context): Poll<Result<Unit, Error>> {
    when (val tryResult = ready(this.asMut().pollFlushBuffer(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    when (val tryResult = ready(this.project().writer.pollClose(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return Poll.Ready(ok(Unit))
}
