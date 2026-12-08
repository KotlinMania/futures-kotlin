// port-lint: source stream/try_stream/into_async_read.rs
package io.github.kotlinmania.futures.util.stream.trystream.intoasyncread

import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.cmp.min
import io.github.kotlinmania.rustlang.core.convert.AsRef
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.Result
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.result.Result as RustResult

public sealed class ReadState<T : AsRef<List<UByte>>> {
    public data class Ready<T : AsRef<List<UByte>>>(public var chunk: T, public var chunkStart: Int) : ReadState<T>()
    public class PendingChunk<T : AsRef<List<UByte>>>() : ReadState<T>()
    public class Eof<T : AsRef<List<UByte>>>() : ReadState<T>()
}

public fun <St> IntoAsyncRead.Companion.new(stream: St): IntoAsyncRead<St> where St : TryStream<Error> = IntoAsyncRead(stream = stream, state = ReadState.PendingChunk())

public fun <St> IntoAsyncRead<St>.pollRead(cx: Context, buf: MutableList<UByte>): Poll<Result<Int>> where St : TryStream<Error> {
    val thisRef = this.project()
    while (true) {
        when (val matchVal = thisRef.state) {
            is ReadState.Ready -> {
                val chunk = matchVal.chunk
                var chunkStart = matchVal.chunkStart
                val chunk1 = chunk.asRef()
                val len = min(buf.size, chunk1.len() - chunkStart)
                run { val dstTmp0 = buf; val srcTmp0 = chunk1[chunkStart until chunkStart + len]; for (idxTmp0 in srcTmp0.indices) dstTmp0[idxTmp0] = srcTmp0[idxTmp0] }
                chunkStart += len
                if (chunk1.len() == chunkStart) {
                    thisRef.state = ReadState.PendingChunk()
                }
                return Poll.Ready(ok(len))
            }
            is ReadState.PendingChunk -> when (val matchVal1 = ready(thisRef.stream.asMut().tryPollNext(cx))) {
                is RustResult.Ok -> {
                    val chunk2 = matchVal1.okValue()
                    if (!chunk2.asRef().isEmpty()) {
                        thisRef.state = ReadState.Ready(chunk = chunk2, chunkStart = 0)
                    }
                }
                is RustResult.Err -> {
                    val err = matchVal1.errValue()
                    thisRef.state = ReadState.Eof()
                    return Poll.Ready(err(err))
                }
                null -> {
                    thisRef.state = ReadState.Eof()
                    return Poll.Ready(ok(0))
                }
            }
            is ReadState.Eof -> {
                return Poll.Ready(ok(0))
            }
        }
    }
}

public fun <St> IntoAsyncRead<St>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int>> where St : TryStream<Error>, St : AsyncWrite {
    val thisRef = this.project()
    return thisRef.stream.pollWrite(cx, buf)
}

public fun <St> IntoAsyncRead<St>.pollFlush(cx: Context): Poll<Result<Unit>> where St : TryStream<Error>, St : AsyncWrite {
    val thisRef = this.project()
    return thisRef.stream.pollFlush(cx)
}

public fun <St> IntoAsyncRead<St>.pollClose(cx: Context): Poll<Result<Unit>> where St : TryStream<Error>, St : AsyncWrite {
    val thisRef = this.project()
    return thisRef.stream.pollClose(cx)
}

public fun <St> IntoAsyncRead<St>.pollFillBuf(cx: Context): Poll<Result<List<UByte>>> where St : TryStream<Error> {
    val thisRef = this.project()
    while (thisRef.state is ReadState.PendingChunk) {
        when (val matchVal = ready(thisRef.stream.asMut().tryPollNext(cx))) {
            is RustResult.Ok -> {
                val chunk = matchVal.okValue()
                if (!chunk.asRef().isEmpty()) {
                    thisRef.state = ReadState.Ready(chunk = chunk, chunkStart = 0)
                }
            }
            is RustResult.Err -> {
                val err = matchVal.errValue()
                thisRef.state = ReadState.Eof()
                return Poll.Ready(err(err))
            }
            null -> {
                thisRef.state = ReadState.Eof()
                return Poll.Ready(ok(listOf()))
            }
        }
    }
    when (val matchVal1 = thisRef.state) {
        is ReadState.Ready -> {
            val chunk1 = matchVal1.chunk
            val chunkStart = matchVal1.chunkStart
            val chunk2 = chunk1.asRef()
            return Poll.Ready(ok(chunk2[chunkStart until chunk2.size]))
        }
        else -> {}
    }
    // To get to this point we must be in ReadState.Eof
    return Poll.Ready(ok(listOf()))
}

public fun <St> IntoAsyncRead<St>.consume(amount: Int) where St : TryStream<Error> {
    val thisRef = this.project()
    // https://github.com/rust-lang/futures-rs/pull/1556#discussionR281644295
    if (amount == 0) {
        return
    }
    when (val matchVal = thisRef.state) {
        is ReadState.Ready -> {
            val chunk = matchVal.chunk
            val chunkStart = matchVal.chunkStart
            chunkStart += amount
            check(chunkStart <= chunk.asRef().len())
            if (chunkStart >= chunk.asRef().len()) {
                thisRef.state = ReadState.PendingChunk()
            }
        }
        else -> {
            check(false) { "Attempted to consume from IntoAsyncRead without chunk" }
        }
    }
}
