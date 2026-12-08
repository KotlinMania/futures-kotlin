// port-lint: source io/read_to_string.rs
package io.github.kotlinmania.futures.util.io.readtostring

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.io.readtoend.readToEndInternal
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.swap
import io.github.kotlinmania.rustlang.core.mem.take
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.fromUtf8
import io.github.kotlinmania.rustlang.core.str.len

/**
 * Future for the [`readToString`](AsyncReadExt.readToString) method.
 */
public open class ReadToString<R> internal constructor(
    public var reader: R,
    public var buf: RustAllocString,
    bytesCtorArg: Vec<UByte, Global>,
    public var startLen: Int,
) {
    public var bytes: Vec<UByte, Global> = bytesCtorArg
        internal set

    public companion object {
        public operator fun <R> invoke(
            reader: R,
            buf: RustAllocString,
            bytes: Vec<UByte, Global>,
            startLen: Int,
        ): ReadToString<R> = ReadToString<R>(
            reader = reader,
            buf = buf,
            bytesCtorArg = bytes,
            startLen = startLen,
        )

        public fun <R : AsyncRead> new(reader: R, buf: RustAllocString): ReadToString<R> {
            val startLen = buf.len()
            return ReadToString(reader = reader, bytes = take(buf, { RustAllocString.default() }).intoBytes(), buf = buf, startLen = startLen)
        }
    }
}

internal fun <R : AsyncRead> readToStringInternal(reader: Pin<R>, cx: Context, buf: RustAllocString, bytes: Vec<UByte, Global>, startLen: Int): Poll<Result<Int, Error>> {
    val ret = ready(readToEndInternal(reader, cx, bytes, startLen))
    return if (fromUtf8(bytes).isErr()) {
        Poll.Ready(ret.andThen({
            err(Error.new(ErrorKind.InvalidData, "stream did not contain valid UTF-8"))
        }))
    } else {
        check(buf.isEmpty())
        // Safety: `bytes` is a valid UTF-8 because `String.fromUtf8` returned `Ok`.
        swap(buf.asMutVec(), bytes)
        Poll.Ready(ret)
    }
}

public fun <A> ReadToString<A>.poll(cx: Context): Poll<Result<Int, Error>> where A : AsyncRead {
    val reader = this.reader
    val buf = this.buf
    val bytes = this.bytes
    val startLen = this.startLen
    return readToStringInternal(Pin.new(reader), cx, buf, bytes, startLen)
}
