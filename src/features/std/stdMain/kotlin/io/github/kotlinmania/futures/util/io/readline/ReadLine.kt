// port-lint: source io/read_line.rs
package io.github.kotlinmania.futures.util.io.readline

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.io.readuntil.readUntilInternal
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.RustMutableReference
import io.github.kotlinmania.rustlang.core.mem.swap
import io.github.kotlinmania.rustlang.core.mem.take
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.fromUtf8
import io.github.kotlinmania.rustlang.core.str.len

/**
 * Future for the [`readLine`](AsyncBufReadExt.readLine) method.
 */
public open class ReadLine<R> internal constructor(
    public var reader: R,
    public var buf: RustAllocString,
    bytesCtorArg: Vec<UByte, Global>,
    public var read: Int,
    public var finished: Boolean,
) : AutoCloseable {
    public var bytes: Vec<UByte, Global> = bytesCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    public open fun drop() {
        // restore old string contents
        if (!this.finished) {
            this.bytes.truncate(this.bytes.len() - this.read)
            // Safety: `bytes` is valid UTF-8 because it was taken from a String
            // and the newly read bytes have been removed.
            swap(this.buf.asMutVec(), this.bytes)
        }
    }

    public companion object {
        public operator fun <R> invoke(
            reader: R,
            buf: RustAllocString,
            bytes: Vec<UByte, Global>,
            read: Int,
            finished: Boolean,
        ): ReadLine<R> = ReadLine<R>(
            reader = reader,
            buf = buf,
            bytesCtorArg = bytes,
            read = read,
            finished = finished,
        )

        public fun <R : AsyncBufRead> new(reader: R, buf: RustAllocString): ReadLine<R> = ReadLine(reader = reader, bytes = take(buf, { RustAllocString.default() }).intoBytes(), buf = buf, read = 0, finished = false)
    }
}

public fun <R : AsyncBufRead> readLineInternal(reader: Pin<R>, cx: Context, buf: RustAllocString, bytes: Vec<UByte, Global>, read: RustMutableReference<Int>): Poll<Result<Int, Error>> {
    val read1 = read
    var ret = ready(readUntilInternal(reader, cx, 10u.toUByte(), bytes, read1))
    if (fromUtf8(((bytes).asSlice().subList(bytes.len() - (read1).read(), bytes.len()))).isErr()) {
        bytes.truncate(bytes.len() - (read1).read())
        if (ret.isOk()) {
            ret = err(Error.new(ErrorKind.InvalidData, "stream did not contain valid UTF-8"))
        }
    }
    (read1).write(0)
    // Safety: `bytes` is valid UTF-8 because it was taken from a String
    // and the newly read bytes are either valid UTF-8 or have been removed.
    swap(buf.asMutVec(), bytes)
    return Poll.Ready(ret)
}

public fun <R : AsyncBufRead> ReadLine<R>.poll(cx: Context): Poll<Result<Int, Error>> {
    val reader = this.reader
    val buf = this.buf
    val bytes = this.bytes
    val read = this.read
    val ret = ready(readLineInternal(Pin.new(reader), cx, buf, bytes, read))
    this.finished = true
    return Poll.Ready(ret)
}
