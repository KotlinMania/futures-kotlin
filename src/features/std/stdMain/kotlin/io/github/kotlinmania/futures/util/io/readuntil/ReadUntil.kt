// port-lint: source io/read_until.rs
package io.github.kotlinmania.futures.util.io.readuntil

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.memchr.memchr
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.mem.RustMutableReference
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

/**
 * Future for the [`readUntil`](AsyncBufReadExt.readUntil) method.
 */
public open class ReadUntil<R> internal constructor(
    public var reader: R,
    public var byte: UByte,
    bufCtorArg: Vec<UByte, Global>,
    public var read: Int,
) {
    public var buf: Vec<UByte, Global> = bufCtorArg
        internal set

    public companion object {
        public operator fun <R> invoke(
            reader: R,
            byte: UByte,
            buf: Vec<UByte, Global>,
            read: Int,
        ): ReadUntil<R> = ReadUntil<R>(
            reader = reader,
            byte = byte,
            bufCtorArg = buf,
            read = read,
        )

        public fun <R : AsyncBufRead> new(reader: R, byte: UByte, buf: Vec<UByte, Global>): ReadUntil<R> = ReadUntil(reader = reader, byte = byte, buf = buf, read = 0)
    }
}

public fun <R : AsyncBufRead> readUntilInternal(reader: Pin<R>, cx: Context, byte: UByte, buf: Vec<UByte, Global>, read: RustMutableReference<Int>): Poll<Result<Int, Error>> {
    val read1 = read
    while (true) {
        val (done, used) = run {
            val available = when (val tryResult = ready(reader.asMut().pollFillBuf(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
            when (val matchVal = memchr(byte, available)) {
                null -> {
                    buf.extendFromSlice(available)
                    Pair(false, available.len())
                }
                else -> {
                    val i = matchVal
                    buf.extendFromSlice(available[0..i])
                    Pair(true, i + 1)
                }
            }
        }
        reader.asMut().consume(used)
        (read1).let { targetPlace -> var currentValue = targetPlace.read(); currentValue += (used); targetPlace.write(currentValue) }
        if (done || used == 0) {
            return Poll.Ready(ok((read1).read()))
        }
    }
}

public fun <R : AsyncBufRead> ReadUntil<R>.poll(cx: Context): Poll<Result<Int, Error>> {
    val reader = this.reader
    val byte = this.byte
    val buf = this.buf
    val read = this.read
    return readUntilInternal(Pin.new(reader), cx, byte, buf, read)
}
