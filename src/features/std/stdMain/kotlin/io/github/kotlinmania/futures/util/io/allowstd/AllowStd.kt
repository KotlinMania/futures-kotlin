// port-lint: source io/allow_std.rs
package io.github.kotlinmania.futures.util.io.allowstd

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.AsyncSeek
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.io.IoSlice
import io.github.kotlinmania.futures.io.IoSliceMut
import io.github.kotlinmania.futures.io.SeekFrom
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.io.bufread.BufRead
import io.github.kotlinmania.rustlang.alloc.io.read.Read
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.fmt.Arguments
import io.github.kotlinmania.rustlang.core.fmt.writeFmt
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.io.seek.Seek
import io.github.kotlinmania.rustlang.core.io.write.Write
import io.github.kotlinmania.rustlang.core.mem.TypeLayout
import io.github.kotlinmania.rustlang.core.mem.alignUpBytes
import io.github.kotlinmania.rustlang.core.mem.mutPtrFromRustCast
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.mutptr.read
import io.github.kotlinmania.rustlang.core.ptr.mutptr.write
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * A simple wrapper type which allows types which implement only
 * implement `std.io.Read` or `std.io.Write`
 * to be used in contexts which expect an `AsyncRead` or `AsyncWrite`.
 *
 * If these types issue an error with the kind `io.ErrorKind.WouldBlock`,
 * it is expected that they will notify the current task on readiness.
 * Synchronous `std` types should not issue errors of this kind and
 * are safe to use in this context. However, using these types with
 * `AllowStdIo` will cause the event loop to block, so they should be used
 * with care.
 */
public open class AllowStdIo<T>(
    public var value: T,
) {
    public var field0: T
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): AllowStdIo<T> = AllowStdIo(value)

    /**
     * Returns a reference to the contained IO object.
     */
    public open fun getRef(): T = this.value

    /**
     * Returns a mutable reference to the contained IO object.
     */
    public open fun getMut(): T = this.value

    /**
     * Consumes self and returns the contained IO object.
     */
    public open fun intoInner(): T = this.value

    public companion object {
        public fun <T> typeLayout(typeLayoutT: TypeLayout<T>): TypeLayout<AllowStdIo<T>> =
            object : TypeLayout<AllowStdIo<T>> {
                override val alignBytes: Long = listOf(1L, typeLayoutT.alignBytes).max()
                override val sizeBytes: Long = alignUpBytes(typeLayoutT.sizeBytes, alignBytes)
                override fun readNative(addr: Long): AllowStdIo<T> =
                    AllowStdIo(
                        (typeLayoutT).readNative(addr),
                    )
                override fun writeNative(addr: Long, value: AllowStdIo<T>) {
                    (typeLayoutT).writeNative(addr, value.value)
                }
                override fun readBytes(buf: ByteArray, offset: Int): AllowStdIo<T> =
                    AllowStdIo(
                        (typeLayoutT).readBytes(buf, offset),
                    )
                override fun writeBytes(buf: ByteArray, offset: Int, value: AllowStdIo<T>) {
                    (typeLayoutT).writeBytes(buf, offset, value.value)
                }
            }

        /**
         * Creates a new `AllowStdIo` from an existing IO object.
         */
        public fun <T> new(io: T): AllowStdIo<T> = AllowStdIo(io)
    }
}

public fun <T> AllowStdIo<T>.write(buf: List<UByte>): Result<Int, Error> where T : Write<T> = this.value.write(buf)

public fun <T> AllowStdIo<T>.writeVectored(bufs: List<IoSlice>): Result<Int, Error> where T : Write<T> = this.value.writeVectored(bufs)

public fun <T> AllowStdIo<T>.flush(): Result<Unit, Error> where T : Write<T> = this.value.flush()

public fun <T> AllowStdIo<T>.writeAll(buf: List<UByte>): Result<Unit, Error> where T : Write<T> = this.value.writeAll(buf)

public fun <T> AllowStdIo<T>.writeFmt(fmt: Arguments): Result<Unit, Error> where T : Write<T> = this.value.writeFmt(fmt)

public fun <T> AllowStdIo<T>.pollWrite(arg0: Context, buf: List<UByte>): Poll<Result<Int, Error>> where T : Write<T> {
    return Poll.Ready(ok(run loopBlock0@{
        while (true) {
            run {
                val matchVal = this.value.write(buf)
                when {
                    matchVal is Result.Ok -> {
                        val e = matchVal.okValue()
                        return@loopBlock0 e
                    }
                    matchVal is Result.Err && matchVal.errValue().kind() == ErrorKind.Interrupted -> {
                        continue
                    }
                    matchVal is Result.Err -> {
                        val e1 = matchVal.errValue()
                        return Poll.Ready(err(e1))
                    }
                    else -> error("unreachable")
                }
            }
        }
        error("unreachable")
    }))
}

public fun <T> AllowStdIo<T>.pollWriteVectored(arg0: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> where T : Write<T> {
    return Poll.Ready(ok(run loopBlock1@{
        while (true) {
            run {
                val matchVal = this.value.writeVectored(bufs)
                when {
                    matchVal is Result.Ok -> {
                        val e = matchVal.okValue()
                        return@loopBlock1 e
                    }
                    matchVal is Result.Err && matchVal.errValue().kind() == ErrorKind.Interrupted -> {
                        continue
                    }
                    matchVal is Result.Err -> {
                        val e1 = matchVal.errValue()
                        return Poll.Ready(err(e1))
                    }
                    else -> error("unreachable")
                }
            }
        }
        error("unreachable")
    }))
}

public fun <T> AllowStdIo<T>.pollFlush(arg0: Context): Poll<Result<Unit, Error>> where T : Write<T> {
    run loopBlock2@{
        while (true) {
            run {
                val matchVal = this.value.flush()
                when {
                    matchVal is Result.Ok -> {
                        val e = matchVal.okValue()
                        return@loopBlock2 e
                    }
                    matchVal is Result.Err && matchVal.errValue().kind() == ErrorKind.Interrupted -> {
                        continue
                    }
                    matchVal is Result.Err -> {
                        val e1 = matchVal.errValue()
                        return Poll.Ready(err(e1))
                    }
                    else -> error("unreachable")
                }
            }
        }
        error("unreachable")
    }
    return Poll.Ready(ok(Unit))
}

public fun <T> AllowStdIo<T>.pollClose(cx: Context): Poll<Result<Unit, Error>> where T : Write<T> = this.pollFlush(cx)

public fun <T> AllowStdIo<T>.read(buf: MutableList<UByte>): Result<Int, Error> where T : Read<T> = this.value.read(buf)

public fun <T> AllowStdIo<T>.readVectored(bufs: MutableList<IoSliceMut>): Result<Int, Error> where T : Read<T> = this.value.readVectored(bufs)

public fun <T> AllowStdIo<T>.readToEnd(buf: Vec<UByte, Global>): Result<Int, Error> where T : Read<T> = this.value.readToEnd(buf)

public fun <T> AllowStdIo<T>.readToString(buf: RustAllocString): Result<Int, Error> where T : Read<T> = this.value.readToString(buf)

public fun <T> AllowStdIo<T>.readExact(buf: MutableList<UByte>): Result<Unit, Error> where T : Read<T> = this.value.readExact(buf)

public fun <T> AllowStdIo<T>.pollRead(arg0: Context, buf: MutableList<UByte>): Poll<Result<Int, Error>> where T : Read<T> {
    return Poll.Ready(ok(run loopBlock3@{
        while (true) {
            run {
                val matchVal = this.value.read(buf)
                when {
                    matchVal is Result.Ok -> {
                        val e = matchVal.okValue()
                        return@loopBlock3 e
                    }
                    matchVal is Result.Err && matchVal.errValue().kind() == ErrorKind.Interrupted -> {
                        continue
                    }
                    matchVal is Result.Err -> {
                        val e1 = matchVal.errValue()
                        return Poll.Ready(err(e1))
                    }
                    else -> error("unreachable")
                }
            }
        }
        error("unreachable")
    }))
}

public fun <T> AllowStdIo<T>.pollReadVectored(arg0: Context, bufs: MutableList<IoSliceMut>): Poll<Result<Int, Error>> where T : Read<T> {
    return Poll.Ready(ok(run loopBlock4@{
        while (true) {
            run {
                val matchVal = this.value.readVectored(bufs)
                when {
                    matchVal is Result.Ok -> {
                        val e = matchVal.okValue()
                        return@loopBlock4 e
                    }
                    matchVal is Result.Err && matchVal.errValue().kind() == ErrorKind.Interrupted -> {
                        continue
                    }
                    matchVal is Result.Err -> {
                        val e1 = matchVal.errValue()
                        return Poll.Ready(err(e1))
                    }
                    else -> error("unreachable")
                }
            }
        }
        error("unreachable")
    }))
}

public fun <T> AllowStdIo<T>.seek(pos: SeekFrom): Result<ULong, Error> where T : Seek = this.value.seek(pos)

public fun <T> AllowStdIo<T>.pollSeek(arg0: Context, pos: SeekFrom): Poll<Result<ULong, Error>> where T : Seek {
    return Poll.Ready(ok(run loopBlock5@{
        while (true) {
            run {
                val matchVal = this.value.seek(pos)
                when {
                    matchVal is Result.Ok -> {
                        val e = matchVal.okValue()
                        return@loopBlock5 e
                    }
                    matchVal is Result.Err && matchVal.errValue().kind() == ErrorKind.Interrupted -> {
                        continue
                    }
                    matchVal is Result.Err -> {
                        val e1 = matchVal.errValue()
                        return Poll.Ready(err(e1))
                    }
                    else -> error("unreachable")
                }
            }
        }
        error("unreachable")
    }))
}

public fun <T> AllowStdIo<T>.fillBuf(): Result<List<UByte>, Error> where T : BufRead = this.value.fillBuf()

public fun <T> AllowStdIo<T>.consume(amt: Int) where T : BufRead {
    this.value.consume(amt)
}

public fun <T> AllowStdIo<T>.pollFillBuf(arg0: Context): Poll<Result<List<UByte>, Error>> where T : BufRead {
    val thisRef: MutPtr = mutPtrFromRustCast(this)
    return Poll.Ready(ok(run loopBlock6@{
        while (true) {
            run {
                val matchVal = rustDerefPtr<AllowStdIo<T>>(thisRef).value.fillBuf()
                when {
                    matchVal is Result.Ok -> {
                        val e = matchVal.okValue()
                        return@loopBlock6 e
                    }
                    matchVal is Result.Err && matchVal.errValue().kind() == ErrorKind.Interrupted -> {
                        continue
                    }
                    matchVal is Result.Err -> {
                        val e1 = matchVal.errValue()
                        return Poll.Ready(err(e1))
                    }
                    else -> error("unreachable")
                }
            }
        }
        error("unreachable")
    }))
}
