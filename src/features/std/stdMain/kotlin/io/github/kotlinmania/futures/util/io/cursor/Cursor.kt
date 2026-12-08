// port-lint: source io/cursor.rs
package io.github.kotlinmania.futures.util.io.cursor

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.AsyncSeek
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.io.IoSlice
import io.github.kotlinmania.futures.io.IoSliceMut
import io.github.kotlinmania.futures.io.SeekFrom
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.io.bufread.BufRead
import io.github.kotlinmania.rustlang.alloc.io.read.Read
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.seek.Seek
import io.github.kotlinmania.rustlang.core.io.write.Write
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

/**
 * A `Cursor` wraps an in-memory buffer and provides it with a
 * [AsyncSeek] implementation.
 *
 * `Cursor`s are used with in-memory buffers, anything implementing
 * `AsRef<[UByte]>`, to allow them to implement [AsyncRead] and/or [AsyncWrite],
 * allowing these buffers to be used anywhere you might use a reader or writer
 * that does actual I/O.
 *
 * This library implements some I/O traits on various types which
 * are commonly used as a buffer, like `Cursor<`[Vec]`<UByte >>` and
 * `Cursor<`[`&[u8]`][bytes]`>`.
 *
 * [AsyncSeek]: trait.AsyncSeek.html
 * [AsyncRead]: trait.AsyncRead.html
 * [AsyncWrite]: trait.AsyncWrite.html
 * [bytes]: https://doc.rust-lang.org/std/primitive.slice.html
 */
public open class Cursor<T>(
    public var inner: io.github.kotlinmania.rustlang.core.io.cursor.Cursor<T>,
) {
    public open fun clone(): Cursor<T> = Cursor(inner)

    /**
     * Consumes this cursor, returning the underlying value.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.io.Cursor
     *
     * val buff = Cursor.new(Vec.new())
     * val vec = buff.intoInner()
     * ```
     */
    public open fun intoInner(): T = this.inner.intoInner()

    /**
     * Gets a reference to the underlying value in this cursor.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.io.Cursor
     *
     * val buff = Cursor.new(Vec.new())
     * val reference = buff.getRef()
     * ```
     */
    public open fun getRef(): T = this.inner.getRef()

    /**
     * Gets a mutable reference to the underlying value in this cursor.
     *
     * Care should be taken to avoid modifying the internal I/O state of the
     * underlying value as it may corrupt this cursor's position.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.io.Cursor
     *
     * var buff = Cursor.new(Vec.new())
     * val reference = buff.getMut()
     * ```
     */
    public open fun getMut(): T = this.inner.getMut()

    /**
     * Returns the current position of this cursor.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.io.AsyncSeekExt
     * import futures.io.Cursor
     * import futures.io.SeekFrom
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * var buff = Cursor.new(Vec.from(listOf(1, 2, 3, 4, 5)))
     * check(buff.position() == 0)
     * when (val tryResult = buff.seek(SeekFrom.Current(2))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
     * check(buff.position() == 2)
     * when (val tryResult = buff.seek(SeekFrom.Current(-1))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
     * check(buff.position() == 1)
     * return Result.Ok(Unit)
     * ```
     */
    public open fun position(): ULong = this.inner.position()

    /**
     * Sets the position of this cursor.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.io.Cursor
     *
     * var buff = Cursor.new(Vec.from(listOf(1, 2, 3, 4, 5)))
     * check(buff.position() == 0)
     * buff.setPosition(2)
     * check(buff.position() == 2)
     * buff.setPosition(4)
     * check(buff.position() == 4)
     * ```
     */
    public open fun setPosition(pos: ULong) {
        this.inner.setPosition(pos)
    }

    public companion object {
        /**
         * Creates a new cursor wrapping the provided underlying in-memory buffer.
         *
         * Cursor initial position is `0` even if underlying buffer (e.g., `Vec`)
         * is not empty. So writing to cursor starts with overwriting `Vec`
         * content, not with appending to it.
         *
         * # Examples
         *
         * ```kotlin
         * import futures.io.Cursor
         *
         * val buff = Cursor.new(Vec.new())
         * ```
         */
        public fun <T> new(inner: T): Cursor<T> = Cursor(inner = io.github.kotlinmania.rustlang.core.io.cursor.Cursor.new(inner))
    }
}

public fun Cursor<List<UByte>>.pollSeek(arg0: Context, pos: SeekFrom): Poll<Result<ULong, Error>> = Poll.Ready(Seek.seek(this.inner, pos))

public fun Cursor<List<UByte>>.pollRead(cx: Context, buf: MutableList<UByte>): Poll<Result<Int, Error>> = Poll.Ready(Read.read(this.inner, buf))

public fun Cursor<List<UByte>>.pollReadVectored(arg0: Context, bufs: MutableList<IoSliceMut>): Poll<Result<Int, Error>> = Poll.Ready(Read.readVectored(this.inner, bufs))

public fun Cursor<List<UByte>>.pollFillBuf(arg0: Context): Poll<Result<List<UByte>, Error>> = Poll.Ready(BufRead.fillBuf(this.getMut().inner))

public fun Cursor<List<UByte>>.consume(amt: Int) {
    BufRead.consume(this.inner, amt)
}

public fun Cursor<MutableList<UByte>>.pollWrite(arg0: Context, buf: List<UByte>): Poll<Result<Int, Error>> = Poll.Ready(Write.write(this.inner, buf))

public fun Cursor<MutableList<UByte>>.pollWriteVectored(arg0: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> = Poll.Ready(Write.writeVectored(this.inner, bufs))

public fun Cursor<MutableList<UByte>>.pollFlush(arg0: Context): Poll<Result<Unit, Error>> = Poll.Ready(Write.flush(this.inner))

public fun Cursor<MutableList<UByte>>.pollClose(cx: Context): Poll<Result<Unit, Error>> = this.pollFlush(cx)

@kotlin.jvm.JvmName("CursorPollWriteOverload2") public fun Cursor<Vec<UByte, Global>>.pollWrite(arg0: Context, buf: List<UByte>): Poll<Result<Int, Error>> = Poll.Ready(Write.write(this.inner, buf))

@kotlin.jvm.JvmName("CursorPollWriteVectoredOverload2") public fun Cursor<Vec<UByte, Global>>.pollWriteVectored(arg0: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> = Poll.Ready(Write.writeVectored(this.inner, bufs))

@kotlin.jvm.JvmName("CursorPollFlushOverload2") public fun Cursor<Vec<UByte, Global>>.pollFlush(arg0: Context): Poll<Result<Unit, Error>> = Poll.Ready(Write.flush(this.inner))

@kotlin.jvm.JvmName("CursorPollCloseOverload2") public fun Cursor<Vec<UByte, Global>>.pollClose(cx: Context): Poll<Result<Unit, Error>> = this.pollFlush(cx)

@kotlin.jvm.JvmName("CursorPollWriteOverload4") public fun Cursor<List<UByte>>.pollWrite(arg0: Context, buf: List<UByte>): Poll<Result<Int, Error>> = Poll.Ready(Write.write(this.inner, buf))

@kotlin.jvm.JvmName("CursorPollWriteVectoredOverload4") public fun Cursor<List<UByte>>.pollWriteVectored(arg0: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> = Poll.Ready(Write.writeVectored(this.inner, bufs))

@kotlin.jvm.JvmName("CursorPollFlushOverload4") public fun Cursor<List<UByte>>.pollFlush(arg0: Context): Poll<Result<Unit, Error>> = Poll.Ready(Write.flush(this.inner))

@kotlin.jvm.JvmName("CursorPollCloseOverload4") public fun Cursor<List<UByte>>.pollClose(cx: Context): Poll<Result<Unit, Error>> = this.pollFlush(cx)
