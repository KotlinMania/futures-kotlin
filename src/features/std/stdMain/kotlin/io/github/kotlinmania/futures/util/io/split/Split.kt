// port-lint: source io/split.rs
package io.github.kotlinmania.futures.util.io.split

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.io.IoSlice
import io.github.kotlinmania.futures.io.IoSliceMut
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.lock.BiLock
import io.github.kotlinmania.rustlang.core.fmt.DebugTuple
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * The readable half of an object returned from `AsyncRead.split`.
 */
public open class ReadHalf<T>(
    public var handle: BiLock<T>,
) {
    /**
     * Checks if this `ReadHalf` and some `WriteHalf` were split from the same stream.
     */
    public open fun isPairOf(other: WriteHalf<T>): Boolean = this.handle.isPairOf(other.handle)

    /**
     * Attempts to put the two "halves" of a split `AsyncRead + AsyncWrite` back
     * together. Succeeds only if the `ReadHalf<T>` and `WriteHalf<T>` are
     * a matching pair originating from the same call to `AsyncReadExt.split`.
     */
    public open fun reunite(other: WriteHalf<T>): Result<T, ReuniteError<T>> = this.handle.reunite(other.handle).mapErr({ err -> ReuniteError(ReadHalf(handle = err.first), WriteHalf(handle = err.second)) })

    public companion object
}

/**
 * The writable half of an object returned from `AsyncRead.split`.
 */
public open class WriteHalf<T>(
    public var handle: BiLock<T>,
) {
    /**
     * Checks if this `WriteHalf` and some `ReadHalf` were split from the same stream.
     */
    public open fun isPairOf(other: ReadHalf<T>): Boolean = this.handle.isPairOf(other.handle)

    /**
     * Attempts to put the two "halves" of a split `AsyncRead + AsyncWrite` back
     * together. Succeeds only if the `ReadHalf<T>` and `WriteHalf<T>` are
     * a matching pair originating from the same call to `AsyncReadExt.split`.
     */
    public open fun reunite(other: ReadHalf<T>): Result<T, ReuniteError<T>> = other.reunite(this)

    public companion object
}

internal fun <T, U, E> lockAndThen(lock: BiLock<T>, cx: Context, f: (Pin<T>, Context) -> Poll<Result<U, E>>): Poll<Result<U, E>> {
    val l = ready(lock.pollLock(cx))
    return f(l.asPinMut(), cx)
}

public fun <T> split(t: T): Pair<ReadHalf<T>, WriteHalf<T>> where T : AsyncRead, T : AsyncWrite {
    val (a, b) = BiLock.new(t)
    return Pair(ReadHalf(handle = a), WriteHalf(handle = b))
}

public fun <R : AsyncRead> ReadHalf<R>.pollRead(cx: Context, buf: MutableList<UByte>): Poll<Result<Int, Error>> = lockAndThen(this.handle, cx, { l, cx1: Context -> l.pollRead(cx1, buf) })

public fun <R : AsyncRead> ReadHalf<R>.pollReadVectored(cx: Context, bufs: MutableList<IoSliceMut>): Poll<Result<Int, Error>> = lockAndThen(this.handle, cx, { l, cx1: Context -> l.pollReadVectored(cx1, bufs) })

public fun <W : AsyncWrite> WriteHalf<W>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> = lockAndThen(this.handle, cx, { l, cx1: Context -> l.pollWrite(cx1, buf) })

public fun <W : AsyncWrite> WriteHalf<W>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> = lockAndThen(this.handle, cx, { l, cx1: Context -> l.pollWriteVectored(cx1, bufs) })

public fun <W : AsyncWrite> WriteHalf<W>.pollFlush(cx: Context): Poll<Result<Unit, Error>> = lockAndThen(this.handle, cx, { l, cx1: Context -> l.pollFlush(cx1) })

public fun <W : AsyncWrite> WriteHalf<W>.pollClose(cx: Context): Poll<Result<Unit, Error>> = lockAndThen(this.handle, cx, { l, cx1: Context -> l.pollClose(cx1) })

/**
 * Error indicating a `ReadHalf<T>` and `WriteHalf<T>` were not two halves
 * of a `AsyncRead + AsyncWrite`, and thus could not be `reunite`d.
 */
public open class ReuniteError<T>(
    public var field0: ReadHalf<T>,
    public var field1: WriteHalf<T>,
) {
    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = run { DebugTuple(f, "ReuniteError").field("...").finish(); Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit) }

    public open fun fmtDisplay(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = run { f.append("tried to reunite a ReadHalf and WriteHalf that don't form a pair"); Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit) }

    public companion object
}
