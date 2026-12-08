// port-lint: source io/chain.rs
package io.github.kotlinmania.futures.util.io.chain

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.IoSliceMut
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <T, U> Chain.Companion.new(first: T, second: U): Chain<T, U> where T : AsyncRead, U : AsyncRead = Chain(first = first, second = second, doneFirst = false)

/**
 * Gets references to the underlying readers in this `Chain`.
 */
public fun <T, U> Chain<T, U>.getRef(): Pair<T, U> where T : AsyncRead, U : AsyncRead = Pair(this.first, this.second)

/**
 * Gets mutable references to the underlying readers in this `Chain`.
 *
 * Care should be taken to avoid modifying the internal I/O state of the
 * underlying readers as doing so may corrupt the internal state of this
 * `Chain`.
 */
public fun <T, U> Chain<T, U>.getMut(): Pair<T, U> where T : AsyncRead, U : AsyncRead = Pair(this.first, this.second)

/**
 * Gets pinned mutable references to the underlying readers in this `Chain`.
 *
 * Care should be taken to avoid modifying the internal I/O state of the
 * underlying readers as doing so may corrupt the internal state of this
 * `Chain`.
 */
public fun <T, U> Chain<T, U>.getPinMut(): Pair<Pin<T>, Pin<U>> where T : AsyncRead, U : AsyncRead {
    val thisRef = this.project()
    return Pair(thisRef.first, thisRef.second)
}

/**
 * Consumes the `Chain`, returning the wrapped readers.
 */
public fun <T, U> Chain<T, U>.intoInner(): Pair<T, U> where T : AsyncRead, U : AsyncRead = Pair(this.first, this.second)

public fun <T, U> Chain<T, U>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Chain").field("t", this.first).field("u", this.second).field("done_first", this.doneFirst).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <T, U> Chain<T, U>.pollRead(cx: Context, buf: MutableList<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> where T : AsyncRead, U : AsyncRead {
    val thisRef = this.project()
    if (!thisRef.doneFirst) {
        run {
            val matchVal = ready(when (val tryResult = thisRef.first.pollRead(cx, buf)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
            when {
                matchVal == 0 && !buf.isEmpty() -> thisRef.doneFirst = true
                else -> {
                    val n = matchVal
                    return Poll.Ready(ok(n))
                }
            }
        }
    }
    return thisRef.second.pollRead(cx, buf)
}

public fun <T, U> Chain<T, U>.pollReadVectored(cx: Context, bufs: MutableList<IoSliceMut>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> where T : AsyncRead, U : AsyncRead {
    val thisRef = this.project()
    if (!thisRef.doneFirst) {
        val n = ready(when (val tryResult = thisRef.first.pollReadVectored(cx, bufs)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
        if (n == 0 && bufs.any({ b -> !b.deref().isEmpty() })) {
            thisRef.doneFirst = true
        } else {
            return Poll.Ready(ok(n))
        }
    }
    return thisRef.second.pollReadVectored(cx, bufs)
}

public fun <T, U> Chain<T, U>.pollFillBuf(cx: Context): Poll<Result<List<UByte>, io.github.kotlinmania.rustlang.core.io.error.Error>> where T : AsyncBufRead, U : AsyncBufRead {
    val thisRef = this.project()
    if (!thisRef.doneFirst) {
        run {
            val matchVal = ready(when (val tryResult = thisRef.first.pollFillBuf(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
            when {
                matchVal.isEmpty() -> {
                    thisRef.doneFirst = true
                }
                else -> {
                    val buf = matchVal
                    return Poll.Ready(ok(buf))
                }
            }
        }
    }
    return thisRef.second.pollFillBuf(cx)
}

public fun <T, U> Chain<T, U>.consume(amt: Int) where T : AsyncBufRead, U : AsyncBufRead {
    val thisRef = this.project()
    if (!thisRef.doneFirst) {
        thisRef.first.consume(amt)
    } else {
        thisRef.second.consume(amt)
    }
}
