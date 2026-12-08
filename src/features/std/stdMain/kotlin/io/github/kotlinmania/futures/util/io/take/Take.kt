// port-lint: source io/take.rs
package io.github.kotlinmania.futures.util.io.take

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.cmp.min
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public fun <R : AsyncRead> Take.Companion.new(inner: R, limit: ULong): Take<R> = Take(inner = inner, limit = limit)

/**
 * Returns the remaining number of bytes that can be
 * read before this instance will return EOF.
 *
 * # Note
 *
 * This instance may reach `EOF` after reading fewer bytes than indicated by
 * this method if the underlying [AsyncRead] instance reaches EOF.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.AsyncReadExt
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * var reader = Cursor.new("12345678".encodeToByteArray())
 * val buffer = MutableList(2) { 0 }
 * var take = reader.take(4)
 * val n = when (val tryResult = take.read(buffer)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * check(take.limit() == 2)
 * return Result.Ok(Unit)
 * ```
 */
public fun <R : AsyncRead> Take<R>.limit(): ULong = this.limit

/**
 * Sets the number of bytes that can be read before this instance will
 * return EOF. This is the same as constructing a new `Take` instance, so
 * the amount of bytes read and the previous limit value don't matter when
 * calling this method.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io.AsyncReadExt
 * import futures.io.Cursor
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * var reader = Cursor.new("12345678".encodeToByteArray())
 * val buffer = MutableList(4) { 0 }
 * var take = reader.take(4)
 * val n = when (val tryResult = take.read(buffer)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * check(n == 4)
 * check(take.limit() == 0)
 * take.setLimit(10)
 * val n1 = when (val tryResult = take.read(buffer)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * check(n1 == 4)
 * return Result.Ok(Unit)
 * ```
 */
public fun <R : AsyncRead> Take<R>.setLimit(limit: ULong) {
    this.limit = limit
}

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <R : AsyncRead> Take<R>.getRef(): R = (this.inner)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <R : AsyncRead> Take<R>.getMut(): R {
    return this::inner
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <R : AsyncRead> Take<R>.getPinMut(): Pin<R> = this.project().inner

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <R : AsyncRead> Take<R>.intoInner(): R = this.inner

public fun <R : AsyncRead> Take<R>.pollRead(cx: Context, buf: MutableList<UByte>): Poll<Result<Int, Error>> {
    val thisRef = this.project()
    if (thisRef.limit == 0) {
        return Poll.Ready(ok(0))
    }
    val max = min(buf.size.toULong(), thisRef.limit).toInt()
    val n = when (val tryResult = ready(thisRef.inner.pollRead(cx, buf.subList(0, max)))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    thisRef.limit -= n.toULong()
    return Poll.Ready(ok(n))
}

public fun <R : AsyncBufRead> Take<R>.pollFillBuf(cx: Context): Poll<Result<List<UByte>, Error>> {
    val thisRef = this.project()
    // Don't call into inner reader at all at EOF because it may still block
    if (thisRef.limit == 0) {
        return Poll.Ready(ok(listOf()))
    }
    val buf = ready(when (val tryResult = thisRef.inner.pollFillBuf(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })
    val cap = min(buf.len().toULong(), thisRef.limit).toInt()
    return Poll.Ready(ok(buf[0 until cap]))
}

public fun <R : AsyncBufRead> Take<R>.consume(amt: Int) {
    val thisRef = this.project()
    // Don't let callers reset the limit by passing an overlarge value
    val amt1 = min(amt.toULong(), thisRef.limit).toInt()
    thisRef.limit -= amt1.toULong()
    thisRef.inner.consume(amt1)
}
