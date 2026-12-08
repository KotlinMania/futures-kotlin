package io.github.kotlinmania.futures.test.io.read

import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.test.assertunmoved.AssertUnmoved
import io.github.kotlinmania.futures.test.interleavepending.InterleavePending
import io.github.kotlinmania.futures.test.io.limited.Limited

/**
 * Additional combinators for testing async readers.
 */
public interface AsyncReadTestExt<T> : AsyncRead {
    /**
     * Asserts that the given is not moved after being polled.
     *
     * A check for movement is performed each time the reader is polled
     * and when `Drop` is called.
     *
     * Aside from keeping track of the location at which the reader was first
     * polled and providing assertions, this reader adds no runtime behavior
     * and simply delegates to the child reader.
     */
    @Suppress("UNCHECKED_CAST")
    public fun assertUnmoved(): AssertUnmoved<T> = AssertUnmoved.new((this as T))

    /**
     * Introduces an extra [`Poll.Pending`](futuresCore.task.Poll.Pending)
     * in between each read of the reader.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.io.Cursor
     * import futures.pinMut
     * import futures.task.Poll
     * import futurestest.task.noopContext
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val reader = Cursor.new(listOf(1, 2, 3)).interleavePending()
     * pinMut(reader)
     * var cx = noopContext()
     * val buf = mutableListOf(0, 0)
     * check(when (val tryResult = reader.asMut().pollRead(cx, buf)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Pending)
     * check(when (val tryResult = reader.asMut().pollRead(cx, buf)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(2))
     * check(buf == listOf(1, 2))
     * check(when (val tryResult = reader.asMut().pollRead(cx, buf)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Pending)
     * check(when (val tryResult = reader.asMut().pollRead(cx, buf)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(1))
     * check(buf == listOf(3, 2))
     * check(when (val tryResult = reader.asMut().pollRead(cx, buf)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Pending)
     * check(when (val tryResult = reader.asMut().pollRead(cx, buf)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(0))
     * return Result.Ok(Unit)
     * ```
     *
     * ## `AsyncBufRead`
     *
     * The returned reader will also implement `AsyncBufRead` if the underlying reader does.
     *
     * ```kotlin
     * import futures.io.Cursor
     * import futures.pinMut
     * import futures.task.Poll
     * import futurestest.task.noopContext
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val reader = Cursor.new(listOf(1, 2, 3)).interleavePending()
     * pinMut(reader)
     * var cx = noopContext()
     * check(when (val tryResult = reader.asMut().pollFillBuf(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Pending)
     * check(when (val tryResult = reader.asMut().pollFillBuf(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(listOf(1, 2, 3)))
     * reader.asMut().consume(2)
     * check(when (val tryResult = reader.asMut().pollFillBuf(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Pending)
     * check(when (val tryResult = reader.asMut().pollFillBuf(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(listOf(3)))
     * reader.asMut().consume(1)
     * check(when (val tryResult = reader.asMut().pollFillBuf(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Pending)
     * check(when (val tryResult = reader.asMut().pollFillBuf(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(listOf()))
     * return Result.Ok(Unit)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun interleavePending(): InterleavePending<T> = InterleavePending.new((this as T))

    /**
     * Limit the number of bytes allowed to be read on each call to `pollRead`.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.io.Cursor
     * import futures.pinMut
     * import futures.task.Poll
     * import futurestest.task.noopContext
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val reader = Cursor.new(listOf(1, 2, 3, 4, 5)).limited(2)
     * pinMut(reader)
     * var cx = noopContext()
     * val buf = MutableList(10) { 0 }
     * check(when (val tryResult = reader.asMut().pollRead(cx, buf)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(2))
     * check(buf[0 until 2] == listOf(1, 2))
     * check(when (val tryResult = reader.asMut().pollRead(cx, buf)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(2))
     * check(buf[0 until 2] == listOf(3, 4))
     * check(when (val tryResult = reader.asMut().pollRead(cx, buf)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(1))
     * check(buf[0 until 1] == listOf(5))
     * return Result.Ok(Unit)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun limited(limit: Int): Limited<T> = Limited.new((this as T), limit)
}
