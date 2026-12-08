package io.github.kotlinmania.futures.test.io.write

import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.test.assertunmoved.AssertUnmoved
import io.github.kotlinmania.futures.test.interleavepending.InterleavePending
import io.github.kotlinmania.futures.test.io.limited.Limited
import io.github.kotlinmania.futures.test.trackclosed.TrackClosed

/**
 * Additional combinators for testing async writers.
 */
public interface AsyncWriteTestExt<T> : AsyncWrite {
    /**
     * Asserts that the given is not moved after being polled.
     *
     * A check for movement is performed each time the writer is polled
     * and when `Drop` is called.
     *
     * Aside from keeping track of the location at which the writer was first
     * polled and providing assertions, this writer adds no runtime behavior
     * and simply delegates to the child writer.
     */
    @Suppress("UNCHECKED_CAST")
    public fun assertUnmovedWrite(): AssertUnmoved<T> = AssertUnmoved.new((this as T))

    /**
     * Introduces an extra [`Poll.Pending`](futuresCore.task.Poll.Pending)
     * in between each operation on the writer.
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
     * val writer = Cursor.new(Vec.fromElem(0u.toUByte(), 4).intoBoxedSlice()).interleavePendingWrite()
     * pinMut(writer)
     * var cx = noopContext()
     * check(when (val tryResult = writer.asMut().pollWrite(cx, listOf(1, 2))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Pending)
     * check(when (val tryResult = writer.asMut().pollWrite(cx, listOf(1, 2))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(2))
     * check(writer.getRef().getRef() == listOf(1, 2, 0, 0))
     * check(when (val tryResult = writer.asMut().pollWrite(cx, listOf(3, 4))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Pending)
     * check(when (val tryResult = writer.asMut().pollWrite(cx, listOf(3, 4))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(2))
     * check(writer.getRef().getRef() == listOf(1, 2, 3, 4))
     * check(when (val tryResult = writer.asMut().pollWrite(cx, listOf(5, 6))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Pending)
     * check(when (val tryResult = writer.asMut().pollWrite(cx, listOf(5, 6))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(0))
     * check(when (val tryResult = writer.asMut().pollFlush(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Pending)
     * check(when (val tryResult = writer.asMut().pollFlush(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(Unit))
     * check(when (val tryResult = writer.asMut().pollClose(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Pending)
     * check(when (val tryResult = writer.asMut().pollClose(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(Unit))
     * return Result.Ok(Unit)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun interleavePendingWrite(): InterleavePending<T> = InterleavePending.new((this as T))

    /**
     * Limit the number of bytes allowed to be written on each call to `pollWrite`.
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
     * val writer = Cursor.new(Vec.fromElem(0u.toUByte(), 4).intoBoxedSlice()).limitedWrite(2)
     * pinMut(writer)
     * var cx = noopContext()
     * check(when (val tryResult = writer.asMut().pollWrite(cx, listOf(1, 2))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(2))
     * check(writer.getRef().getRef() == listOf(1, 2, 0, 0))
     * check(when (val tryResult = writer.asMut().pollWrite(cx, listOf(3))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(1))
     * check(writer.getRef().getRef() == listOf(1, 2, 3, 0))
     * check(when (val tryResult = writer.asMut().pollWrite(cx, listOf(4, 5))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(1))
     * check(writer.getRef().getRef() == listOf(1, 2, 3, 4))
     * check(when (val tryResult = writer.asMut().pollWrite(cx, listOf(5))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) } == Poll.Ready(0))
     * return Result.Ok(Unit)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun limitedWrite(limit: Int): Limited<T> = Limited.new((this as T), limit)

    /**
     * Track whether this stream has been closed and errors if it is used after closing.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.io.Cursor
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * var writer = Cursor.new(Vec.fromElem(0u.toUByte(), 4)).trackClosed()
     * when (val tryResult = writer.writeAll(listOf(1, 2))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
     * check(!writer.isClosed())
     * when (val tryResult = writer.close()) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
     * check(writer.isClosed())
     * return Result.Ok(Unit)
     * ```
     *
     * ```kotlin
     * import futures.io.Cursor
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * var writer = Cursor.new(Vec.fromElem(0u.toUByte(), 4)).trackClosed()
     * when (val tryResult = writer.close()) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
     * check(writer.writeAll(listOf(1, 2)).isErr())
     * return Result.Ok(Unit)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun trackClosed(): TrackClosed<T> = TrackClosed.new((this as T))
}
