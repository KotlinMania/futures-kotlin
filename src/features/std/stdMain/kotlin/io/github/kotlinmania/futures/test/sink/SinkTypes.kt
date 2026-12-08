package io.github.kotlinmania.futures.test.sink

import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.test.assertunmoved.AssertUnmoved
import io.github.kotlinmania.futures.test.interleavepending.InterleavePending
import io.github.kotlinmania.futures.test.trackclosed.TrackClosed

/**
 * Additional combinators for testing sinks.
 */
public interface SinkTestExt<Item, T> : Sink<Item> {
    /**
     * Asserts that the given is not moved after being polled.
     *
     * A check for movement is performed each time the sink is polled
     * and when `Drop` is called.
     *
     * Aside from keeping track of the location at which the sink was first
     * polled and providing assertions, this sink adds no runtime behavior
     * and simply delegates to the child sink.
     */
    @Suppress("UNCHECKED_CAST")
    public fun assertUnmovedSink(): AssertUnmoved<T> = AssertUnmoved.new((this as T))

    /**
     * Introduces an extra [`Poll.Pending`](futuresCore.task.Poll.Pending)
     * in between each operation on the sink.
     */
    @Suppress("UNCHECKED_CAST")
    public fun interleavePendingSink(): InterleavePending<T> = InterleavePending.new((this as T))

    /**
     * Track whether this sink has been closed and panics if it is used after closing.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.sink.drain
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * var sink = drain<Int>().trackClosed()
     * when (val tryResult = sink.send(1)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
     * check(!sink.isClosed())
     * when (val tryResult = sink.close()) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
     * check(sink.isClosed())
     * return Result.Ok(Unit)
     * ```
     *
     * Note: Unlike [AsyncWriteTestExt.trackClosed] when
     * used as a sink the adaptor will panic if closed too early as there's no easy way to
     * integrate as an error.
     *
     * ```kotlin
     * import futures.sink.drain
     * import io.github.kotlinmania.rustlang.core.result.Result
     * import io.github.kotlinmania.rustlang.std.panic.AssertUnwindSafe
     *
     * var sink = drain<Int>().trackClosed()
     * when (val tryResult = sink.close()) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
     * check(AssertUnwindSafe(sink.send(1)).catchUnwind().isErr())
     * return Result.Ok(Unit)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun trackClosed(): TrackClosed<T> = TrackClosed.new((this as T))
}
