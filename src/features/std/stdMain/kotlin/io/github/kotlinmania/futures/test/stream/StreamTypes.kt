package io.github.kotlinmania.futures.test.stream

import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.test.assertunmoved.AssertUnmoved
import io.github.kotlinmania.futures.test.interleavepending.InterleavePending

/**
 * Additional combinators for testing streams.
 */
public interface StreamTestExt<T> : Stream {
    /**
     * Asserts that the given is not moved after being polled.
     *
     * A check for movement is performed each time the stream is polled
     * and when `Drop` is called.
     *
     * Aside from keeping track of the location at which the stream was first
     * polled and providing assertions, this stream adds no runtime behavior
     * and simply delegates to the child stream.
     */
    @Suppress("UNCHECKED_CAST")
    public fun assertUnmoved(): AssertUnmoved<T> = AssertUnmoved.new((this as T))

    /**
     * Introduces an extra [`Poll.Pending`](futuresCore.task.Poll.Pending)
     * in between each item of the stream.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.pinMut
     * import futures.stream
     * import futures.stream.iter
     * import futures.task.Poll
     * import futurestest.task.noopContext
     *
     * val stream = iter(Vec.from(listOf(1, 2))).interleavePending()
     * pinMut(stream)
     * var cx = noopContext()
     * check(stream.asMut().pollNext(cx) == Poll.Pending)
     * check(stream.asMut().pollNext(cx) == Poll.Ready(1))
     * check(stream.asMut().pollNext(cx) == Poll.Pending)
     * check(stream.asMut().pollNext(cx) == Poll.Ready(2))
     * check(stream.asMut().pollNext(cx) == Poll.Pending)
     * check(stream.asMut().pollNext(cx) == Poll.Ready(null))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun interleavePending(): InterleavePending<T> = InterleavePending.new((this as T))
}
