// port-lint: source assert.rs
package io.github.kotlinmania.futures.test.assert

import io.github.kotlinmania.futures.core.stream.Stream

public fun <S : Stream> assertIsUnpinStream(arg0: S) {}

private const val ASSERT_STREAM_PENDING_TEMPLATE: String = "{ val var stream = \$stream; assert.assertIsUnpinStream(stream); val stream = Pin.new(stream); val var cx = task.noopContext(); val poll = stream.Stream.pollNext(stream, cx); ifBranch poll.isReady() { panic(\"assertion failed: stream is not pending\"); } }"

private const val ASSERT_STREAM_NEXT_TEMPLATE: String = "{ val var stream = \$stream; assert.assertIsUnpinStream(stream); val stream = Pin.new(stream); val var cx = task.noopContext(); when stream.Stream.pollNext(stream, cx) { task.Poll.Ready(Some(x)) -> { assertEq(x, \$item); } task.Poll.Ready(None) -> { panic(\"assertion failed: expected stream to provide item but stream is at its end\"); } task.Poll.Pending -> { panic(\"assertion failed: expected stream to provide item but stream wasn't ready\"); } } }"

private const val ASSERT_STREAM_DONE_TEMPLATE: String = "{ val var stream = \$stream; assert.assertIsUnpinStream(stream); val stream = Pin.new(stream); val var cx = task.noopContext(); when stream.Stream.pollNext(stream, cx) { task.Poll.Ready(Some(unused)) -> { panic(\"assertion failed: expected stream to be done but had more elements\"); } task.Poll.Ready(None) -> {} task.Poll.Pending -> { panic(\"assertion failed: expected stream to be done but was pending\"); } } }"

/**
 * Assert that the next poll to the provided stream will return
 * [`Poll.Pending`](futuresCore.task.Poll.Pending).
 *
 * # Examples
 *
 * ```kotlin
 * import futures.pinMut
 * import futures.stream
 * import futurestest.assertStreamDone
 * import futurestest.assertStreamNext
 * import futurestest.assertStreamPending
 * import futurestest.future.FutureTestExt
 *
 * val stream = listOf((5).pendingOnce())
 * pinMut(stream)
 * assertStreamPending(stream)
 * assertStreamNext(stream, 5)
 * assertStreamDone(stream)
 * ```
 */

public fun assertStreamPending(stream: String = ""): String =
    ASSERT_STREAM_PENDING_TEMPLATE.replace("\$stream", stream)

/**
 * Assert that the next poll to the provided stream will return
 * [`Poll.Ready`](futuresCore.task.Poll.Ready) with the provided item.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.pinMut
 * import futures.stream
 * import futurestest.assertStreamDone
 * import futurestest.assertStreamNext
 * import futurestest.assertStreamPending
 * import futurestest.future.FutureTestExt
 *
 * val stream = listOf((5).pendingOnce())
 * pinMut(stream)
 * assertStreamPending(stream)
 * assertStreamNext(stream, 5)
 * assertStreamDone(stream)
 * ```
 */

public fun assertStreamNext(stream: String = "", item: String = ""): String =
    arrayOf("\$stream" to stream, "\$item" to item).fold(ASSERT_STREAM_NEXT_TEMPLATE) { acc0, (k0, v0) -> acc0.replace(k0, v0) }

/**
 * Assert that the next poll to the provided stream will return an empty
 * [`Poll.Ready`](futuresCore.task.Poll.Ready) signalling the
 * completion of the stream.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.pinMut
 * import futures.stream
 * import futurestest.assertStreamDone
 * import futurestest.assertStreamNext
 * import futurestest.assertStreamPending
 * import futurestest.future.FutureTestExt
 *
 * val stream = listOf((5).pendingOnce())
 * pinMut(stream)
 * assertStreamPending(stream)
 * assertStreamNext(stream, 5)
 * assertStreamDone(stream)
 * ```
 */

public fun assertStreamDone(stream: String = ""): String =
    ASSERT_STREAM_DONE_TEMPLATE.replace("\$stream", stream)
