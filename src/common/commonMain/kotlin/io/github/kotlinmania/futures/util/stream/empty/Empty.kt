// port-lint: source stream/empty.rs
package io.github.kotlinmania.futures.util.stream.empty

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.rustlang.core.marker.PhantomData

/**
 * Stream for the [empty] function.
 */
public open class Empty<T>(
    public var phantom: PhantomData<T>,
) : FusedStream, Stream {
    public open fun isTerminated(): Boolean = true

    public open fun pollNext(arg0: Context): Poll<T?> = Poll.Ready(null)

    public open fun sizeHint(): Pair<Int, Int?> = Pair(0, 0)

    public open fun clone(): Empty<T> = ArrayDeque()

    public companion object
}

/**
 * Creates a stream which contains no elements.
 *
 * The returned stream will always return `Ready(None)` when polled.
 */
public fun <T> empty(): Empty<T> = assertStream<Any?>(Empty<T>(phantom = PhantomData()))
