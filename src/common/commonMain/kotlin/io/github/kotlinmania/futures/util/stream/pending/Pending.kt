// port-lint: source stream/pending.rs
package io.github.kotlinmania.futures.util.stream.pending

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.rustlang.core.marker.PhantomData

/**
 * Stream for the [pending] function.
 */
public open class Pending<T>(
    public var data: PhantomData<T>,
) : FusedStream, Stream {
    public open fun isTerminated(): Boolean = true

    public open fun pollNext(arg0: Context): Poll<T?> = Poll.Pending

    public open fun sizeHint(): Pair<Int, Int?> = Pair(0, 0)

    public open fun clone(): Pending<T> = pending()

    public companion object
}

/**
 * Creates a stream which never returns any elements.
 *
 * The returned stream will always return `Pending` when polled.
 */
public fun <T> pending(): Pending<T> = assertStream<Any?>(Pending<T>(data = PhantomData))
