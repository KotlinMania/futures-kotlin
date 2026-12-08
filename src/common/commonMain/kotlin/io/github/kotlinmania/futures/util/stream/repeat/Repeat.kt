// port-lint: source stream/repeat.rs
package io.github.kotlinmania.futures.util.stream.repeat

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.rustlang.core.clone.clone

/**
 * Stream for the [repeat] function.
 */
public open class Repeat<T>(
    public var item: T,
) : Stream, FusedStream {
    public open fun clone(): Repeat<T> = Repeat(item)

    public open fun pollNext(arg0: Context): Poll<T?> = Poll.Ready(this.item.clone())

    public open fun sizeHint(): Pair<Int, Int?> = Pair(Int.MAX_VALUE, null)

    public open fun isTerminated(): Boolean = false

    public companion object
}

/**
 * Create a stream which produces the same item repeatedly.
 *
 * The stream never terminates. Note that you likely want to avoid
 * usage of `collect` or such on the returned stream as it will exhaust
 * available memory as it tries to just fill up all RAM.
 *
 * ```kotlin
 * import futures.stream
 * import futures.stream.StreamExt
 * import futures.stream.repeat
 *
 * val stream = repeat(9)
 * check(Vec.from(listOf(9, 9, 9)) == Vec.from(stream.take(3).toList()))
 * ```
 */
public fun <T> repeat(item: T): Repeat<T> = assertStream<Any?>(Repeat(item = item))
