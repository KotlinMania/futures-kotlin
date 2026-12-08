// port-lint: source stream/iter.rs
package io.github.kotlinmania.futures.util.stream.iter

import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.assertStream

/**
 * Stream for the [iter] function.
 */
public open class Iter<I>(
    public var iter: I,
) : Stream {
    public open fun clone(): Iter<I> = Iter(iter)

    /**
     * Acquires a reference to the underlying iterator that this stream is pulling from.
     */
    public open fun getRef(): I = this.iter

    /**
     * Acquires a mutable reference to the underlying iterator that this stream is pulling from.
     */
    public open fun getMut(): kotlin.reflect.KMutableProperty0<I> {
        return this::iter
    }

    /**
     * Consumes this stream, returning the underlying iterator.
     */
    public open fun intoInner(): I = this.iter

    public open fun pollNext(arg0: Context): Poll<Item?> = Poll.Ready(if (this.iter.hasNext()) this.iter.next() else null)

    public open fun sizeHint(): Pair<Int, Int?> = Pair(0, null)

    public companion object
}

/**
 * Converts an `Iterator` into a `Stream` which is always ready
 * to yield the next value.
 *
 * Iterators in Rust don't express the ability to block, so this adapter
 * simply always calls `iter.next()` and returns that.
 *
 * ```kotlin
 * import futures.stream
 * import futures.stream.StreamExt
 * import futures.stream.iter
 *
 * val stream = iter(Vec.from(listOf(17, 19)))
 * check(Vec.from(listOf(17, 19)) == Vec.from(stream.toList()))
 * ```
 */
public fun <I> iter(i: I): Iter<IntoIter> = assertStream<Any?>(Iter(iter = i.iterator()))
