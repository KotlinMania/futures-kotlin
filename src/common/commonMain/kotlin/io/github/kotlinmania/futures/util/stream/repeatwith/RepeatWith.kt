// port-lint: source stream/repeat_with.rs
package io.github.kotlinmania.futures.util.stream.repeatwith

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.assertStream

/**
 * An stream that repeats elements of type `A` endlessly by
 * applying the provided closure `F: FnMut() -> A`.
 *
 * This `class` is created by the [repeatWith] function.
 * See its documentation for more.
 */
public open class RepeatWith<F>(
    public var repeater: F,
) {
    public open fun clone(): RepeatWith<F> = RepeatWith(repeater)

    public companion object
}

public fun <A> (RepeatWith<() -> A>).pollNext(arg0: Context): Poll<A?> = Poll.Ready((this.repeater)())

public fun <A> (RepeatWith<() -> A>).sizeHint(): Pair<Int, Int?> = Pair(Int.MAX_VALUE, null)

public fun <A> (RepeatWith<() -> A>).isTerminated(): Boolean = false

/**
 * Creates a new stream that repeats elements of type `A` endlessly by
 * applying the provided closure, the repeater, `F: FnMut() -> A`.
 *
 * The `repeatWith()` function calls the repeater over and over again.
 *
 * Infinite stream like `repeatWith()` are often used with adapters like
 * [stream.take], in order to make them finite.
 *
 * If the element type of the stream you need implements [Clone], and
 * it is OK to keep the source element in memory, you should instead use
 * the [stream.repeat] function.
 *
 * # Examples
 *
 * Basic usage:
 *
 * ```kotlin
 * import futures.stream
 * import futures.stream.StreamExt
 * import futures.stream.repeatWith
 *
 * // let's assume we have some value of a type that is not `Clone`
 * // or which don't want to have in memory just yet because it is expensive:
 * open class Expensive
 * // a particular value forever:
 * var things = repeatWith({ Expensive() })
 * check(Expensive() == things.next())
 * check(Expensive() == things.next())
 * check(Expensive() == things.next())
 * ```
 *
 * Using mutation and going finite:
 *
 * ```kotlin
 * import futures.stream
 * import futures.stream.StreamExt
 *
 * // From the zeroth to the third power of two:
 * var curr = 1
 * var pow2 = List(4) { ({
 *     val tmp = curr
 *     curr *= 2
 *     tmp
 * })() }
 * check(1 == pow2.next())
 * check(2 == pow2.next())
 * check(4 == pow2.next())
 * check(8 == pow2.next())
 * // ... and now we're done
 * check(null == pow2.next())
 * ```
 */
public fun <A> repeatWith(repeater: () -> A): RepeatWith<() -> A> = assertStream<Any?>(RepeatWith(repeater = repeater))
