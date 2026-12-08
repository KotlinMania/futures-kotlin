// port-lint: source future/select.rs
package io.github.kotlinmania.futures.util.future.select

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.either.Either

/**
 * Future for the [select] function.
 */
public open class Select<A, B>(
    public var inner: Pair<A, B>?,
) {
    public companion object
}

/**
 * Waits for either one of two differently-typed futures to complete.
 *
 * This function will return a new future which awaits for either one of both
 * futures to complete. The returned future will finish with both the value
 * resolved and a future representing the completion of the other work.
 *
 * Note that this function consumes the receiving futures and returns a
 * wrapped version of them.
 *
 * Also note that if both this and the second future have the same
 * output type you can use the `Either.factorFirst` method to
 * conveniently extract out the value at the end.
 *
 * # Examples
 *
 * A simple example
 *
 * ```kotlin
 * import futures.future
 * import futures.future.Either
 * import futures.future.pending
 * import futures.future.ready
 * import futures.future.select
 * import futures.pinMut
 *
 * // These two futures have different types even though their outputs have the same type.
 * val future1 = run {
 *     pending<Unit>()
 *     // will never finish
 *     1
 * }
 * val future2 = ready(2)
 * // `select` requires Future + Unpin bounds
 * pinMut(future1)
 * pinMut(future2)
 * val value = when (val matchVal = select(future1, future2)) {
 *     is Either.Left -> {
 *         val value1 = matchVal.value.first
 *         value1
 *     }
 *     // `value1` is resolved from `future1`
 *     // `_` represents `future2`
 *     is Either.Right -> {
 *         val value2 = matchVal.value.first
 *         value2
 *     }
 * }
 * check(value == 2)
 * ```
 *
 * A more complex example
 *
 * ```kotlin
 * import futures.future
 * import futures.future.Either
 * import futures.future.Future
 * import futures.future.FutureExt
 * import futures.future.select
 *
 * // A poor-man's join implemented on top of select
 * fun <OutputA, OutputB, A, B> join(a: A, b: B): Future<Pair<OutputA, OutputB>> where A : Future<OutputA>, B : Future<OutputB> {
 *     return select(a, b).then({ either ->
 *         when (either) {
 *             is Either.Left -> {
 *                 val x = either.value.first
 *                 val b1 = either.value.second
 *                 b1.map({ y -> Pair(x, y) }).leftFuture()
 *             }
 *             is Either.Right -> {
 *                 val y = either.value.first
 *                 val a1 = either.value.second
 *                 a1.map({ x1 -> Pair(x1, y) }).rightFuture()
 *             }
 *         }
 *     })
 * }
 * ```
 */
public fun <OutputA, OutputB, A, B> select(future1: A, future2: B): Select<A, B> where A : Future<OutputA>, B : Future<OutputB> = assertFuture<Any?>(Select(inner = Pair(future1, future2)))

public fun <OutputA, OutputB, A, B> Select<A, B>.poll(cx: Context): Poll<Either<Pair<OutputA, B>, Pair<OutputB, A>>> where A : Future<OutputA>, B : Future<OutputB> {
    /**
     * When compiled with `- C opt - level = z`, this function will help the compiler eliminate the `None` branch, where
     * `Option.unwrap` does not.
     */
    fun <T> unwrapOption(value: T?): T =
        when (value) {
            null -> error("unreachable")
            else -> {
                val value1 = value
                value1
            }
        }
    val (a, b) = (this.inner ?: error("cannot poll Select twice"))
    when (val matchVal = a.pollUnpin(cx)) {
        is Poll.Ready -> {
            val (value) = matchVal
            return Poll.Ready(Either.Left(Pair(value, unwrapOption(this.inner.also { this.inner = null }).field1)))
        }
        else -> {}
    }
    when (val matchVal1 = b.pollUnpin(cx)) {
        is Poll.Ready -> {
            val (value1) = matchVal1
            return Poll.Ready(Either.Right(Pair(value1, unwrapOption(this.inner.also { this.inner = null }).first)))
        }
        else -> {}
    }
    return Poll.Pending
}

public fun <OutputA, OutputB, A, B> Select<A, B>.isTerminated(): Boolean where A : Future<OutputA>, B : Future<OutputB> = this.inner == null
