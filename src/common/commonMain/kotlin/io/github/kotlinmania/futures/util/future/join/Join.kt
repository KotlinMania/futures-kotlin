// port-lint: source future/join.rs
package io.github.kotlinmania.futures.util.future.join

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.pinprojectlite.pinProject

/**
 * Joins the result of two futures, waiting for them both to complete.
 *
 * This function will return a new future which awaits both futures to
 * complete. The returned future will finish with a tuple of both results.
 *
 * Note that this function consumes the passed futures and returns a
 * wrapped version of it.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.join
 *
 * val a = 1
 * val b = 2
 * val pair = join(a, b)
 * check(pair == Pair(1, 2))
 * ```
 */
public fun <OutputFut1, OutputFut2, Fut1, Fut2> join(future1: Fut1, future2: Fut2): Join<Fut1, Fut2> where Fut1 : Future<OutputFut1>, Fut2 : Future<OutputFut2> {
    val f = Join.new(future1, future2)
    return assertFuture<Any?>(f)
}

/**
 * Same as [`join`](join()), but with more futures.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.join3
 *
 * val a = 1
 * val b = 2
 * val c = 3
 * val tuple = join3(a, b, c)
 * check(tuple == Triple(1, 2, 3))
 * ```
 */
public fun <OutputFut1, OutputFut2, OutputFut3, Fut1, Fut2, Fut3> join3(future1: Fut1, future2: Fut2, future3: Fut3): Join3<Fut1, Fut2, Fut3> where Fut1 : Future<OutputFut1>, Fut2 : Future<OutputFut2>, Fut3 : Future<OutputFut3> {
    val f = Join3.new(future1, future2, future3)
    return assertFuture<Any?>(f)
}

/**
 * Same as [`join`](join()), but with more futures.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.join4
 *
 * val a = 1
 * val b = 2
 * val c = 3
 * val d = 4
 * val tuple = join4(a, b, c, d)
 * check(tuple == listOf(1, 2, 3, 4))
 * ```
 */
public fun <OutputFut1, OutputFut2, OutputFut3, OutputFut4, Fut1, Fut2, Fut3, Fut4> join4(future1: Fut1, future2: Fut2, future3: Fut3, future4: Fut4): Join4<Fut1, Fut2, Fut3, Fut4> where Fut1 : Future<OutputFut1>, Fut2 : Future<OutputFut2>, Fut3 : Future<OutputFut3>, Fut4 : Future<OutputFut4> {
    val f = Join4.new(future1, future2, future3, future4)
    return assertFuture<Any?>(f)
}

/**
 * Same as [`join`](join()), but with more futures.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.join5
 *
 * val a = 1
 * val b = 2
 * val c = 3
 * val d = 4
 * val e = 5
 * val tuple = join5(a, b, c, d, e)
 * check(tuple == listOf(1, 2, 3, 4, 5))
 * ```
 */
public fun <OutputFut1, OutputFut2, OutputFut3, OutputFut4, OutputFut5, Fut1, Fut2, Fut3, Fut4, Fut5> join5(future1: Fut1, future2: Fut2, future3: Fut3, future4: Fut4, future5: Fut5): Join5<Fut1, Fut2, Fut3, Fut4, Fut5> where Fut1 : Future<OutputFut1>, Fut2 : Future<OutputFut2>, Fut3 : Future<OutputFut3>, Fut4 : Future<OutputFut4>, Fut5 : Future<OutputFut5> {
    val f = Join5.new(future1, future2, future3, future4, future5)
    return assertFuture<Any?>(f)
}
