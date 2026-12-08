// port-lint: source future/try_select.rs
package io.github.kotlinmania.futures.util.future.tryselect

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.either.Either
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [trySelect] function.
 */
public open class TrySelect<A, B>(
    public var inner: Pair<A, B>?,
) {
    public companion object
}

public typealias EitherOk<A, B> = Either<Pair<Ok, B>, Pair<Ok, A>>

public typealias EitherErr<A, B> = Either<Pair<Error, B>, Pair<Error, A>>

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
 * success/error type you can use the `Either.factorFirst` method to
 * conveniently extract out the value at the end.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.Either
 * import futures.future.Future
 * import futures.future.FutureExt
 * import futures.future.TryFuture
 * import futures.future.TryFutureExt
 * import futures.future.err
 * import futures.future.trySelect
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * // A poor-man's tryJoin implemented on top of select
 * fun <A, B, E> tryJoin(a: A, b: B): TryFuture<Pair<Ok, Ok>, E> where A : TryFuture<E>, B : TryFuture<E> {
 *     return trySelect(a, b).then({ res ->
 *         when {
 *             res is Result.Ok && res.okValue() is Either.Left -> {
 *                 val okValueVal = res.okValue()
 *                 val x = (okValueVal as Either.Left).value.first
 *                 val b1 = (okValueVal as Either.Left).value.second
 *                 b1.mapOk({ y -> Pair(x, y) })
 *             }
 *             res is Result.Ok && res.okValue() is Either.Right -> {
 *                 val okValueVal1 = res.okValue()
 *                 val y = (okValueVal1 as Either.Right).value.first
 *                 val a1 = (okValueVal1 as Either.Right).value.second
 *                 a1.mapOk({ x1 -> Pair(x1, y) })
 *             }
 *             res is Result.Err && res.errValue() is Either.Left -> {
 *                 val errValueVal = res.errValue()
 *                 val e = (errValueVal as Either.Left).value.first
 *                 err(e)
 *             }
 *             res is Result.Err && res.errValue() is Either.Right -> {
 *                 val errValueVal1 = res.errValue()
 *                 val e1 = (errValueVal1 as Either.Right).value.first
 *                 err(e1)
 *             }
 *             else -> error("unreachable")
 *         }
 *     })
 * }
 * ```
 */
public fun <A, B> trySelect(future1: A, future2: B): TrySelect<A, B> where A : TryFuture, B : TryFuture = assertFuture<Any?>(TrySelect(inner = Pair(future1, future2)))

public fun <A, B> TrySelect<A, B>.poll(cx: Context): Poll<Result<EitherOk<A, B>, EitherErr<A, B>>> where A : TryFuture, B : TryFuture {
    var (a, b) = (this.inner.also { this.inner = null } ?: error("cannot poll Select twice"))
    return run {
        val matchVal = a.tryPollUnpin(cx)
        when {
            matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                val x = matchVal.value.errValue()
                Poll.Ready(err(Either.Left(Pair(x, b))))
            }
            matchVal is Poll.Ready && matchVal.value is Result.Ok -> {
                val x1 = matchVal.value.okValue()
                Poll.Ready(ok(Either.Left(Pair(x1, b))))
            }
            else -> run {
                val matchVal1 = b.tryPollUnpin(cx)
                when {
                    matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> {
                        val x2 = matchVal1.value.errValue()
                        Poll.Ready(err(Either.Right(Pair(x2, a))))
                    }
                    matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> {
                        val x3 = matchVal1.value.okValue()
                        Poll.Ready(ok(Either.Right(Pair(x3, a))))
                    }
                    else -> {
                        this.inner = Pair(a, b)
                        Poll.Pending
                    }
                }
            }
        }
    }
}
