// port-lint: source future/either.rs
package io.github.kotlinmania.futures.util.future.either

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getUncheckedMut
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

/**
 * Combines two different futures, streams, or sinks having the same associated types into a single type.
 *
 * This is useful when conditionally choosing between two distinct future types:
 *
 * ```kotlin
 * import futures.future.Either
 *
 * val cond = true
 * val fut = if (cond) {
 *     Either.Left(12)
 * } else {
 *     Either.Right(44)
 * }
 * check(fut == 12)
 * ```
 */
public sealed class Either<A, B> {
    /**
     * First branch of the type
     */
    public data class Left<A, B>(public var value: A) : Either<A, B>()
    /**
     * Second branch of the type
     */
    public data class Right<A, B>(public var value: B) : Either<A, B>()

    /**
     * Convert `Pin<Either<A, B >>` to `Either<Pin<A>, Pin<B >>`,
     * pinned projections of the inner variants.
     */
    public open fun asPinRef(): Either<Pin<A>, Pin<B>> {
        // SAFETY: We can use `newUnchecked` because the `inner` parts are
        // guaranteed to be pinned, as they come from `self` which is pinned.
        return when (val matchVal = this.getRef()) {
            is Either.Left -> {
                val (inner) = matchVal
                Either.Left(Pin.newUnchecked(inner))
            }
            is Either.Right -> {
                val (inner1) = matchVal
                Either.Right(Pin.newUnchecked(inner1))
            }
        }
    }

    /**
     * Convert `Pin<Either<A, B >>` to `Either<Pin<A>, Pin<B >>`,
     * pinned projections of the inner variants.
     */
    public open fun asPinMut(): Either<Pin<A>, Pin<B>> {
        // SAFETY: `getUncheckedMut` is fine because we don't move anything.
        // We can use `newUnchecked` because the `inner` parts are guaranteed
        // to be pinned, as they come from `self` which is pinned, and we never
        // offer an unpinned `A` or `B` through `Pin<Self>`. We
        // also don't have an implementation of `Drop`, nor manual `Unpin`.
        return when (val matchVal = this.getUncheckedMut()) {
            is Either.Left -> {
                val (inner) = matchVal
                Either.Left(Pin.newUnchecked(inner))
            }
            is Either.Right -> {
                val (inner1) = matchVal
                Either.Right(Pin.newUnchecked(inner1))
            }
        }
    }
}

/**
 * Factor out a homogeneous type from an either of pairs.
 *
 * Here, the homogeneous type is the first element of the pairs.
 */
public fun <A, B, T> Either<Pair<T, A>, Pair<T, B>>.factorFirst(): Pair<T, Either<A, B>> =
    when (this) {
        is Either.Left -> {
            val x = this.value.first
            val a = this.value.second
            Pair(x, Either.Left(a))
        }
        is Either.Right -> {
            val x1 = this.value.first
            val b = this.value.second
            Pair(x1, Either.Right(b))
        }
    }

/**
 * Factor out a homogeneous type from an either of pairs.
 *
 * Here, the homogeneous type is the second element of the pairs.
 */
public fun <A, B, T> Either<Pair<A, T>, Pair<B, T>>.factorSecond(): Pair<Either<A, B>, T> =
    when (this) {
        is Either.Left -> {
            val a = this.value.first
            val x = this.value.second
            Pair(Either.Left(a), x)
        }
        is Either.Right -> {
            val b = this.value.first
            val x1 = this.value.second
            Pair(Either.Right(b), x1)
        }
    }

/**
 * Extract the value of an either over two equivalent types.
 */
public fun <T> Either<T, T>.intoInner(): T =
    when (this) {
        is Either.Left -> {
            val (x) = this
            x
        }
        is Either.Right -> {
            val (x1) = this
            x1
        }
    }

public fun <Output, A, B> Either<A, B>.poll(cx: Context): Poll<Output> where A : Future<Output>, B : Future<Output> =
    when (val matchVal = this.asPinMut()) {
        is Either.Left -> {
            val (x) = matchVal
            x.poll(cx)
        }
        is Either.Right -> {
            val (x1) = matchVal
            x1.poll(cx)
        }
    }

public fun <A, B> Either<A, B>.isTerminated(): Boolean where A : FusedFuture, B : FusedFuture<Output> =
    when (this) {
        is Either.Left -> {
            val (x) = this
            x.isTerminated()
        }
        is Either.Right -> {
            val (x1) = this
            x1.isTerminated()
        }
    }

public fun <A, B> Either<A, B>.pollNext(cx: Context): Poll<Item?> where A : Stream, B : Stream<Item> =
    when (val matchVal = this.asPinMut()) {
        is Either.Left -> {
            val (x) = matchVal
            x.pollNext(cx)
        }
        is Either.Right -> {
            val (x1) = matchVal
            x1.pollNext(cx)
        }
    }

public fun <A, B> Either<A, B>.sizeHint(): Pair<Int, Int?> where A : Stream, B : Stream<Item> =
    when (this) {
        is Either.Left -> {
            val (x) = this
            x.sizeHint()
        }
        is Either.Right -> {
            val (x1) = this
            x1.sizeHint()
        }
    }
