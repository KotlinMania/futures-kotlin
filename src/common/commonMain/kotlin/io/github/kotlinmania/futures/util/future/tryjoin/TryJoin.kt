// port-lint: source future/try_join.rs
package io.github.kotlinmania.futures.util.future.tryjoin

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.trymaybedone.tryMaybeDone
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.result.Result

public fun <Fut1, Fut2> TryJoin<Fut1, Fut2>.fmt(f: StringBuilder): Result<Unit, Error> where Fut1 : TryFuture, Fut2 : TryFuture = run { DebugStruct(f, "TryJoin").field("Fut1", this.fut1).field("Fut2", this.fut2).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <Fut1, Fut2> TryJoin.Companion.new(fut1: Fut1, fut2: Fut2): TryJoin<Fut1, Fut2> where Fut1 : TryFuture, Fut2 : TryFuture<Error> = TryJoin(fut1 = tryMaybeDone(fut1), fut2 = tryMaybeDone(fut2))

public fun <Fut1, Fut2> TryJoin<Fut1, Fut2>.poll(cx: Context): Poll<Result<Pair<Ok, Ok>, Error>> where Fut1 : TryFuture, Fut2 : TryFuture<Error> {
    var allDone = true
    val futures = this.project()
    allDone = allDone and when (val tryResult = futures.fut1.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    allDone = allDone and when (val tryResult = futures.fut2.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    return if (allDone) {
        Poll.Ready(ok(Pair(futures.fut1.takeOutput().unwrap(), futures.fut2.takeOutput().unwrap())))
    } else {
        Poll.Pending
    }
}

public fun <Fut1, Fut2, Fut3> TryJoin3<Fut1, Fut2, Fut3>.fmt(f: StringBuilder): Result<Unit, Error> where Fut1 : TryFuture, Fut2 : TryFuture, Fut3 : TryFuture = run { DebugStruct(f, "TryJoin3").field("Fut1", this.fut1).field("Fut2", this.fut2).field("Fut3", this.fut3).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <Fut1, Fut2, Fut3> TryJoin3.Companion.new(fut1: Fut1, fut2: Fut2, fut3: Fut3): TryJoin3<Fut1, Fut2, Fut3> where Fut1 : TryFuture, Fut2 : TryFuture<Error>, Fut3 : TryFuture<Error> = TryJoin3(fut1 = tryMaybeDone(fut1), fut2 = tryMaybeDone(fut2), fut3 = tryMaybeDone(fut3))

public fun <Fut1, Fut2, Fut3> TryJoin3<Fut1, Fut2, Fut3>.poll(cx: Context): Poll<Result<Triple<Ok, Ok, Ok>, Error>> where Fut1 : TryFuture, Fut2 : TryFuture<Error>, Fut3 : TryFuture<Error> {
    var allDone = true
    val futures = this.project()
    allDone = allDone and when (val tryResult = futures.fut1.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    allDone = allDone and when (val tryResult = futures.fut2.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    allDone = allDone and when (val tryResult = futures.fut3.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    return if (allDone) {
        Poll.Ready(ok(Triple(futures.fut1.takeOutput().unwrap(), futures.fut2.takeOutput().unwrap(), futures.fut3.takeOutput().unwrap())))
    } else {
        Poll.Pending
    }
}

public fun <Fut1, Fut2, Fut3, Fut4> TryJoin4<Fut1, Fut2, Fut3, Fut4>.fmt(f: StringBuilder): Result<Unit, Error> where Fut1 : TryFuture, Fut2 : TryFuture, Fut3 : TryFuture, Fut4 : TryFuture = run { DebugStruct(f, "TryJoin4").field("Fut1", this.fut1).field("Fut2", this.fut2).field("Fut3", this.fut3).field("Fut4", this.fut4).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <Fut1, Fut2, Fut3, Fut4> TryJoin4.Companion.new(fut1: Fut1, fut2: Fut2, fut3: Fut3, fut4: Fut4): TryJoin4<Fut1, Fut2, Fut3, Fut4> where Fut1 : TryFuture, Fut2 : TryFuture<Error>, Fut3 : TryFuture<Error>, Fut4 : TryFuture<Error> = TryJoin4(fut1 = tryMaybeDone(fut1), fut2 = tryMaybeDone(fut2), fut3 = tryMaybeDone(fut3), fut4 = tryMaybeDone(fut4))

public fun <Fut1, Fut2, Fut3, Fut4> TryJoin4<Fut1, Fut2, Fut3, Fut4>.poll(cx: Context): Poll<Result<List<Any?>, Error>> where Fut1 : TryFuture, Fut2 : TryFuture<Error>, Fut3 : TryFuture<Error>, Fut4 : TryFuture<Error> {
    var allDone = true
    val futures = this.project()
    allDone = allDone and when (val tryResult = futures.fut1.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    allDone = allDone and when (val tryResult = futures.fut2.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    allDone = allDone and when (val tryResult = futures.fut3.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    allDone = allDone and when (val tryResult = futures.fut4.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    return if (allDone) {
        Poll.Ready(ok(listOf(futures.fut1.takeOutput().unwrap(), futures.fut2.takeOutput().unwrap(), futures.fut3.takeOutput().unwrap(), futures.fut4.takeOutput().unwrap())))
    } else {
        Poll.Pending
    }
}

public fun <Fut1, Fut2, Fut3, Fut4, Fut5> TryJoin5<Fut1, Fut2, Fut3, Fut4, Fut5>.fmt(f: StringBuilder): Result<Unit, Error> where Fut1 : TryFuture, Fut2 : TryFuture, Fut3 : TryFuture, Fut4 : TryFuture, Fut5 : TryFuture = run { DebugStruct(f, "TryJoin5").field("Fut1", this.fut1).field("Fut2", this.fut2).field("Fut3", this.fut3).field("Fut4", this.fut4).field("Fut5", this.fut5).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <Fut1, Fut2, Fut3, Fut4, Fut5> TryJoin5.Companion.new(fut1: Fut1, fut2: Fut2, fut3: Fut3, fut4: Fut4, fut5: Fut5): TryJoin5<Fut1, Fut2, Fut3, Fut4, Fut5> where Fut1 : TryFuture, Fut2 : TryFuture<Error>, Fut3 : TryFuture<Error>, Fut4 : TryFuture<Error>, Fut5 : TryFuture<Error> = TryJoin5(fut1 = tryMaybeDone(fut1), fut2 = tryMaybeDone(fut2), fut3 = tryMaybeDone(fut3), fut4 = tryMaybeDone(fut4), fut5 = tryMaybeDone(fut5))

public fun <Fut1, Fut2, Fut3, Fut4, Fut5> TryJoin5<Fut1, Fut2, Fut3, Fut4, Fut5>.poll(cx: Context): Poll<Result<List<Any?>, Error>> where Fut1 : TryFuture, Fut2 : TryFuture<Error>, Fut3 : TryFuture<Error>, Fut4 : TryFuture<Error>, Fut5 : TryFuture<Error> {
    var allDone = true
    val futures = this.project()
    allDone = allDone and when (val tryResult = futures.fut1.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    allDone = allDone and when (val tryResult = futures.fut2.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    allDone = allDone and when (val tryResult = futures.fut3.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    allDone = allDone and when (val tryResult = futures.fut4.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    allDone = allDone and when (val tryResult = futures.fut5.asMut().poll(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    return if (allDone) {
        Poll.Ready(ok(listOf(futures.fut1.takeOutput().unwrap(), futures.fut2.takeOutput().unwrap(), futures.fut3.takeOutput().unwrap(), futures.fut4.takeOutput().unwrap(), futures.fut5.takeOutput().unwrap())))
    } else {
        Poll.Pending
    }
}

/**
 * Joins the result of two futures, waiting for them both to complete or
 * for one to produce an error.
 *
 * This function will return a new future which awaits both futures to
 * complete. If successful, the returned future will finish with a tuple of
 * both results. If unsuccessful, it will complete with the first error
 * encountered.
 *
 * Note that this function consumes the passed futures and returns a
 * wrapped version of it.
 *
 * # Examples
 *
 * When used on multiple futures that return [Ok], `tryJoin` will return
 * [Ok] of a tuple of the values:
 *
 * ```kotlin
 * import futures.future
 * import futures.future.ready
 * import futures.future.tryJoin
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val a = ready(Result.Ok<Int, Int>(1))
 * val b = ready(Result.Ok<Int, Int>(2))
 * val pair = tryJoin(a, b)
 * check((pair).rustEquals(Result.Ok(Pair(1, 2))))
 * ```
 *
 * If one of the futures resolves to an error, `tryJoin` will return
 * that error:
 *
 * ```kotlin
 * import futures.future
 * import futures.future.ready
 * import futures.future.tryJoin
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val a = ready(Result.Ok<Int, Int>(1))
 * val b = ready(Result.Err<Int, Int>(2))
 * val pair = tryJoin(a, b)
 * check((pair).rustEquals(Result.Err(2)))
 * ```
 */
public fun <Fut1, Fut2> tryJoin(future1: Fut1, future2: Fut2): TryJoin<Fut1, Fut2> where Fut1 : TryFuture, Fut2 : TryFuture<Error> = assertFuture<Any?>(TryJoin.new(future1, future2))

/**
 * Same as [`tryJoin`](tryJoin()), but with more futures.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.ready
 * import futures.future.tryJoin3
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val a = ready(Result.Ok<Int, Int>(1))
 * val b = ready(Result.Ok<Int, Int>(2))
 * val c = ready(Result.Ok<Int, Int>(3))
 * val tuple = tryJoin3(a, b, c)
 * check((tuple).rustEquals(Result.Ok(Triple(1, 2, 3))))
 * ```
 */
public fun <Fut1, Fut2, Fut3> tryJoin3(future1: Fut1, future2: Fut2, future3: Fut3): TryJoin3<Fut1, Fut2, Fut3> where Fut1 : TryFuture, Fut2 : TryFuture<Error>, Fut3 : TryFuture<Error> = assertFuture<Any?>(TryJoin3.new(future1, future2, future3))

/**
 * Same as [`tryJoin`](tryJoin()), but with more futures.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.ready
 * import futures.future.tryJoin4
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val a = ready(Result.Ok<Int, Int>(1))
 * val b = ready(Result.Ok<Int, Int>(2))
 * val c = ready(Result.Ok<Int, Int>(3))
 * val d = ready(Result.Ok<Int, Int>(4))
 * val tuple = tryJoin4(a, b, c, d)
 * check((tuple).rustEquals(Result.Ok(listOf(1, 2, 3, 4))))
 * ```
 */
public fun <Fut1, Fut2, Fut3, Fut4> tryJoin4(future1: Fut1, future2: Fut2, future3: Fut3, future4: Fut4): TryJoin4<Fut1, Fut2, Fut3, Fut4> where Fut1 : TryFuture, Fut2 : TryFuture<Error>, Fut3 : TryFuture<Error>, Fut4 : TryFuture<Error> = assertFuture<Any?>(TryJoin4.new(future1, future2, future3, future4))

/**
 * Same as [`tryJoin`](tryJoin()), but with more futures.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.ready
 * import futures.future.tryJoin5
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val a = ready(Result.Ok<Int, Int>(1))
 * val b = ready(Result.Ok<Int, Int>(2))
 * val c = ready(Result.Ok<Int, Int>(3))
 * val d = ready(Result.Ok<Int, Int>(4))
 * val e = ready(Result.Ok<Int, Int>(5))
 * val tuple = tryJoin5(a, b, c, d, e)
 * check((tuple).rustEquals(Result.Ok(listOf(1, 2, 3, 4, 5))))
 * ```
 */
public fun <Fut1, Fut2, Fut3, Fut4, Fut5> tryJoin5(future1: Fut1, future2: Fut2, future3: Fut3, future4: Fut4, future5: Fut5): TryJoin5<Fut1, Fut2, Fut3, Fut4, Fut5> where Fut1 : TryFuture, Fut2 : TryFuture<Error>, Fut3 : TryFuture<Error>, Fut4 : TryFuture<Error>, Fut5 : TryFuture<Error> = assertFuture<Any?>(TryJoin5.new(future1, future2, future3, future4, future5))
