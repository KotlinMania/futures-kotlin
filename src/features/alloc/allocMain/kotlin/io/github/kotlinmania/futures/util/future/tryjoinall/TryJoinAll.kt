// port-lint: source future/try_join_all.rs
package io.github.kotlinmania.futures.util.future.tryjoinall

import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.util.abortable.tryPoll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.joinall.SMALL
import io.github.kotlinmania.futures.util.future.joinall.iterPinMut
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.tryfuture.intofuture.IntoFuture
import io.github.kotlinmania.futures.util.future.trymaybedone.TryMaybeDone
import io.github.kotlinmania.futures.util.stream.futuresordered.FuturesOrdered
import io.github.kotlinmania.futures.util.stream.futuresordered.fromIteratorFromIterFuturesOrderedFut
import io.github.kotlinmania.futures.util.stream.trystream.trycollect.TryCollect
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.mem.replace
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

// Definition of the `TryJoinAll` combinator, waiting for all of a list of
// futures to finish with either success or error.

public sealed class FinalState<E> {
    public class Pending<E>() : FinalState<E>()
    public class AllDone<E>() : FinalState<E>()
    public data class Error<E>(public var value: E) : FinalState<E>()
}

/**
 * Future for the [tryJoinAll] function.
 */
public open class TryJoinAll<F> internal constructor(
    kindCtorArg: TryJoinAllKind<F>,
) : Future<Result<Vec<Ok, Global>, Error>> where F : TryFuture {
    public var kind: TryJoinAllKind<F> = kindCtorArg
        internal set

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        when (val matchVal = this.kind) {
            is TryJoinAllKind.Small -> {
                val elems = matchVal.elems
                run { DebugStruct(f, "TryJoinAll").field("elems", elems).finish(); Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit) }
            }
            is TryJoinAllKind.Big -> {
                val fut = matchVal.fut
                run { f.append((fut).toString()); Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit) }
            }
        }

    public open fun poll(cx: Context): Poll<Result<Vec<Ok, Global>, Error>> =
        when (val matchVal = this.kind) {
            is TryJoinAllKind.Small -> {
                val elems = matchVal.elems
                var state = FinalState.AllDone()
                for (elem in iterPinMut(elems.asMut())) {
                    run {
                        val matchVal1 = elem.tryPoll(cx)
                        when {
                            matchVal1 is Poll.Pending -> state = FinalState.Pending()
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> {}
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> {
                                val e = matchVal1.value.errValue()
                                state = FinalState.Error(e)
                                break
                            }
                            else -> error("unreachable")
                        }
                    }
                }
                when (state) {
                    is FinalState.Pending -> Poll.Pending()
                    is FinalState.AllDone -> {
                        val elems1 = replace(elems, Box.pin(listOf()))
                        val results = iterPinMut(elems1.asMut()).map({ e1 -> e1.takeOutput().unwrap() }).collect()
                        Poll.Ready(ok(results))
                    }
                    is FinalState.Error -> {
                        val (e1) = state
                        replace(elems, Box.pin(listOf()))
                        Poll.Ready(err(e1))
                    }
                }
            }
            is TryJoinAllKind.Big -> {
                val fut = matchVal.fut
                Pin.new(fut).poll(cx)
            }
        }

    public companion object {
        public operator fun <F> invoke(
            kind: TryJoinAllKind<F>,
        ): TryJoinAll<F> where F : TryFuture = TryJoinAll<F>(
            kindCtorArg = kind,
        )

        public fun <F, T : Iterable<F>> fromIter(iter: T): TryJoinAll<F> where F : TryFuture = tryJoinAll(iter)
    }
}

public sealed class TryJoinAllKind<F> {
    public class Small<F> internal constructor(elemsCtorArg: Pin<List<TryMaybeDone<IntoFuture<F>>>>) : TryJoinAllKind<F>() {
        public var elems: Pin<List<TryMaybeDone<IntoFuture<F>>>> = elemsCtorArg
            internal set

        public operator fun component1(): Pin<List<TryMaybeDone<IntoFuture<F>>>> = this.elems

        public fun copy(elems: Pin<List<TryMaybeDone<IntoFuture<F>>>> = this.elems): Small<F> = Small<F>(elemsCtorArg = elems)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Small<*>) return false
            if (this.elems != other.elems) return false
            return true
        }

        override fun hashCode(): Int = this.elems.hashCode()

        public companion object {
            public operator fun <F> invoke(
                elems: Pin<List<TryMaybeDone<IntoFuture<F>>>>,
            ): Small<F> = Small<F>(
                elemsCtorArg = elems,
            )
        }
    }
    public class Big<F> internal constructor(futCtorArg: TryCollect<FuturesOrdered<IntoFuture<F>, Result<Fut.Ok, Fut.Error>>, Vec<Ok, Global>>) : TryJoinAllKind<F>() {
        public var fut: TryCollect<FuturesOrdered<IntoFuture<F>, Result<Fut.Ok, Fut.Error>>, Vec<Ok, Global>> = futCtorArg
            internal set

        public operator fun component1(): TryCollect<FuturesOrdered<IntoFuture<F>, Result<Fut.Ok, Fut.Error>>, Vec<Ok, Global>> = this.fut

        public fun copy(fut: TryCollect<FuturesOrdered<IntoFuture<F>, Result<Fut.Ok, Fut.Error>>, Vec<Ok, Global>> = this.fut): Big<F> = Big<F>(futCtorArg = fut)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Big<*>) return false
            if (this.fut != other.fut) return false
            return true
        }

        override fun hashCode(): Int = this.fut.hashCode()

        public companion object {
            public operator fun <F> invoke(
                fut: TryCollect<FuturesOrdered<IntoFuture<F>, Result<Fut.Ok, Fut.Error>>, Vec<Ok, Global>>,
            ): Big<F> = Big<F>(
                futCtorArg = fut,
            )
        }
    }
}

/**
 * Creates a future which represents either a collection of the results of the
 * futures given or an error.
 *
 * The returned future will drive execution for all of its underlying futures,
 * collecting the results into a destination `Vec<T>` in the same order as they
 * were provided.
 *
 * If any future returns an error then all other futures will be canceled and
 * an error will be returned immediately. If all futures complete successfully,
 * however, then the returned future will succeed with a `Vec` of all the
 * successful results.
 *
 * This function is only available when the `std` or `alloc` feature of this
 * library is activated, and it is activated by default.
 *
 * # See Also
 *
 * `tryJoinAll` will switch to the more powerful [FuturesOrdered] for performance
 * reasons if the number of futures is large. You may want to look into using it or
 * it's counterpart [`FuturesUnordered`][stream.FuturesUnordered] directly.
 *
 * Some examples for additional functionality provided by these are:
 *
 *  * Adding new futures to the set even after it has been started.
 *
 *  * Only polling the specific futures that have been woken. In cases where
 *    you have a lot of futures this will result in much more efficient polling.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.err
 * import futures.future.ok
 * import futures.future.tryJoinAll
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val futures = Vec.from(listOf(ok<UInt, UInt>(1), ok<UInt, UInt>(2), ok<UInt, UInt>(3)))
 * check((tryJoinAll(futures)).rustEquals(Result.Ok(Vec.from(listOf(1, 2, 3)))))
 * val futures1 = Vec.from(listOf(ok<UInt, UInt>(1), err<UInt, UInt>(2), ok<UInt, UInt>(3)))
 * check((tryJoinAll(futures1)).rustEquals(Result.Err(2)))
 * ```
 */
public fun <I> tryJoinAll(iter: I): TryJoinAll<Item> {
    val iter1 = iter.map({ it.intoFuture() })
    run {
        val kind = TryJoinAllKind.Small(elems = iter1.map({ TryMaybeDone.Future(it) }).toMutableList().into())
        assertFuture<Any?>(TryJoinAll(kind = kind))
    }
    return run {
        val kind1 =
            run {
                val matchVal = iter1.sizeHint().second
                when {
                    matchVal != null && matchVal <= SMALL -> TryJoinAllKind.Small(elems = iter1.map({ TryMaybeDone.Future(it) }).toMutableList().into())
                    else -> TryJoinAllKind.Big(fut = fromIteratorFromIterFuturesOrderedFut(iter1).tryCollect())
                }
            }
        assertFuture<Any?>(TryJoinAll(kind = kind1))
    }
}
