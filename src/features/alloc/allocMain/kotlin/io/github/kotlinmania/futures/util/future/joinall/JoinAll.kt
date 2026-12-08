// port-lint: source future/join_all.rs
package io.github.kotlinmania.futures.util.future.joinall

import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.maybedone.MaybeDone
import io.github.kotlinmania.futures.util.stream.futuresordered.FuturesOrdered
import io.github.kotlinmania.futures.util.stream.futuresordered.fromIteratorFromIterFuturesOrderedFut
import io.github.kotlinmania.futures.util.stream.stream.collect.Collect
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.mem.TransparentTypeLayout
import io.github.kotlinmania.rustlang.core.mem.TypeLayout
import io.github.kotlinmania.rustlang.core.mem.UnresolvedTypeLayout
import io.github.kotlinmania.rustlang.core.mem.allocateNativeCell
import io.github.kotlinmania.rustlang.core.mem.replace
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.mutptr.asMut
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getUncheckedMut
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

// Definition of the `JoinAll` combinator, waiting for all of a list of futures
// to finish.

public fun <T> iterPinMut(slice: Pin<MutableList<T>>): Iterator<Pin<T>> {
    // Safety: `std` _could_ make this unsound if it were to decide Pin's
    // invariants aren't required to transmit through slices. Otherwise this has
    // the same safety as a normal field pin projection.
    return slice.getUncheckedMut().iterMut().map({ t -> Pin.newUnchecked(t) }).iterator()
}

/**
 * Future for the [joinAll] function.
 */
public open class JoinAll<F, Output> internal constructor(
    public val fieldStorage: MutPtr,
    public val fieldLayout: TypeLayout<JoinAllKind<F, Output>> = UnresolvedTypeLayout(),
) : Future<Vec<Output, Global>> where F : Future<Output> {
    public var kind: JoinAllKind<F, Output>
        get() = fieldLayout.readNative(fieldStorage.rawAddress)
        internal set(value) { fieldLayout.writeNative(fieldStorage.rawAddress, value) }

    internal constructor(kind: JoinAllKind<F, Output>, fieldLayout: TypeLayout<JoinAllKind<F, Output>> = UnresolvedTypeLayout()) : this(allocateNativeCell(kind, fieldLayout), fieldLayout)

    public fun pointerLayout(): TypeLayout<JoinAll<F, Output>> = TransparentTypeLayout(fieldLayout, { ptr, layout -> JoinAll<F, Output>(ptr, layout) }, { it.kind })

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        when (val matchVal = this.kind) {
            is JoinAllKind.Small -> {
                val elems = matchVal.elems
                run { DebugStruct(f, "JoinAll").field("elems", elems).finish(); Result.Ok<Unit, Error>(Unit) }
            }
            is JoinAllKind.Big -> {
                val fut = matchVal.fut
                run { f.append((fut).toString()); Result.Ok<Unit, Error>(Unit) }
            }
        }

    public open fun poll(cx: Context): Poll<Vec<Output, Global>> =
        when (val matchVal = this.kind) {
            is JoinAllKind.Small -> {
                val elems = matchVal.elems
                var allDone = true
                for (elem in iterPinMut(elems.asMut())) {
                    if (elem.poll(cx).isPending()) {
                        allDone = false
                    }
                }
                if (allDone) {
                    val elems1 = replace(elems, Box.pin(listOf()))
                    val result = iterPinMut(elems1.asMut()).map({ e -> e.takeOutput().unwrap() }).collect()
                    Poll.Ready(result)
                } else {
                    Poll.Pending()
                }
            }
            is JoinAllKind.Big -> {
                val fut = matchVal.fut
                Pin.new(fut).poll(cx)
            }
        }

    public companion object {
        public operator fun <F, Output> invoke(kind: JoinAllKind<F, Output>, fieldLayout: TypeLayout<JoinAllKind<F, Output>> = UnresolvedTypeLayout()): JoinAll<F, Output> where F : Future<Output> = JoinAll<F, Output>(kind, fieldLayout)

        public fun <F, Output> fromFieldStorage(fieldStorage: MutPtr, fieldLayout: TypeLayout<JoinAllKind<F, Output>> = UnresolvedTypeLayout()): JoinAll<F, Output> where F : Future<Output> = JoinAll<F, Output>(fieldStorage, fieldLayout)

        public fun <Output, F, T : Iterable<F>> fromIter(iter: T): JoinAll<F, Output> where F : Future<Output> = joinAll(iter)
    }
}

public val SMALL: Int = 30

public sealed class JoinAllKind<F, Output> {
    public class Small<F, Output> internal constructor(elemsCtorArg: Pin<List<MaybeDone<F, Output>>>) : JoinAllKind<F, Output>() {
        public var elems: Pin<List<MaybeDone<F, Output>>> = elemsCtorArg
            internal set

        public operator fun component1(): Pin<List<MaybeDone<F, Output>>> = this.elems

        public fun copy(elems: Pin<List<MaybeDone<F, Output>>> = this.elems): Small<F, Output> = Small<F, Output>(elemsCtorArg = elems)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Small<*>) return false
            if (this.elems != other.elems) return false
            return true
        }

        override fun hashCode(): Int = this.elems.hashCode()

        public companion object {
            public operator fun <F, Output> invoke(
                elems: Pin<List<MaybeDone<F, Output>>>,
            ): Small<F, Output> = Small<F, Output>(
                elemsCtorArg = elems,
            )
        }
    }
    public class Big<F, Output> internal constructor(futCtorArg: Collect<FuturesOrdered<F, Output>, Vec<Output, Global>>) : JoinAllKind<F, Output>() {
        public var fut: Collect<FuturesOrdered<F, Output>, Vec<Output, Global>> = futCtorArg
            internal set

        public operator fun component1(): Collect<FuturesOrdered<F, Output>, Vec<Output, Global>> = this.fut

        public fun copy(fut: Collect<FuturesOrdered<F, Output>, Vec<Output, Global>> = this.fut): Big<F, Output> = Big<F, Output>(futCtorArg = fut)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Big<*>) return false
            if (this.fut != other.fut) return false
            return true
        }

        override fun hashCode(): Int = this.fut.hashCode()

        public companion object {
            public operator fun <F, Output> invoke(
                fut: Collect<FuturesOrdered<F, Output>, Vec<Output, Global>>,
            ): Big<F, Output> = Big<F, Output>(
                futCtorArg = fut,
            )
        }
    }
}

/**
 * Creates a future which represents a collection of the outputs of the futures
 * given.
 *
 * The returned future will drive execution for all of its underlying futures,
 * collecting the results into a destination `Vec<T>` in the same order as they
 * were provided.
 *
 * This function is only available when the `std` or `alloc` feature of this
 * library is activated, and it is activated by default.
 *
 * # See Also
 *
 * `joinAll` will switch to the more powerful [FuturesOrdered] for performance
 * reasons if the number of futures is large. You may want to look into using it or
 * its counterpart [`FuturesUnordered`][stream.FuturesUnordered] directly.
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
 * import futures.future.joinAll
 *
 * fun foo(i: UInt): UInt {
 *     return i
 * }
 * val futures = Vec.from(listOf(foo(1u), foo(2u), foo(3u)))
 * check(joinAll(futures) == listOf(1, 2, 3))
 * ```
 */
public fun <Output, I> joinAll(iter: I): JoinAll<Item, Output> {
    val iter1 = iter.iterator()
    run {
        val kind = JoinAllKind.Small(elems = iter1.map({ MaybeDone.Future(it) }).toMutableList().into())
        assertFuture<Any?>(JoinAll(kind = kind))
    }
    return run {
        val kind1 =
            run {
                val matchVal = iter1.sizeHint().second
                when {
                    matchVal != null && matchVal <= SMALL -> JoinAllKind.Small(elems = iter1.map({ MaybeDone.Future(it) }).toMutableList().into())
                    else -> JoinAllKind.Big(fut = fromIteratorFromIterFuturesOrderedFut(iter1).collect())
                }
            }
        assertFuture<Any?>(JoinAll(kind = kind1))
    }
}
