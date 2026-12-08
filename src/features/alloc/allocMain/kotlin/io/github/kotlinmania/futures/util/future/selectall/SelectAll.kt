// port-lint: source future/select_all.rs
package io.github.kotlinmania.futures.util.future.selectall

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new

/**
 * Future for the [selectAll] function.
 */
public open class SelectAll<Fut> internal constructor(
    innerCtorArg: Vec<Fut, Global>,
) {
    public var inner: Vec<Fut, Global> = innerCtorArg
        internal set

    /**
     * Consumes this combinator, returning the underlying futures.
     */
    public open fun intoInner(): Vec<Fut, Global> = this.inner

    public companion object {
        public operator fun <Fut> invoke(
            inner: Vec<Fut, Global>,
        ): SelectAll<Fut> = SelectAll<Fut>(
            innerCtorArg = inner,
        )
    }
}

/**
 * Creates a new future which will select over a list of futures.
 *
 * The returned future will wait for any future within `iter` to be ready. Upon
 * completion the item resolved will be returned, along with the index of the
 * future that was ready and the list of all the remaining futures.
 *
 * There are no guarantees provided on the order of the list with the remaining
 * futures. They might be swapped around, reversed, or completely random.
 *
 * This function is only available when the `std` or `alloc` feature of this
 * library is activated, and it is activated by default.
 *
 * # Panics
 *
 * This function will panic if the iterator specified contains no items.
 */
public fun <Output, I> selectAll(iter: I): SelectAll<Item> {
    val ret = SelectAll(inner = Vec.from(iter.toList()))
    check(!ret.inner.isEmpty())
    return assertFuture<Any?>(ret)
}

public fun <Output, Fut : Future<Output>> SelectAll<Fut>.poll(cx: Context): Poll<Triple<Output, Int, Vec<Fut, Global>>> {
    val item =
        (this.inner.mapIndexed { index, item -> Pair(index, item) }).firstNotNullOfOrNull({ (i, f) -> when (val matchVal = f.pollUnpin(cx)) {
            is Poll.Pending -> null
            is Poll.Ready -> {
                val (e) = matchVal
                Pair(i, e)
            }
        } })
    return when (item) {
        null -> Poll.Pending()
        else -> {
            val idx = item.first
            val res = item.second
            this.inner.swapRemove(idx)
            val rest = (this.inner).also { this.inner = Vec.new() }
            Poll.Ready(Triple(res, idx, rest))
        }
    }
}

public fun <Output, Fut : Future<Output>, T : Iterable<Fut>> fromIteratorFromIterSelectAllFut(iter: T): SelectAll<Fut> = selectAll(iter)
