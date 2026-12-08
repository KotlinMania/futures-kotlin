// port-lint: source future/select_ok.rs
package io.github.kotlinmania.futures.util.future.selectok

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [selectOk] function.
 */
public open class SelectOk<Fut> internal constructor(
    innerCtorArg: Vec<Fut, Global>,
) {
    public var inner: Vec<Fut, Global> = innerCtorArg
        internal set

    public companion object {
        public operator fun <Fut> invoke(
            inner: Vec<Fut, Global>,
        ): SelectOk<Fut> = SelectOk<Fut>(
            innerCtorArg = inner,
        )
    }
}

/**
 * Creates a new future which will select the first successful future over a list of futures.
 *
 * The returned future will wait for any future within `iter` to be ready and Ok. Unlike
 * `selectAll`, this will only return the first successful completion, or the last
 * failure. This is useful in contexts where any success is desired and failures
 * are ignored, unless all the futures fail.
 *
 *  This function is only available when the `std` or `alloc` feature of this
 * library is activated, and it is activated by default.
 *
 * # Panics
 *
 * This function will panic if the iterator specified contains no items.
 */
public fun <I> selectOk(iter: I): SelectOk<Item> {
    val ret = SelectOk(inner = Vec.from(iter.toList()))
    check(!ret.inner.isEmpty()) { "iterator provided to select_ok was empty" }
    return assertFuture<Any?>(ret)
}

public fun <Fut : TryFuture> SelectOk<Fut>.poll(cx: Context): Poll<Result<Pair<Ok, Vec<Fut, Global>>, Error>> {
    // loop until we've either exhausted all errors, a success was hit, or nothing is ready
    while (true) {
        val item =
            (this.inner.mapIndexed { index, item -> Pair(index, item) }).firstNotNullOfOrNull({ (i, f) -> when (val matchVal = f.tryPollUnpin(cx)) {
                is Poll.Pending -> null
                is Poll.Ready -> {
                    val (e) = matchVal
                    Pair(i, e)
                }
            } })
        when (item) {
            null -> {
                // based on the filter above, nothing is ready, return
                return Poll.Pending()
            }
            else -> {
                val idx = item.first
                val res = item.second
                // always remove Ok or Err, if it's not the last Err continue looping
                drop(this.inner.remove(idx))
                when (res) { is Result.Ok -> {
                    val e = res.okValue()
                    val rest = (this.inner).also { this.inner = Vec.new() }
                    return Poll.Ready(ok(Pair(e, rest)))
                }; is Result.Err -> {
                    val e1 = res.errValue()
                    if (this.inner.isEmpty()) {
                        return Poll.Ready(err(e1))
                    }
                } }
            }
        }
    }
}

public fun <Fut : TryFuture, T : Iterable<Fut>> fromIteratorFromIterSelectOkFut(iter: T): SelectOk<Fut> = selectOk(iter)
