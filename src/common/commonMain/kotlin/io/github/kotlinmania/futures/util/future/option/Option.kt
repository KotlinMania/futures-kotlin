// port-lint: source future/option.rs
package io.github.kotlinmania.futures.util.future.option

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.pinprojectlite.pinProject

// Definition of the `Option` (optional step) combinator

public fun <F> defaultOptionFutureF(): OptionFuture<F> = OptionFuture(inner = null)

public fun <Output, F : Future<Output>> OptionFuture<F>.poll(cx: Context): Poll<Output?> =
    when (val matchVal = this.project().inner.asPinMut()) {
        null -> Poll.Ready(null)
        else -> {
            val x = matchVal
            x.poll(cx).map({ it })
        }
    }

public fun <F : FusedFuture> OptionFuture<F>.isTerminated(): Boolean =
    when (val matchVal = this.inner) {
        null -> true
        else -> {
            val x = matchVal
            x.isTerminated()
        }
    }

public fun <T> fromOptionFutureT(option: T?): OptionFuture<T> = OptionFuture(inner = option)
