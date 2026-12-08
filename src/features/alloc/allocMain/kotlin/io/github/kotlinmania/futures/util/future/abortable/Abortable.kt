// port-lint: source future/abortable.rs
package io.github.kotlinmania.futures.util.future.abortable

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.util.abortable.AbortHandle
import io.github.kotlinmania.futures.util.abortable.Abortable
import io.github.kotlinmania.futures.util.abortable.new
import io.github.kotlinmania.futures.util.future.assertFuture

/**
 * Creates a new `Abortable` future and an `AbortHandle` which can be used to stop it.
 *
 * This function is a convenient (but less flexible) alternative to calling
 * `AbortHandle.new` and `Abortable.new` manually.
 *
 * This function is only available when the `std` or `alloc` feature of this
 * library is activated, and it is activated by default.
 */
public fun <Output, Fut> abortable(future: Fut): Pair<Abortable<Fut>, AbortHandle> where Fut : Future<Output> {
    val (handle, reg) = AbortHandle.newPair()
    val abortable = assertFuture<Any?>(Abortable.new(future, reg))
    return Pair(abortable, handle)
}
