// port-lint: source future/pending.rs
package io.github.kotlinmania.futures.util.future.pending

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.rustlang.core.marker.PhantomData

/**
 * Future for the [pending] function.
 */
public open class Pending<T>(
    public var data: PhantomData<T>,
) : FusedFuture, Future<T> {
    public open fun isTerminated(): Boolean = true

    public open fun poll(arg0: Context): Poll<T> = Poll.Pending

    public open fun clone(): Pending<T> = pending()

    public companion object
}

/**
 * Creates a future which never resolves, representing a computation that never
 * finishes.
 *
 * The returned future will forever return [Poll.Pending].
 *
 * # Examples
 *
 * ```ignore
 * # futures.executor.blockOn(async {
 * use futures.future;
 *
 * let future = future.pending();
 * let () = future.await;
 * unreachable();
 * # });
 * ```
 */
public fun <T> pending(): Pending<T> = assertFuture<Any?>(Pending<T>(data = PhantomData))
