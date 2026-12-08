// port-lint: source future/lazy.rs
package io.github.kotlinmania.futures.util.future.lazy

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture

/**
 * Future for the [lazy] function.
 */
public open class Lazy<F>(
    public var f: F?,
) {
    // safe because we never generate `Pin<F>`

    public companion object
}

/**
 * Creates a new future that allows delayed execution of a closure.
 *
 * The provided closure is only run once the future is polled.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.lazy
 *
 * val a = lazy({ 1 })
 * check(a == 1)
 * val b = lazy({
 *     return error("oh no!")
 * })
 * drop(b)
 * // closure is never run
 * ```
 */
public fun <R> lazy(f: (Context) -> R): Lazy<(Context) -> R> = assertFuture<Any?>(Lazy(f = f))

public fun <R> (Lazy<(Context) -> R>).isTerminated(): Boolean = this.f == null

public fun <R> (Lazy<(Context) -> R>).poll(cx: Context): Poll<R> = Poll.Ready(((this.f.also { this.f = null } ?: error("Lazy polled after completion")))(cx))
