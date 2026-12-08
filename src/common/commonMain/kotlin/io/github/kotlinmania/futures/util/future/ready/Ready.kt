// port-lint: source future/ready.rs
package io.github.kotlinmania.futures.util.future.ready

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`ready`](ready()) function.
 */
public open class Ready<T>(
    public var value: T?,
) : FusedFuture, Future<T> {
    public var field0: T?
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): Ready<T> = Ready(value)

    /**
     * Unwraps the value from this immediately ready future.
     */
    public open fun intoInner(): T = (this.value.also { this.value = null })!!

    public open fun isTerminated(): Boolean = this.value == null

    public open fun poll(cx: Context): Poll<T> = Poll.Ready((this.value.also { this.value = null } ?: error("Ready polled after completion")))

    public companion object
}

/**
 * Creates a future that is immediately ready with a value.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.ready
 *
 * val a = ready(1)
 * check(a == 1)
 * ```
 */
public fun <T> ready(t: T): Ready<T> = assertFuture<Any?>(Ready(t))

/**
 * Create a future that is immediately ready with a success value.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.ok
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val a = ok<Int, Int>(1)
 * check((a).rustEquals(Result.Ok(1)))
 * ```
 */
public fun <T, E> ok(t: T): Ready<Result<T, E>> = Ready(ok(t))

/**
 * Create a future that is immediately ready with an error value.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.err
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val a = err<Int, Int>(1)
 * check((a).rustEquals(Result.Err(1)))
 * ```
 */
public fun <T, E> err(err: E): Ready<Result<T, E>> = Ready(err(err))
