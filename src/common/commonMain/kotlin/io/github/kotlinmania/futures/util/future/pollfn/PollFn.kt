// port-lint: source future/poll_fn.rs
package io.github.kotlinmania.futures.util.future.pollfn

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.result.Result

// Definition of the `PollFn` adapter combinator

/**
 * Future for the [pollFn] function.
 */
public open class PollFn<F>(
    public var f: F,
) {
    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "PollFn").finish(); Result.Ok<Unit, Error>(Unit) }

    public companion object
}

/**
 * Creates a new future wrapping around a function returning [Poll].
 *
 * Polling the returned future delegates to the wrapped function.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future.pollFn
 * import futures.task.Context
 * import futures.task.Poll
 * import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
 *
 * fun readLine(cx: Context): Poll<RustAllocString> {
 *     return Poll.Ready("Hello, World!")
 * }
 * val readFuture = pollFn(::readLine)
 * check(readFuture == RustAllocString.from("Hello, World!"))
 * ```
 */
public fun <T> pollFn(f: (Context) -> Poll<T>): PollFn<(Context) -> Poll<T>> = assertFuture<Any?>(PollFn(f = f))

public fun <T> (PollFn<(Context) -> Poll<T>>).poll(cx: Context): Poll<T> = (this.f)(cx)
