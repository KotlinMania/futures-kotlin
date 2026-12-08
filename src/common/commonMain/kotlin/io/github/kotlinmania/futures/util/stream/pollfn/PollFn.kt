// port-lint: source stream/poll_fn.rs
package io.github.kotlinmania.futures.util.stream.pollfn

import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.result.Result

// Definition of the `PollFn` combinator

/**
 * Stream for the [pollFn] function.
 */
public open class PollFn<F>(
    public var f: F,
) {
    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "PollFn").finish(); Result.Ok<Unit, Error>(Unit) }

    public companion object
}

/**
 * Creates a new stream wrapping a function returning `Poll<Option<T >>`.
 *
 * Polling the returned stream calls the wrapped function.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.stream.pollFn
 * import futures.task.Poll
 * import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
 *
 * var counter = 1
 * val readStream = pollFn(closure@{
 *     if (counter == 0) {
 *         return@closure Poll.Ready(null)
 *     }
 *     counter -= 1
 *     Poll.Ready(RustAllocString.from("Hello, World!"))
 * })
 * ```
 */
public fun <T> pollFn(f: (Context) -> Poll<T?>): PollFn<(Context) -> Poll<T?>> = assertStream<Any?>(PollFn(f = f))

public fun <T> (PollFn<(Context) -> Poll<T?>>).pollNext(cx: Context): Poll<T?> = (this.f)(cx)
