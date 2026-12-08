// port-lint: source sink/drain.rs
package io.github.kotlinmania.futures.util.sink.drain

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.never.Never
import io.github.kotlinmania.futures.util.sink.assertSink
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.result.Result

public typealias Error = Never

/**
 * Sink for the [drain] function.
 */
public open class Drain<T>(
    public var marker: PhantomData<T>,
) : Sink<T> {
    public open fun clone(): Drain<T> = drain()

    public open fun pollReady(cx: Context): Poll<Result<Unit, Never>> = Poll.Ready(ok(Unit))

    public open fun startSend(item: T): Result<Unit, Never> = ok(Unit)

    public open fun pollFlush(cx: Context): Poll<Result<Unit, Never>> = Poll.Ready(ok(Unit))

    public open fun pollClose(cx: Context): Poll<Result<Unit, Never>> = Poll.Ready(ok(Unit))

    public companion object
}

/**
 * Create a sink that will just discard all items given to it.
 *
 * Similar to [`io.Sink`](::std.io.Sink).
 *
 * # Examples
 *
 * ```kotlin
 * import futures.sink
 * import futures.sink.SinkExt
 * import futures.sink.drain
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * var drain = drain()
 * when (val tryResult = drain.send(5)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * return Result.Ok(Unit)
 * ```
 */
public fun <T> drain(): Drain<T> = assertSink<Any?>(Drain<T>(marker = PhantomData()))
