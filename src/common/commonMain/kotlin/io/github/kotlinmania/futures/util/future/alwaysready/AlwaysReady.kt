// port-lint: source future/always_ready.rs
package io.github.kotlinmania.futures.util.future.alwaysready

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.DebugTuple
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`alwaysReady`](alwaysReady()) function.
 */
public open class AlwaysReady<T, F : () -> T>(
    public var value: F,
) : FusedFuture, Future<T> {
    public var field0: F
        get() = value
        set(v) {
            value = v
        }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugTuple(f, "AlwaysReady").finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun clone(): AlwaysReady<T, () -> T> = AlwaysReady(this.value.clone())

    public open fun isTerminated(): Boolean = false

    public open fun poll(cx: Context): Poll<T> = Poll.Ready(this.value())

    public companion object
}

/**
 * Creates a future that is always immediately ready with a value.
 *
 * This is particularly useful in avoiding a heap allocation when an API needs [Box.dyn.Future.Output.T],
 * as [AlwaysReady] does not have to store a boolean for `isFinished`.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.alwaysReady
 * import io.github.kotlinmania.rustlang.std.mem.sizeOfVal
 *
 * val a = alwaysReady({ 1 })
 * check(sizeOfVal(a) == 0)
 * check(a == 1)
 * check(a == 1)
 * ```
 */
public fun <T> alwaysReady(prod: () -> T): AlwaysReady<T, () -> T> = assertFuture<Any?>(AlwaysReady(prod))
