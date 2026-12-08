// port-lint: source enter.rs
package io.github.kotlinmania.futures.executor.enter

import io.github.kotlinmania.rustlang.core.cell.Cell
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.result.Result

public var ENTERED: Cell<Boolean> = Cell.new(false)

/**
 * Represents an executor context.
 *
 * For more details, see [`enter` documentation](enter()).
 */
public open class Enter(
    public var priv: Unit,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Enter").finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun drop() {
        ENTERED.let({ c ->
            check(c.get())
            c.set(false)
        })
    }

    public companion object
}

/**
 * An error returned by `enter` if an execution scope has already been
 * entered.
 */
public open class EnterError(
    public var priv: Unit,
) : io.github.kotlinmania.rustlang.core.error.Error {
    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "EnterError").finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun fmtDisplay(f: StringBuilder): Result<Unit, Error> = run { f.append("an execution scope has already been entered"); Result.Ok<Unit, Error>(Unit) }

    public companion object
}

/**
 * Marks the current thread as being within the dynamic extent of an
 * executor.
 *
 * Executor implementations should call this function before beginning to
 * execute a task, and drop the returned [`Enter`](Enter) value after
 * completing task execution:
 *
 * ```kotlin
 * import futures.executor.enter
 *
 * val enter = enter().expect("...")
 * // run task
 * drop(enter)
 * ```
 *
 * Doing so ensures that executors aren't
 * accidentally invoked in a nested fashion.
 *
 * # Error
 *
 * Returns an error if the current thread is already marked, in which case the
 * caller should panic with a tailored error message.
 */
public fun enter(): Result<Enter, EnterError> =
    ENTERED.let({ c ->
        if (c.get()) {
            Result.Err<Enter, EnterError>(EnterError(priv = Unit))
        } else {
            c.set(true)
            Result.Ok<Enter, EnterError>(Enter(priv = Unit))
        }
    })
