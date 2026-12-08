// port-lint: source spawn.rs
package io.github.kotlinmania.futures.task.spawn

import io.github.kotlinmania.futures.task.futureobj.FutureObj
import io.github.kotlinmania.futures.task.futureobj.LocalFutureObj
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.fmt.DebugTuple
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * The `Spawn` trait allows for pushing futures onto an executor that will
 * run them to completion.
 */
public interface Spawn {
    /**
     * Spawns a future that will be run to completion.
     *
     * # Errors
     *
     * The executor may be unable to spawn tasks. Spawn errors should
     * represent relatively rare scenarios, such as the executor
     * having been shut down so that it is no longer able to accept
     * tasks.
     */
    public fun spawnObj(future: FutureObj<Unit>): Result<Unit, SpawnError>

    /**
     * Determines whether the executor is able to spawn new tasks.
     *
     * This method will return `Ok` when the executor is *likely*
     * (but not guaranteed) to accept a subsequent spawn attempt.
     * Likewise, an `Err` return means that `spawn` is likely, but
     * not guaranteed, to yield an error.
     */
    public fun status(): Result<Unit, SpawnError> = Result.Ok<Unit, SpawnError>(Unit)
}

/**
 * The `LocalSpawn` is similar to [Spawn], but allows spawning futures
 * that don't implement `Send`.
 */
public interface LocalSpawn {
    /**
     * Spawns a future that will be run to completion.
     *
     * # Errors
     *
     * The executor may be unable to spawn tasks. Spawn errors should
     * represent relatively rare scenarios, such as the executor
     * having been shut down so that it is no longer able to accept
     * tasks.
     */
    public fun spawnLocalObj(future: LocalFutureObj<Unit>): Result<Unit, SpawnError>

    /**
     * Determines whether the executor is able to spawn new tasks.
     *
     * This method will return `Ok` when the executor is *likely*
     * (but not guaranteed) to accept a subsequent spawn attempt.
     * Likewise, an `Err` return means that `spawn` is likely, but
     * not guaranteed, to yield an error.
     */
    public fun statusLocal(): Result<Unit, SpawnError> = Result.Ok<Unit, SpawnError>(Unit)
}

/**
 * An error that occurred during spawning.
 */
public open class SpawnError(
    public var priv: Unit,
) : Error {
    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = run { DebugTuple(f, "SpawnError").field("shutdown").finish(); Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit) }

    public open fun fmtDisplay(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = run { f.append("Executor is shutdown"); Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit) }

    /**
     * Check whether spawning failed to the executor being shut down.
     */
    public open fun isShutdown(): Boolean = true

    public companion object {
        /**
         * Spawning failed because the executor has been shut down.
         */
        public fun shutdown(): SpawnError = SpawnError(priv = Unit)
    }
}
