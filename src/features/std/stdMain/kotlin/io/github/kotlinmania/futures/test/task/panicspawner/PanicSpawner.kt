// port-lint: source task/panic_spawner.rs
package io.github.kotlinmania.futures.test.task.panicspawner

import io.github.kotlinmania.futures.task.FutureObj
import io.github.kotlinmania.futures.task.Spawn
import io.github.kotlinmania.futures.task.SpawnError
import io.github.kotlinmania.rustlang.alloc.boxed.Box
import io.github.kotlinmania.rustlang.alloc.boxed.new
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * An implementation of [`Spawn`](futuresTask.Spawn) that panics
 * when used.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.task.SpawnExt
 * import futurestest.task.PanicSpawner
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val spawn = PanicSpawner.new()
 * when (val tryResult = spawn.spawn(Unit)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * // Will panic
 * return Result.Ok(Unit)
 * ```
 */
public open class PanicSpawner(
    public var reserved: Unit,
) : Spawn {
    public open fun spawnObj(future: FutureObj<Unit>): Result<Unit, SpawnError> {
        error("should not spawn")
    }

    public companion object {
        /**
         * Create a new instance
         */
        public fun new(): PanicSpawner = PanicSpawner(reserved = Unit)

        public fun default(): PanicSpawner = PanicSpawner.new()
    }
}

/**
 * Get a reference to a singleton instance of [PanicSpawner].
 *
 * # Examples
 *
 * ```kotlin
 * import futures.task.SpawnExt
 * import futurestest.task.panicSpawnerMut
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val spawner = panicSpawnerMut()
 * when (val tryResult = spawner.spawn(Unit)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * // Will panic
 * return Result.Ok(Unit)
 * ```
 */
public fun panicSpawnerMut(): PanicSpawner = Box.leak(Box.new(PanicSpawner.new()))
