// port-lint: source task/noop_spawner.rs
package io.github.kotlinmania.futures.test.task.noopspawner

import io.github.kotlinmania.futures.task.FutureObj
import io.github.kotlinmania.futures.task.Spawn
import io.github.kotlinmania.futures.task.SpawnError
import io.github.kotlinmania.rustlang.alloc.boxed.Box
import io.github.kotlinmania.rustlang.alloc.boxed.new
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * An implementation of [`Spawn`](futuresTask.Spawn) that
 * discards spawned futures when used.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.task.SpawnExt
 * import futurestest.task.NoopSpawner
 *
 * val spawner = NoopSpawner.new()
 * spawner.spawn(Unit).unwrap()
 * ```
 */
public open class NoopSpawner(
    public var reserved: Unit,
) : Spawn {
    public open fun spawnObj(future: FutureObj<Unit>): Result<Unit, SpawnError> = Result.Ok<Unit, SpawnError>(Unit)

    public companion object {
        /**
         * Create a new instance
         */
        public fun new(): NoopSpawner = NoopSpawner(reserved = Unit)

        public fun default(): NoopSpawner = NoopSpawner.new()
    }
}

/**
 * Get a reference to a singleton instance of [NoopSpawner].
 *
 * # Examples
 *
 * ```kotlin
 * import futures.task.SpawnExt
 * import futurestest.task.noopSpawnerMut
 *
 * val spawner = noopSpawnerMut()
 * spawner.spawn(Unit).unwrap()
 * ```
 */
public fun noopSpawnerMut(): NoopSpawner = Box.leak(Box.new(NoopSpawner.new()))
