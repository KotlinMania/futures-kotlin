// port-lint: source task/record_spawner.rs
package io.github.kotlinmania.futures.test.task.recordspawner

import io.github.kotlinmania.futures.task.FutureObj
import io.github.kotlinmania.futures.task.Spawn
import io.github.kotlinmania.futures.task.SpawnError
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.cell.Ref
import io.github.kotlinmania.rustlang.core.cell.RefCell
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * An implementation of [`Spawn`](futuresTask.Spawn) that records
 * any [`Future`](futuresCore.future.Future)s spawned on it.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.task.SpawnExt
 * import futurestest.task.RecordSpawner
 *
 * val recorder = RecordSpawner.new()
 * recorder.spawn(Unit).unwrap()
 * check(recorder.spawned().len() == 1)
 * ```
 */
public open class RecordSpawner(
    internal var spawned: RefCell<Vec<FutureObj<Unit>, Global>>,
) : Spawn {
    /**
     * Inspect any futures that were spawned onto this [Spawn].
     */
    public open fun spawned(): Ref<Vec<FutureObj<Unit>, Global>> = this.spawned.borrow()

    public open fun spawnObj(future: FutureObj<Unit>): Result<Unit, SpawnError> {
        this.spawned.borrowMut().deref().push(future)
        return Result.Ok<Unit, SpawnError>(Unit)
    }

    public companion object {
        public fun default(): RecordSpawner = RecordSpawner(RefCell.new(Vec.new()))

        /**
         * Create a new instance
         */
        public fun new(): RecordSpawner = RecordSpawner.default()
    }
}
