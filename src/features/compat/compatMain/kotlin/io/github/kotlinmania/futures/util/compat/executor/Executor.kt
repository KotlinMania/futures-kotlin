// port-lint: source compat/executor.rs
package io.github.kotlinmania.futures.util.compat.executor

import io.github.kotlinmania.futures.task.FutureObj
import io.github.kotlinmania.futures.util.compat.compat03as01.Compat
import io.github.kotlinmania.futures.util.future.future.UnitError
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.futures.Future as Future01
import io.github.kotlinmania.futures.future.ExecuteError as ExecuteError01
import io.github.kotlinmania.futures.future.Executor as Executor01
import io.github.kotlinmania.futures.task.Spawn as Spawn03
import io.github.kotlinmania.futures.task.SpawnError as SpawnError03

/**
 * A future that can run on a futures 0.1
 * [`Executor`](futures01.future.Executor).
 */
public typealias Executor01Future = Compat<UnitError<FutureObj<Unit>>>

/**
 * Extension trait for futures 0.1 [`Executor`](futures01.future.Executor).
 */
public interface Executor01CompatExt<T> : Executor01<Executor01Future> {
    /**
     * Converts a futures 0.1 [`Executor`](futures01.future.Executor) into a
     * futures 0.3 [`Spawn`](futuresTask.Spawn).
     *
     * ```kotlin
     * import futures.future.FutureExt
     * import futures.future.TryFutureExt
     * import futures.task.SpawnExt
     * import futuresutil.compat.Executor01CompatExt
     * import tokio.executor.DefaultExecutor
     * import tokio.run
     *
     * val spawner = DefaultExecutor.current().compat()
     * val future03 = run {
     *     println("Running on the pool")
     *     spawner.spawn(run {
     *         println("Spawned!")
     *     }).unwrap()
     * }
     * val future01 = future03.unitError().boxed().compat()
     * run(future01)
     * ```
     */
    public fun compat(): Executor01As03<T>
}

public fun <Ex> Ex.compat(): Executor01As03<Ex> where Ex : Executor01<Executor01Future> = Executor01As03(executor01 = this)

/**
 * Converts a futures 0.1 [`Executor`](futures01.future.Executor) into a
 * futures 0.3 [`Spawn`](futuresTask.Spawn).
 */
public open class Executor01As03<Ex>(
    public var executor01: Ex,
) {
    public open fun clone(): Executor01As03<Ex> = Executor01As03(executor01)

    public companion object
}

public fun <Ex> Executor01As03<Ex>.spawnObj(future: FutureObj<Unit>): Result<Unit, SpawnError03> where Ex : Executor01<Executor01Future> {
    val future1 = future.unitError().compat()
    return this.executor01.execute(future1).mapErr({ SpawnError03.shutdown() })
}

// https://github.com/rust-lang/rust/issues/55058
public fun <Sp, Fut> Compat<Sp>.execute(future: Fut): Result<Unit, ExecuteError01<Fut>> where Sp : Spawn03, Fut : Future01<Unit, Unit> {
    (this.inner).spawn(future.compat().map({ Unit })).expect("unable to spawn future from Compat executor")
    return ok(Unit)
}
