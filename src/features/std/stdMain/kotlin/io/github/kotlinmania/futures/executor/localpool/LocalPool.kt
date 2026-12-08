// port-lint: source local_pool.rs
package io.github.kotlinmania.futures.executor.localpool

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.executor.enter.enter
import io.github.kotlinmania.futures.task.ArcWake
import io.github.kotlinmania.futures.task.FutureObj
import io.github.kotlinmania.futures.task.LocalFutureObj
import io.github.kotlinmania.futures.task.LocalSpawn
import io.github.kotlinmania.futures.task.Spawn
import io.github.kotlinmania.futures.task.SpawnError
import io.github.kotlinmania.futures.util.stream.FuturesUnordered
import io.github.kotlinmania.futures.util.stream.StreamExt
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.rcs.rc.Weak
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.cell.RefCell
import io.github.kotlinmania.rustlang.core.ops.range.Bound
import io.github.kotlinmania.rustlang.core.ops.range.RangeBounds
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.swap
import io.github.kotlinmania.rustlang.std.thread.current
import io.github.kotlinmania.rustlang.std.thread.park
import io.github.kotlinmania.rustlang.std.thread.thread.Thread

/**
 * A single-threaded task pool for polling futures to completion.
 *
 * This executor allows you to multiplex any number of tasks onto a single
 * thread. It's appropriate to poll strictly I/O-bound futures that do very
 * little work in between I/O actions.
 *
 * To get a handle to the pool that implements
 * [`Spawn`](futuresTask.Spawn), use the
 * [`spawner`](LocalPool.spawner) method. Because the executor is
 * single-threaded, it supports a special form of task spawning for non-`Send`
 * futures, via [`spawnLocalObj`](futuresTask.LocalSpawn.spawnLocalObj).
 */
public open class LocalPool internal constructor(
    poolCtorArg: FuturesUnordered<LocalFutureObj<Unit>>,
    incomingCtorArg: Incoming,
) {
    public var pool: FuturesUnordered<LocalFutureObj<Unit>> = poolCtorArg
        internal set

    public var incoming: Incoming = incomingCtorArg
        internal set

    /**
     * Get a clonable handle to the pool as a [Spawn].
     */
    public open fun spawner(): LocalSpawner = LocalSpawner(incoming = Rc.downgrade(this.incoming))

    /**
     * Run all tasks in the pool to completion.
     *
     * ```kotlin
     * import futures.executor.LocalPool
     *
     * var pool = LocalPool.new()
     * // ... spawn some initial tasks using `spawn.spawn()` or `spawn.spawnLocal()`
     * // run *all* tasks in the pool to completion, including any newly-spawned ones.
     * pool.run()
     * ```
     *
     * The function will block the calling thread until *all* tasks in the pool
     * are complete, including any spawned while running existing tasks.
     */
    public open fun run() {
        runExecutor({ cx: Context -> this.pollPool(cx) })
    }

    /**
     * Runs all the tasks in the pool until the given future completes.
     *
     * ```kotlin
     * import futures.executor.LocalPool
     *
     * var pool = LocalPool.new()
     * // run tasks in the pool until `myApp` completes
     * pool.runUntil(myApp)
     * ```
     *
     * The function will block the calling thread *only* until the future `f`
     * completes; there may still be incomplete tasks in the pool, which will
     * be inert after the call completes, but can continue with further use of
     * one of the pool's run or poll methods. While the function is running,
     * however, all tasks in the pool will try to make progress.
     */
    public open fun <Output, F : Future<Output>> runUntil(future: F): Output {
        pinMut(future)
        return runExecutor(closure@{ cx: Context ->
            run {
                // if our main task is done, so are we
                val result = future.asMut().poll(cx)
                if (result is Poll.Ready) {
                    val (output) = result
                    return@closure Poll.Ready(output)
                }
            }
            this.pollPool(cx)
            Poll.Pending
        })
    }

    /**
     * Runs all tasks and returns after completing one future or until no more progress
     * can be made. Returns `true` if one future was completed, `false` otherwise.
     *
     * ```kotlin
     * import futures.executor.LocalPool
     * import futures.future.pending
     * import futures.future.ready
     * import futures.task.LocalSpawnExt
     *
     * var pool = LocalPool.new()
     * val spawner = pool.spawner()
     * spawner.spawnLocal(ready(Unit)).unwrap()
     * spawner.spawnLocal(ready(Unit)).unwrap()
     * spawner.spawnLocal(pending()).unwrap()
     * // Run the two ready tasks and return true for them.
     * pool.tryRunOne()
     * // returns true after completing one of the ready futures
     * pool.tryRunOne()
     * // returns true after completing the other ready future
     * // the remaining task can not be completed
     * check(!pool.tryRunOne())
     * // returns false
     * ```
     *
     * This function will not block the calling thread and will return the moment
     * that there are no tasks left for which progress can be made or after exactly one
     * task was completed; Remaining incomplete tasks in the pool can continue with
     * further use of one of the pool's run or poll methods.
     * Though only one task will be completed, progress may be made on multiple tasks.
     */
    public open fun tryRunOne(): Boolean {
        return runExecutor(closure1@{ cx: Context ->
            while (true) {
                this.drainIncoming()
                run {
                    val matchVal = this.pool.pollNextUnpin(cx)
                    when {
                        // Success!
                        matchVal is Poll.Ready && matchVal.value != null -> { return@closure1 Poll.Ready(true) }
                        // The pool was empty.
                        matchVal is Poll.Ready && matchVal.value == null -> { return@closure1 Poll.Ready(false) }
                        else -> Unit
                    }
                }
                if (!this.incoming.borrow().value.isEmpty()) {
                    // New tasks were spawned; try again.
                    continue
                } else if (woken()) {
                    // The pool yielded to us, but there's more progress to be made.
                    return@closure1 Poll.Pending
                } else {
                    return@closure1 Poll.Ready(false)
                }
            }
        })
    }

    /**
     * Runs all tasks in the pool and returns if no more progress can be made
     * on any task.
     *
     * ```kotlin
     * import futures.executor.LocalPool
     * import futures.future.pending
     * import futures.future.ready
     * import futures.task.LocalSpawnExt
     *
     * var pool = LocalPool.new()
     * val spawner = pool.spawner()
     * spawner.spawnLocal(ready(Unit)).unwrap()
     * spawner.spawnLocal(ready(Unit)).unwrap()
     * spawner.spawnLocal(pending()).unwrap()
     * // Runs the two ready task and returns.
     * // The empty task remains in the pool.
     * pool.runUntilStalled()
     * ```
     *
     * This function will not block the calling thread and will return the moment
     * that there are no tasks left for which progress can be made;
     * remaining incomplete tasks in the pool can continue with further use of one
     * of the pool's run or poll methods. While the function is running, all tasks
     * in the pool will try to make progress.
     */
    public open fun runUntilStalled() {
        runExecutor({ cx: Context -> when (this.pollPool(cx)) {
            // The pool is empty.
            is Poll.Ready -> Poll.Ready(Unit)
            Poll.Pending -> {
                if (woken()) {
                    Poll.Pending
                } else {
                    // We're stalled for now.
                    Poll.Ready(Unit)
                }
            }
        } })
    }

    /**
     * Poll `self.pool`, re-filling it with any newly-spawned tasks.
     * Repeat until either the pool is empty, or it returns `Pending`.
     *
     * Returns `Ready` if the pool was empty, and `Pending` otherwise.
     *
     * NOTE: the pool may call `wake`, so `Pending` doesn't necessarily
     * mean that the pool can't make progress.
     */
    public open fun pollPool(cx: Context): Poll<Unit> {
        while (true) {
            this.drainIncoming()
            val poolRet = this.pool.pollNextUnpin(cx)
            // We queued up some new tasks; add them and poll again.
            if (!this.incoming.borrow().value.isEmpty()) {
                continue
            }
            when {
                poolRet is Poll.Ready && poolRet.value != null -> { continue }
                poolRet is Poll.Ready && poolRet.value == null -> { return Poll.Ready(Unit) }
                else -> { return Poll.Pending }
            }
        }
    }

    /**
     * Empty the incoming queue of newly-spawned tasks.
     */
    public open fun drainIncoming() {
        val incoming = this.incoming.borrowMut()
        for (task in incoming.deref().drain(object : RangeBounds<Int> { override fun startBound(): Bound<Int> = Bound.Unbounded(); override fun endBound(): Bound<Int> = Bound.Unbounded() })) {
            this.pool.push(task)
        }
    }

    public companion object {
        public operator fun invoke(
            pool: FuturesUnordered<LocalFutureObj<Unit>>,
            incoming: Incoming,
        ): LocalPool = LocalPool(
            poolCtorArg = pool,
            incomingCtorArg = incoming,
        )

        /**
         * Create a new, empty pool of tasks.
         */
        public fun new(): LocalPool = LocalPool(pool = FuturesUnordered.new(), incoming = Incoming.default())

        public fun default(): LocalPool = LocalPool.new()
    }
}

/**
 * A handle to a [LocalPool] that implements [`Spawn`](futuresTask.Spawn).
 */
public open class LocalSpawner internal constructor(
    incomingCtorArg: Weak<Incoming, Global>,
) : Spawn, LocalSpawn {
    public var incoming: Weak<Incoming, Global> = incomingCtorArg
        internal set

    public open fun clone(): LocalSpawner = LocalSpawner(incoming)

    public open fun spawnObj(future: FutureObj<Unit>): Result<Unit, SpawnError> =
        when (val matchVal = this.incoming.upgrade()) {
            null -> {
                Result.Err<Unit, SpawnError>(SpawnError.shutdown())
            }
            else -> {
                val incoming = matchVal
                incoming.borrowMut().push(future.into())
                Result.Ok<Unit, SpawnError>(Unit)
            }
        }

    public open fun status(): Result<Unit, SpawnError> =
        if (this.incoming.upgrade() != null) {
            Result.Ok<Unit, SpawnError>(Unit)
        } else {
            Result.Err<Unit, SpawnError>(SpawnError.shutdown())
        }

    public open fun spawnLocalObj(future: LocalFutureObj<Unit>): Result<Unit, SpawnError> =
        when (val matchVal = this.incoming.upgrade()) {
            null -> {
                Result.Err<Unit, SpawnError>(SpawnError.shutdown())
            }
            else -> {
                val incoming = matchVal
                incoming.borrowMut().push(future)
                Result.Ok<Unit, SpawnError>(Unit)
            }
        }

    public open fun statusLocal(): Result<Unit, SpawnError> =
        if (this.incoming.upgrade() != null) {
            Result.Ok<Unit, SpawnError>(Unit)
        } else {
            Result.Err<Unit, SpawnError>(SpawnError.shutdown())
        }

    public companion object {
        public operator fun invoke(
            incoming: Weak<Incoming, Global>,
        ): LocalSpawner = LocalSpawner(
            incomingCtorArg = incoming,
        )
    }
}

public typealias Incoming = RefCell<Vec<LocalFutureObj<Unit>, Global>>

public open class ThreadNotify(
    /**
     * The (single) executor thread.
     */
    public var thread: Thread,
    /**
     * A flag to ensure a wakeup (i.e. `unpark()`) is not "forgotten"
     * before the next `park()`, which may otherwise happen if the code
     * being executed as part of the future(s) being polled makes use of
     * park / unpark calls of its own, i.e. we cannot assume that no other
     * code uses park / unpark on the executing `thread`.
     */
    public var unparked: AtomicBool,
) : ArcWake {
    public companion object {
        public fun wakeByRef(arcSelf: ThreadNotify) {
            // Make sure the wakeup is remembered until the next `park()`.
            val unparked = arcSelf.unparked.swap(true, Ordering.Release)
            if (!unparked) {
                // If the thread has not been unparked yet, it must be done
                // now. If it was actually parked, it will run again,
                // otherwise the token made available by `unpark`
                // may be consumed before reaching `park()`, but `unparked`
                // ensures it is not forgotten.
                arcSelf.thread.unpark()
            }
        }
    }
}

public var CURRENT_THREAD_NOTIFY: ThreadNotify = ThreadNotify(thread = current(), unparked = AtomicBool.new(false))

// Set up and run a basic single-threaded spawner loop, invoking `f` on each
// turn.
internal fun <T> runExecutor(f: (Context) -> Poll<T>): T {
    enter().expect("cannot execute `LocalPool` executor from within another executor")
    return CURRENT_THREAD_NOTIFY.let(closure3@{ threadNotify ->
        val waker = wakerRef(threadNotify)
        var cx = Context.fromWaker(waker)
        while (true) {
            when (val matchVal = f(cx)) {
                is Poll.Ready -> {
                    val (t) = matchVal
                    return@closure3 t
                }
                else -> {}
            }
            while (!threadNotify.unparked.swap(false, Ordering.Acquire)) {
                park()
            }
        }
    })
}

/**
 * Check for a wakeup, but don't consume it.
 */
internal fun woken(): Boolean = CURRENT_THREAD_NOTIFY.let({ threadNotify -> threadNotify.unparked.load(Ordering.Acquire) })

/**
 * Run a future to completion on the current thread.
 *
 * This function will block the caller until the given future has completed.
 *
 * Use a [LocalPool] if you need finer-grained control over spawned tasks.
 */
public fun <Output, F : Future<Output>> blockOn(f: F): Output {
    pinMut(f)
    return runExecutor({ cx: Context -> f.asMut().poll(cx) })
}

/**
 * Turn a stream into a blocking iterator.
 *
 * When `next` is called on the resulting `BlockingStream`, the caller
 * will be blocked until the next element of the `Stream` becomes available.
 */
public fun <S : Stream> blockOnStream(stream: S): BlockingStream<S> = BlockingStream(stream = stream)

/**
 * An iterator which blocks on values from a stream until they become available.
 */
public open class BlockingStream<S : Stream>(
    public var stream: S,
) : Iterable<Item> {
    override fun iterator(): Iterator<Item> = object : AbstractIterator<Item>() {
        override fun computeNext() {
            when (val v = this@BlockingStream.next()) {
                null -> done()
                else -> setNext(v)
            }
        }
    }

    public open fun deref(): S = this.stream

    public open fun derefMut(): S = this.stream

    /**
     * Convert this `BlockingStream` into the inner `Stream` type.
     */
    public open fun intoInner(): S = this.stream

    public open fun next(): Item? = LocalPool.new().runUntil(this.stream.next())

    public open fun sizeHint(): Pair<Int, Int?> = this.stream.sizeHint()

    public companion object
}
