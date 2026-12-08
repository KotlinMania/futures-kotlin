// port-lint: source thread_pool.rs
package io.github.kotlinmania.futures.executor.threadpool

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.executor.enter.enter
import io.github.kotlinmania.futures.executor.unparkmutex.UnparkMutex
import io.github.kotlinmania.futures.task.ArcWake
import io.github.kotlinmania.futures.task.FutureObj
import io.github.kotlinmania.futures.task.Spawn
import io.github.kotlinmania.futures.task.SpawnError
import io.github.kotlinmania.futures.util.future.FutureExt
import io.github.kotlinmania.numcpus.get
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.cmp.max
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.ops.deref.Receiver
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchAdd
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchSub
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.std.sync.mpsc.Sender
import io.github.kotlinmania.rustlang.std.sync.mpsc.channel
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex

/**
 * A general-purpose thread pool for scheduling tasks that poll futures to
 * completion.
 *
 * The thread pool multiplexes any number of tasks onto a fixed number of
 * worker threads.
 *
 * This type is a clonable handle to the threadpool itself.
 * Cloning it will only create a new reference, not a new threadpool.
 *
 * This type is only available when the `thread - pool` feature of this
 * library is activated.
 */
public open class ThreadPool(
    public var state: PoolState,
) : AssertSendSync, Spawn, AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "ThreadPool").field("size", this.state.size).finish(); Result.Ok<Unit, Error>(Unit) }

    /**
     * Spawns a future that will be run to completion.
     *
     * > **Note**: This method is similar to `Spawn.spawnObj`, except that
     * >           it is guaranteed to always succeed.
     */
    public open fun spawnObjOk(future: FutureObj<Unit>) {
        val task = Task(future = future, wakeHandle = WakeHandle(exec = this.clone(), mutex = UnparkMutex.new()), exec = this.clone())
        this.state.send(Message.Run(task))
    }

    /**
     * Spawns a task that polls the given future with output `()` to
     * completion.
     *
     * ```kotlin
     * import futures.executor.ThreadPool
     *
     * val pool = ThreadPool.new().unwrap()
     * val future = Unit
     * pool.spawnOk(future)
     * ```
     *
     * > **Note**: This method is similar to `SpawnExt.spawn`, except that
     * >           it is guaranteed to always succeed.
     */
    public open fun <Fut> spawnOk(future: Fut) where Fut : Future<Unit> {
        this.spawnObjOk(FutureObj.new(future))
    }

    public open fun spawnObj(future: FutureObj<Unit>): Result<Unit, SpawnError> {
        this.spawnObjOk(future)
        return Result.Ok<Unit, SpawnError>(Unit)
    }

    public open fun clone(): ThreadPool {
        this.state.cnt.fetchAdd(1, Ordering.Relaxed)
        return ThreadPool(state = this.state.clone())
    }

    public open fun drop() {
        if (this.state.cnt.fetchSub(1, Ordering.Relaxed) == 1) {
            for (unused in 0 until this.state.size) {
                this.state.send(Message.Close)
            }
        }
    }

    public companion object {
        /**
         * Creates a new thread pool with the default configuration.
         *
         * See documentation for the methods in
         * [`ThreadPoolBuilder`](ThreadPoolBuilder) for details on the default
         * configuration.
         */
        public fun new(): Result<ThreadPool, io.github.kotlinmania.rustlang.core.io.error.Error> = ThreadPoolBuilder.new().create()

        /**
         * Create a default thread pool configuration, which can then be customized.
         *
         * See documentation for the methods in
         * [`ThreadPoolBuilder`](ThreadPoolBuilder) for details on the default
         * configuration.
         */
        public fun builder(): ThreadPoolBuilder = ThreadPoolBuilder.new()
    }
}

/**
 * Thread pool configuration object.
 *
 * This type is only available when the `thread - pool` feature of this
 * library is activated.
 */
public open class ThreadPoolBuilder(
    internal var poolSize: Int,
    internal var stackSize: Int,
    internal var namePrefix: RustAllocString?,
    internal var afterStart: (Int) -> Unit?,
    internal var beforeStop: (Int) -> Unit?,
) {
    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "ThreadPoolBuilder").field("pool_size", this.poolSize).field("name_prefix", this.namePrefix).finish(); Result.Ok<Unit, Error>(Unit) }

    /**
     * Set size of a future ThreadPool
     *
     * The size of a thread pool is the number of worker threads spawned. By
     * default, this is equal to the number of CPU cores.
     *
     * # Panics
     *
     * Panics if `poolSize == 0`.
     */
    public open fun poolSize(size: Int): ThreadPoolBuilder {
        check(size > 0)
        this.poolSize = size
        return this
    }

    /**
     * Set stack size of threads in the pool, in bytes.
     *
     * By default, worker threads use Rust's standard stack size.
     */
    public open fun stackSize(stackSize: Int): ThreadPoolBuilder {
        this.stackSize = stackSize
        return this
    }

    /**
     * Set thread name prefix of a future ThreadPool.
     *
     * Thread name prefix is used for generating thread names. For example, if prefix is
     * `my - pool -`, then threads in the pool will get names like `my - pool - 1` etc.
     *
     * By default, worker threads are assigned Rust's standard thread name.
     */
    public open fun namePrefix(namePrefix: RustAllocString): ThreadPoolBuilder {
        this.namePrefix = namePrefix
        return this
    }

    /**
     * Execute the closure `f` immediately after each worker thread is started,
     * but before running any tasks on it.
     *
     * This hook is intended for bookkeeping and monitoring.
     * The closure `f` will be dropped after the `builder` is dropped
     * and all worker threads in the pool have executed it.
     *
     * The closure provided will receive an index corresponding to the worker
     * thread it's running on.
     */
    public open fun afterStart(f: (Int) -> Unit): ThreadPoolBuilder {
        this.afterStart = f
        return this
    }

    /**
     * Execute closure `f` just prior to shutting down each worker thread.
     *
     * This hook is intended for bookkeeping and monitoring.
     * The closure `f` will be dropped after the `builder` is dropped
     * and all threads in the pool have executed it.
     *
     * The closure provided will receive an index corresponding to the worker
     * thread it's running on.
     */
    public open fun beforeStop(f: (Int) -> Unit): ThreadPoolBuilder {
        this.beforeStop = f
        return this
    }

    /**
     * Create a [`ThreadPool`](ThreadPool) with the given configuration.
     */
    public open fun create(): Result<ThreadPool, io.github.kotlinmania.rustlang.core.io.error.Error> {
        val (tx, rx) = channel()
        val pool = ThreadPool(state = PoolState(tx = Mutex.new(tx), rx = Mutex.new(rx), cnt = AtomicUsize.new(1), size = this.poolSize))
        for (counter in 0 until this.poolSize) {
            val state = pool.state.clone()
            val afterStart = this.afterStart
            val beforeStop = this.beforeStop
            var threadBuilder = Thread.Builder.new()
            when (val matchVal = this.namePrefix) {
                null -> {}
                else -> {
                    val namePrefix = matchVal
                    threadBuilder = threadBuilder.name(RustAllocString.from("$namePrefix$counter"))
                }
            }
            if (this.stackSize > 0) {
                threadBuilder = threadBuilder.stackSize(this.stackSize)
            }
            when (val tryResult = threadBuilder.spawn({ state.work(counter, afterStart, beforeStop) })) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err<ThreadPool, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
        }
        return Result.Ok<ThreadPool, io.github.kotlinmania.rustlang.core.io.error.Error>(pool)
    }

    public companion object {
        /**
         * Create a default thread pool configuration.
         *
         * See the other methods on this type for details on the defaults.
         */
        public fun new(): ThreadPoolBuilder = ThreadPoolBuilder(poolSize = max(1, get()), stackSize = 0, namePrefix = null, afterStart = null, beforeStop = null)

        public fun default(): ThreadPoolBuilder = ThreadPoolBuilder.new()
    }
}

public interface AssertSendSync

public open class PoolState internal constructor(
    txCtorArg: Mutex<Sender<Message>>,
    rxCtorArg: Mutex<Receiver<Message>>,
    public var cnt: AtomicUsize,
    public var size: Int,
) {
    public var tx: Mutex<Sender<Message>> = txCtorArg
        internal set

    public var rx: Mutex<Receiver<Message>> = rxCtorArg
        internal set

    public open fun send(msg: Message) {
        this.tx.lock().send(msg).unwrap()
    }

    public open fun work(idx: Int, afterStart: (Int) -> Unit?, beforeStop: (Int) -> Unit?) {
        enter().unwrap()
        if (afterStart != null) {
            val afterStart1 = afterStart
            afterStart1(idx)
        }
        while (true) {
            val msg = this.rx.lock().recv().unwrap()
            when (msg) {
                is Message.Run -> {
                    val (task) = msg
                    task.run()
                }
                Message.Close -> { break }
            }
        }
        if (beforeStop != null) {
            val beforeStop1 = beforeStop
            beforeStop1(idx)
        }
    }

    public companion object {
        public operator fun invoke(
            tx: Mutex<Sender<Message>>,
            rx: Mutex<Receiver<Message>>,
            cnt: AtomicUsize,
            size: Int,
        ): PoolState = PoolState(
            txCtorArg = tx,
            rxCtorArg = rx,
            cnt = cnt,
            size = size,
        )
    }
}

public sealed class Message {
    public data class Run(public var value: Task) : Message()
    public data object Close : Message()
}

/**
 * A task responsible for polling a future to completion.
 */
public open class Task internal constructor(
    futureCtorArg: FutureObj<Unit>,
    public var exec: ThreadPool,
    public var wakeHandle: WakeHandle,
) {
    public var future: FutureObj<Unit> = futureCtorArg
        internal set

    /**
     * Actually run the task (invoking `poll` on the future) on the current
     * thread.
     */
    public open fun run() {
        var future = this.future
        val wakeHandle = this.wakeHandle
        var exec = this.exec
        val waker = wakerRef(wakeHandle)
        val cx = Context.fromWaker(waker)
        // Safety: The ownership of this `Task` object is evidence that
        // we are in the `POLLING`/`REPOLL` state for the mutex.
        run {
            wakeHandle.mutex.startPoll()
            while (true) {
                val res = future.pollUnpin(cx)
                when (res) {
                    Poll.Pending -> {}
                    is Poll.Ready -> { return wakeHandle.mutex.complete() }
                }
                val task = Task(future = future, wakeHandle = wakeHandle.clone(), exec = exec)
                run {
                    val matchVal = wakeHandle.mutex.wait(task)
                    when (matchVal) { is Result.Ok -> {
                        return
                    }; is Result.Err -> {
                        val task1 = matchVal.errValue()
                        // someone's notified us
                        future = task1.future
                        exec = task1.exec
                    } }
                }
            }
        }
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Task").field("contents", "...").finish(); Result.Ok<Unit, Error>(Unit) }

    public companion object {
        public operator fun invoke(
            future: FutureObj<Unit>,
            exec: ThreadPool,
            wakeHandle: WakeHandle,
        ): Task = Task(
            futureCtorArg = future,
            exec = exec,
            wakeHandle = wakeHandle,
        )
    }
}

public open class WakeHandle internal constructor(
    mutexCtorArg: UnparkMutex<Task>,
    public var exec: ThreadPool,
) : ArcWake {
    public var mutex: UnparkMutex<Task> = mutexCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            mutex: UnparkMutex<Task>,
            exec: ThreadPool,
        ): WakeHandle = WakeHandle(
            mutexCtorArg = mutex,
            exec = exec,
        )

        public fun wakeByRef(arcSelf: WakeHandle) {
            when (val matchVal = arcSelf.mutex.notify()) {
                is Result.Ok -> {
                    val task = matchVal.okValue()
                    arcSelf.exec.state.send(Message.Run(task))
                }
                else -> {}
            }
        }
    }
}
