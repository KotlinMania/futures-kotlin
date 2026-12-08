package io.github.kotlinmania.futures.util.stream.futuresunordered

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.core.task.internal.AtomicWaker
import io.github.kotlinmania.futures.task.FutureObj
import io.github.kotlinmania.futures.task.LocalFutureObj
import io.github.kotlinmania.futures.task.SpawnError
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IntoIter
import io.github.kotlinmania.futures.util.stream.futuresunordered.iter.Iter
import io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IterMut
import io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IterPinMut
import io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IterPinRef
import io.github.kotlinmania.futures.util.stream.futuresunordered.readytorunqueue.Dequeue
import io.github.kotlinmania.futures.util.stream.futuresunordered.readytorunqueue.ReadyToRunQueue
import io.github.kotlinmania.futures.util.stream.futuresunordered.task.Task
import io.github.kotlinmania.futures.util.stream.futuresunordered.task.wakerRef
import io.github.kotlinmania.rustlang.alloc.rcs.arc.Weak
import io.github.kotlinmania.rustlang.alloc.rcs.arc.fromRaw
import io.github.kotlinmania.rustlang.alloc.rcs.arc.intoRaw
import io.github.kotlinmania.rustlang.core.cell.UnsafeCell
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.UnresolvedTypeLayout
import io.github.kotlinmania.rustlang.core.mem.forget
import io.github.kotlinmania.rustlang.core.mem.manuallydrop.ManuallyDrop
import io.github.kotlinmania.rustlang.core.mem.mutPtrFromRustCast
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.constptr.len
import io.github.kotlinmania.rustlang.core.ptr.mutptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.len
import io.github.kotlinmania.rustlang.core.ptr.mutptr.swap
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.AcqRel
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.Acquire
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.Relaxed
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.Release
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.SeqCst
import io.github.kotlinmania.rustlang.core.sync.atomic.asPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.getMut
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.core.sync.atomic.swap

/**
 * A set of futures which may complete in any order.
 *
 * See [`FuturesOrdered`](stream.FuturesOrdered) for a version of this
 * type that preserves a FIFO order.
 *
 * This structure is optimized to manage a large number of futures.
 * Futures managed by [FuturesUnordered] will only be polled when they
 * generate wake-up notifications. This reduces the required amount of work
 * needed to poll large numbers of futures.
 *
 * [FuturesUnordered] can be filled by [`collect`](Iterator.collect)ing an
 * iterator of futures into a [FuturesUnordered], or by
 * [`push`](FuturesUnordered.push)ing futures onto an existing
 * [FuturesUnordered]. When new futures are added,
 * [`pollNext`](Stream.pollNext) must be called in order to begin receiving
 * wake-ups for new futures.
 *
 * Note that you can create a ready-made [FuturesUnordered] via the
 * [`collect`](Iterator.collect) method, or you can start with an empty set
 * with the [FuturesUnordered.new] constructor.
 *
 * This type is only available when the `std` or `alloc` feature of this
 * library is activated, and it is activated by default.
 */
public open class FuturesUnordered<Fut> internal constructor(
    public var readyToRunQueue: ReadyToRunQueue<Fut>,
    headAllCtorArg: AtomicPtr,
    internal var isTerminated: AtomicBool,
) : Iterable<Fut>, AutoCloseable {
    public var headAll: AtomicPtr = headAllCtorArg
        internal set

    override fun iterator(): Iterator<Fut> = this.intoIter().iterator()

    override fun close() {
        this.drop()
    }

    /**
     * Returns the number of futures contained in the set.
     *
     * This represents the total number of in-flight futures.
     */
    public open fun len(): Int {
        val (_, len) = this.atomicLoadHeadAndLenAll()
        return len
    }

    /**
     * Returns `true` if the set contains no futures.
     */
    public open fun isEmpty(): Boolean {
        // Relaxed ordering can be used here since we don't need to read from
        // the head pointer, only check whether it is null.
        return this.headAll.load(Relaxed).isNull()
    }

    /**
     * Push a future into the set.
     *
     * This method adds the given future to the set. This method will not
     * call [`poll`](core.future.Future.poll) on the submitted future. The caller must
     * ensure that [`FuturesUnordered.pollNext`](Stream.pollNext) is called
     * in order to receive wake-up notifications for the given future.
     */
    public open fun push(future: Fut) {
        val task = Task(future = UnsafeCell.new(future), nextAll = AtomicPtr.new(this.pendingNextAll()), prevAll = UnsafeCell.new(MutPtr(0L)), lenAll = UnsafeCell.new(0), nextReadyToRun = AtomicPtr.new(MutPtr(0L)), queued = AtomicBool.new(true), readyToRunQueue = Arc.downgrade(this.readyToRunQueue), woken = AtomicBool.new(false))
        // Reset the `isTerminated` flag if we've previously marked ourselves
        // as terminated.
        this.isTerminated.store(false, Relaxed)
        // Right now our task has a strong reference count of 1. We transfer
        // ownership of this reference count to our internal linked list
        // and we'll reclaim ownership through the `unlink` method below.
        val ptr = this.link(task)
        // We'll need to get the future "into the system" to start tracking it,
        // e.g. getting its wake-up notifications going to us tracking which
        // futures are ready. To do that we unconditionally enqueue it for
        // polling here.
        this.readyToRunQueue.enqueue(ptr)
    }

    /**
     * Returns an iterator that allows inspecting each future in the set.
     */
    public open fun iter(): Iter<Fut> = Iter(Pin.new(this).iterPinRef())

    /**
     * Returns an iterator that allows inspecting each future in the set.
     */
    public open fun iterPinRef(): IterPinRef<Fut> {
        val (task, len) = this.atomicLoadHeadAndLenAll()
        val pendingNextAll = this.pendingNextAll()
        return IterPinRef(task = task, len = len, pendingNextAll = pendingNextAll, marker = PhantomData())
    }

    /**
     * Returns an iterator that allows modifying each future in the set.
     */
    public open fun iterMut(): IterMut<Fut> = IterMut(Pin.new(this).iterPinMut())

    /**
     * Returns an iterator that allows modifying each future in the set.
     */
    public open fun iterPinMut(): IterPinMut<Fut> {
        // `headAll` can be accessed directly and we don't need to spin on
        // `Task.nextAll` since we have exclusive access to the set.
        val task = this.headAll.getMut()
        val len =
            if (task.isNull()) {
                0
            } else {
                task.lenAll.get()
            }
        return IterPinMut(task = task, len = len, marker = PhantomData())
    }

    /**
     * Returns the current head node and number of futures in the list of all
     * futures within a context where access is shared with other threads
     * (mostly for use with the `len` and `iterPinRef` methods).
     */
    public open fun atomicLoadHeadAndLenAll(): Pair<ConstPtr, Int> {
        val task = this.headAll.load(Acquire)
        val len =
            if (task.isNull()) {
                0
            } else {
                run {
                    task.spinNextAll(this.pendingNextAll(), Acquire)
                    task.lenAll.get()
                }
            }
        return Pair(task, len)
    }

    /**
     * Releases the task. It destroys the future inside and either drops
     * the `Arc<Task>` or transfers ownership to the ready to run queue.
     * The task this method is called on must have been unlinked before.
     */
    public open fun releaseTask(task: Task<Fut>) {
        // `releaseTask` must only be called on unlinked tasks
        check(task.nextAll.load(Relaxed) == this.pendingNextAll())
        run {
            check(((PrimitiveLayouts.constPtrLayout(64L)).readNative((task.prevAll.get()).rawAddress)).isNull())
        }
        // The future is done, try to reset the queued flag. This will prevent
        // `wake` from doing any work in the future
        val prev = task.queued.swap(true, SeqCst)
        // If the queued flag was previously set, then it means that this task
        // is still in our internal ready to run queue. We then transfer
        // ownership of our reference count to the ready to run queue, and it'll
        // come along and free it later, noticing that the future is `None`.
        //
        // If, however, the queued flag was *not* set then we're safe to
        // release our reference count on the task. The queued flag was set
        // above so all future `enqueue` operations will not actually
        // enqueue the task, so our task will never see the ready to run queue
        // again. The task itself will be deallocated once all reference counts
        // have been dropped elsewhere by the various wakers that contain it.
        //
        // Use ManuallyDrop to transfer the reference count ownership before
        // dropping the future so unwinding won't release the reference count.
        val mdSlot: io.github.kotlinmania.rustlang.core.mem.manuallydrop.ManuallyDrop<Task<Fut>>
        val task1 =
            if (prev) {
                mdSlot = ManuallyDrop.new(task)
                mdSlot
            } else {
                task
            }
        // Drop the future, even if it hasn't finished yet. This is safe
        // because we're dropping the future on the thread that owns
        // `FuturesUnordered`, which correctly tracks `Fut`s scopes and
        // such.
        run {
            // Set to `None` rather than `take()`ing to prevent moving the
            // future.
            (UnresolvedTypeLayout<Fut?>()).writeNative(((task1).deref().future.get()).rawAddress, null)
        }
    }

    /**
     * Insert a new task into the internal linked list.
     */
    public open fun link(task: Task<Fut>): ConstPtr {
        // `nextAll` should already be reset to the pending state before this
        // function is called.
        check(task.nextAll.load(Relaxed) == this.pendingNextAll())
        val ptr = Arc.intoRaw(task)
        // Atomically swap out the old head node to get the node that should be
        // assigned to `nextAll`.
        val next = this.headAll.swap(mutPtrFromRustCast(ptr), AcqRel)
        run {
            // Store the new list length in the new node.
            val newLen =
                if (next.isNull()) {
                    1
                } else {
                    // Make sure `nextAll` has been written to signal that it is
                    // safe to read `lenAll`.
                    next.spinNextAll(this.pendingNextAll(), Acquire)
                    next.lenAll.get() + 1
                }
            ptr.lenAll.get() = newLen
            // Write the old head as the next node pointer, signaling to other
            // threads that `lenAll` and `nextAll` are ready to read.
            ptr.nextAll.store(next, Release)
            // `prevAll` updates don't need to be synchronized, as the field is
            // only ever used after exclusive access has been acquired.
            if (!next.isNull()) {
                next.prevAll.get() = ptr
            }
        }
        return ptr
    }

    /**
     * Remove the task from the linked list tracking all tasks currently
     * managed by `FuturesUnordered`.
     * This method is unchecked because it has be guaranteed that `task` is a
     * valid pointer.
     */
    public open fun unlink(task: ConstPtr): Task<Fut> =
        run {
            // Compute the new list length now in case we're removing the head node
            // and won't be able to retrieve the correct length later.
            val head = this.headAll.getMut()
            check(!head.isNull())
            val newLen = head.lenAll.get() - 1
            val task1 = Arc.fromRaw(task)
            val next = task1.nextAll.load(Relaxed)
            val prev = task1.prevAll.get()
            task1.nextAll.store(this.pendingNextAll(), Relaxed)
            task1.prevAll.get() = MutPtr(0L)
            if (!next.isNull()) {
                next.prevAll.get() = prev
            }
            if (!prev.isNull()) {
                prev.nextAll.store(next, Relaxed)
            } else {
                this.headAll.getMut() = next
            }
            // Store the new list length in the head node.
            val head1 = this.headAll.getMut()
            if (!head1.isNull()) {
                head1.lenAll.get() = newLen
            }
            task1
        }

    /**
     * Returns the reserved value for `Task.nextAll` to indicate a pending
     * assignment from the thread that inserted the task.
     *
     * `FuturesUnordered.link` needs to update `Task` pointers in an order
     * that ensures any iterators created on other threads can correctly
     * traverse the entire `Task` list using the chain of `nextAll` pointers.
     * This could be solved with a compare-exchange loop that stores the
     * current `headAll` in `nextAll` and swaps out `headAll` with the new
     * `Task` pointer if the head hasn't already changed. Under heavy thread
     * contention, this compare-exchange loop could become costly.
     *
     * An alternative is to initialize `nextAll` to a reserved pending state
     * first, perform an atomic swap on `headAll`, and finally update
     * `nextAll` with the old head node. Iterators will then either see the
     * pending state value or the correct next node pointer, and can reload
     * `nextAll` as needed until the correct value is loaded. The number of
     * retries needed (if any) would be small and will always be finite, so
     * this should generally perform better than the compare-exchange loop.
     *
     * A valid `Task` pointer in the `headAll` list is guaranteed to never be
     * this value, so it is safe to use as a reserved value until the correct
     * value can be written.
     */
    public open fun pendingNextAll(): MutPtr {
        // The `ReadyToRunQueue` Note is never inserted into the `headAll`
        // list, and its pointer value will remain valid for the scope of
        // this `FuturesUnordered`, so we can make use of its value here.
        return mutPtrFromRustCast(Arc.asPtr(this.readyToRunQueue.skeletalImpl))
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { f.append("FuturesUnordered { ... }"); Result.Ok<Unit, Error>(Unit) }

    /**
     * Clears the set, removing all futures.
     */
    public open fun clear() {
        var selfMut = this
        selfMut = FuturesUnordered.new<Fut>()
    }

    public open fun drop() {
        // Before the strong reference to the queue is dropped we need all
        // futures to be dropped. See note at the bottom of this method.
        //
        // If there is a panic before this completes, we leak the queue.
        open class LeakQueueOnDrop<Fut>(
            public var value: FuturesUnordered<Fut>,
        ) {
            public var field0: FuturesUnordered<Fut>
                get() = value
                set(v) {
                    value = v
                }

            public open fun drop() {
                forget(this.value.readyToRunQueue)
            }
        }
        val guard = LeakQueueOnDrop(this)
        // When a `FuturesUnordered` is dropped we want to drop all futures
        // associated with it. At the same time though there may be tons of
        // wakers flying around which contain `Task<Fut>` references
        // inside them. We'll let those naturally get deallocated.
        while (!guard.value.headAll.getMut().isNull()) {
            val head = guard.value.headAll.getMut()
            val task = guard.value.unlink(head)
            guard.value.releaseTask(task)
        }
        forget(guard)
        // safe to release strong reference to queue
        // Note that at this point we could still have a bunch of tasks in the
        // ready to run queue. None of those tasks, however, have futures
        // associated with them so they're safe to destroy on any thread. At
        // this point the `FuturesUnordered` struct, the owner of the one strong
        // reference to the ready to run queue will drop the strong reference.
        // At that point whichever thread releases the strong refcount last (be
        // it this thread or some other thread as part of an `upgrade`) will
        // clear out the ready to run queue and free all remaining tasks.
        //
        // While that freeing operation isn't guaranteed to happen here, it's
        // guaranteed to happen "promptly" as no more "blocking work" will
        // happen while there's a strong refcount held.
    }

    public open fun intoIter(): Iter<Fut> = this.iter()

    public open fun intoIterIntoIterator(): IntoIter<Fut> {
        // `headAll` can be accessed directly and we don't need to spin on
        // `Task.nextAll` since we have exclusive access to the set.
        val task = this.headAll.getMut()
        val len =
            if (task.isNull()) {
                0
            } else {
                task.lenAll.get()
            }
        return IntoIter(len = len, inner = this)
    }

    public open fun <I> extend(iter: I) where I : Iterable<Fut> {
        for (item in iter) {
            this.push(item)
        }
    }

    public companion object {
        public operator fun <Fut> invoke(
            readyToRunQueue: ReadyToRunQueue<Fut>,
            headAll: AtomicPtr,
            isTerminated: AtomicBool,
        ): FuturesUnordered<Fut> = FuturesUnordered<Fut>(
            readyToRunQueue = readyToRunQueue,
            headAllCtorArg = headAll,
            isTerminated = isTerminated,
        )

        // FuturesUnordered is implemented using two linked lists. One which links all
        // futures managed by a `FuturesUnordered` and one that tracks futures that have
        // been scheduled for polling. The first linked list allows for thread safe
        // insertion of nodes at the head as well as forward iteration, but is otherwise
        // not thread safe and is only accessed by the thread that owns the
        // `FuturesUnordered` value for any other operations. The second linked list is
        // an implementation of the intrusive MPSC queue algorithm described by
        // 1024cores.net.
        //
        // When a future is submitted to the set, a task is allocated and inserted in
        // both linked lists. The next call to `pollNext` will (eventually) see this
        // task and call `poll` on the future.
        //
        // Before a managed future is polled, the current context's waker is replaced
        // with one that is aware of the specific future being run. This ensures that
        // wake-up notifications generated by that specific future are visible to
        // `FuturesUnordered`. When a wake-up notification is received, the task is
        // inserted into the ready to run queue, so that its future can be polled later.
        //
        // Each task is wrapped in an `Arc` and thereby atomically reference counted.
        // Also, each task contains an `AtomicBool` which acts as a flag that indicates
        // whether the task is currently inserted in the atomic queue. When a wake-up
        // notification is received, the task will only be inserted into the ready to
        // run queue if it isn't inserted already.
        public fun <Fut> default(): FuturesUnordered<Fut> = FuturesUnordered.new<Fut>()

        /**
         * Constructs a new, empty [FuturesUnordered].
         *
         * The returned [FuturesUnordered] does not contain any futures.
         * In this state, [`FuturesUnordered.pollNext`](Stream.pollNext) will
         * return [`Poll.Ready`](Poll.Ready).
         */
        public fun <Fut> new(): FuturesUnordered<Fut> {
            val skeletalImpl = Task(future = UnsafeCell.new(null), nextAll = AtomicPtr.new(MutPtr(0L)), prevAll = UnsafeCell.new(ConstPtr(0L)), lenAll = UnsafeCell.new(0), nextReadyToRun = AtomicPtr.new(MutPtr(0L)), queued = AtomicBool.new(true), readyToRunQueue = Weak.new(), woken = AtomicBool.new(false))
            val stubPtr = Arc.asPtr(skeletalImpl)
            val readyToRunQueue = ReadyToRunQueue(waker = AtomicWaker.new(), head = AtomicPtr.new(mutPtrFromRustCast(stubPtr)), tail = UnsafeCell.new(stubPtr), skeletalImpl = skeletalImpl)
            return FuturesUnordered(headAll = AtomicPtr.new(MutPtr(0L)), readyToRunQueue = readyToRunQueue, isTerminated = AtomicBool.new(false))
        }

        public fun <Fut, I> fromIter(iter: I): FuturesUnordered<Fut> where I : Iterable<Fut> {
            val acc = FuturesUnordered.new<Fut>()
            return iter.fold(acc, { acc1, item ->
                acc1.push(item)
                acc1
            })
        }
    }
}

public fun FuturesUnordered<FutureObj<Unit>>.spawnObj(futureObj: FutureObj<Unit>): Result<Unit, SpawnError> {
    this.push(futureObj)
    return ok(Unit)
}

public fun FuturesUnordered<LocalFutureObj<Unit>>.spawnLocalObj(futureObj: LocalFutureObj<Unit>): Result<Unit, SpawnError> {
    this.push(futureObj)
    return ok(Unit)
}

public fun <Output, Fut : Future<Output>> FuturesUnordered<Fut>.pollNext(cx: Context): Poll<Output?> {
    val len = this.len()
    // Keep track of how many child futures we have polled,
    // in case we want to forcibly yield.
    var polled = 0
    var yielded = 0
    // Ensure `parent` is correctly set.
    this.readyToRunQueue.waker.register(cx.waker())
    while (true) {
        // We're going to need to be very careful if the `poll`
        // method below panics. We need to (a) not leak memory and
        // (b) ensure that we still don't have any use-after-frees. To
        // manage this we do a few things:
        //
        // * A "bomb" is created which if dropped abnormally will call
        // `releaseTask`. That way we'll be sure the memory management
        // of the `task` is managed correctly. In particular
        // `releaseTask` will drop the future. This ensures that it is
        // dropped on this thread and not accidentally on a different
        // thread (bad).
        // * We unlink the task from our internal queue to preemptively
        // assume it'll panic, in which case we'll want to discard it
        // regardless.
        open class Bomb<Fut>(
            public var queue: FuturesUnordered<Fut>,
            public var task: Task<Fut>?,
        ) {
            public open fun drop() {
                when (val matchVal = this.task.also { this.task = null }) {
                    null -> {}
                    else -> {
                        val task = matchVal
                        this.queue.releaseTask(task)
                    }
                }
            }
        }
        // Safety: self guarantees the mutual exclusion `dequeue`
        // expects
        val task1 =
            when (val matchVal = this.readyToRunQueue.dequeue()) {
                is Dequeue.Empty -> {
                    if (this.isEmpty()) {
                        // We can only consider ourselves terminated once we
                        // have yielded a `None`
                        this.isTerminated.getMut() = true
                        return Poll.Ready(null)
                    } else {
                        return Poll.Pending()
                    }
                }
                is Dequeue.Inconsistent -> {
                    // At this point, it may be worth yielding the thread &
                    // spinning a few times... but for now, just yield using the
                    // task system.
                    cx.waker().wakeByRef()
                    return Poll.Pending()
                }
                is Dequeue.Data -> {
                    val (task) = matchVal
                    task
                }
            }
        check(((task1).rawAddress.toULong() != (this.readyToRunQueue.skeletalImpl()).rawAddress.toULong()))
        // Safety:
        // - `task` is a valid pointer.
        // - We are the only thread that accesses the `UnsafeCell` that
        // contains the future
        val future1 =
            when (val matchVal1 = task1.future.get()) {
                // If the future has already gone away then we're just
                // cleaning out this task. See the comment in
                // `releaseTask` for more information, but we're basically
                // just taking ownership of our reference count here.
                null -> {
                    // This case only happens when `releaseTask` was called
                    // for this task before and couldn't drop the task
                    // because it was already enqueued in the ready to run
                    // queue.
                    // Safety: `task` is a valid pointer
                    val task2 = Arc.fromRaw(task1)
                    // Double check that the call to `releaseTask` really
                    // happened. Calling it required the task to be unlinked.
                    check(task2.nextAll.load(Relaxed) == this.pendingNextAll())
                    run {
                        check(task2.prevAll.get().isNull())
                    }
                    continue
                }
                else -> {
                    val future = matchVal1
                    future
                }
            }
        // Safety: `task` is a valid pointer
        val task3 = this.unlink(task1)
        // Unset queued flag: This must be done before polling to ensure
        // that the future's task gets rescheduled if it sends a wake-up
        // notification **during** the call to `poll`.
        val prev = task3.queued.swap(false, SeqCst)
        check(prev)
        val bomb = Bomb(task = task3, queue = this)
        // Poll the underlying future with the appropriate waker
        // implementation. This is where a large bit of the unsafety
        // starts to stem from internally. The waker is basically just
        // our `Arc<Task<Fut >>` and can schedule the future for polling by
        // enqueuing itself in the ready to run queue.
        //
        // Critically though `Task<Fut>` won't actually access `Fut`, the
        // future, while it's floating around inside of wakers.
        // These structs will basically just use `Fut` to size
        // the internal allocation, appropriately accessing fields and
        // deallocating the task if need be.
        val res = run {
            val task4 = bomb.task!!
            // We are only interested in whether the future is awoken before it
            // finishes polling, so reset the flag here.
            task4.woken.store(false, Relaxed)
            // SAFETY: see the comments of Bomb and this block.
            val waker = Task.wakerRef(task4)
            val cx1 = Context.fromWaker(waker)
            // Safety: We won't move the future ever again
            val future2 = Pin.newUnchecked(future1)
            future2.poll(cx1)
        }
        polled += 1
        when (res) {
            is Poll.Pending -> {
                val task5 = (bomb.task.also { bomb.task = null })!!
                // If the future was awoken during polling, we assume
                // the future wanted to explicitly yield.
                yielded += task5.woken.load(Relaxed).toInt()
                bomb.queue.link(task5)
                // If a future yields, we respect it and yield here.
                // If all futures have been polled, we also yield here to
                // avoid starving other tasks waiting on the executor.
                // (polling the same future twice per iteration may cause
                // the problem: https://github.com/rust-lang/futures-rs/pull/2333)
                if (yielded >= 2 || polled == len) {
                    cx.waker().wakeByRef()
                    return Poll.Pending()
                }
                continue
            }
            is Poll.Ready -> {
                val (output) = res
                return Poll.Ready(output)
            }
        }
    }
}

public fun <Output, Fut : Future<Output>> FuturesUnordered<Fut>.sizeHint(): Pair<Int, Int?> {
    val len = this.len()
    return Pair(len, len)
}

public fun <Output, Fut : Future<Output>> FuturesUnordered<Fut>.isTerminated(): Boolean = this.isTerminated.load(Relaxed)
