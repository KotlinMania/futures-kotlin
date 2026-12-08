// port-lint: source stream/futures_unordered/task.rs
package io.github.kotlinmania.futures.util.stream.futuresunordered.task

import io.github.kotlinmania.futures.task.ArcWake
import io.github.kotlinmania.futures.util.stream.futuresunordered.abort.abort
import io.github.kotlinmania.futures.util.stream.futuresunordered.readytorunqueue.ReadyToRunQueue
import io.github.kotlinmania.mem.ManuallyDrop
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.rcs.arc.Weak
import io.github.kotlinmania.rustlang.alloc.rcs.arc.fromRaw
import io.github.kotlinmania.rustlang.core.cell.UnsafeCell
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.cmp.Ordering
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.cast
import io.github.kotlinmania.rustlang.core.ptr.mutptr.cast
import io.github.kotlinmania.rustlang.core.ptr.mutptr.swap
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.Relaxed
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.SeqCst
import io.github.kotlinmania.rustlang.core.sync.atomic.asPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.core.sync.atomic.swap
import io.github.kotlinmania.rustlang.core.task.wake.RawWaker
import io.github.kotlinmania.rustlang.core.task.wake.RawWakerVTable
import io.github.kotlinmania.rustlang.core.task.wake.Waker

public open class Task<Fut> internal constructor(
    // The future
    public var future: UnsafeCell<Fut?>,
    nextAllCtorArg: AtomicPtr,
    prevAllCtorArg: UnsafeCell<ConstPtr>,
    lenAllCtorArg: UnsafeCell<Int>,
    nextReadyToRunCtorArg: AtomicPtr,
    readyToRunQueueCtorArg: Weak<ReadyToRunQueue<Fut>, Global>,
    // Whether or not this task is currently in the ready to run queue
    public var queued: AtomicBool,
    // Whether the future was awoken during polling
    // It is possible for this flag to be set to true after the polling,
    // but it will be ignored.
    public var woken: AtomicBool,
) : ArcWake, AutoCloseable {
    // Next pointer for linked list tracking all active tasks (use
    // `spinNextAll` to read when access is shared across threads)
    public var nextAll: AtomicPtr = nextAllCtorArg
        internal set

    // Previous task in linked list tracking all active tasks
    public var prevAll: UnsafeCell<ConstPtr> = prevAllCtorArg
        internal set

    // Length of the linked list tracking all active tasks when this node was
    // inserted (use `spinNextAll` to synchronize before reading when access
    // is shared across threads)
    public var lenAll: UnsafeCell<Int> = lenAllCtorArg
        internal set

    // Next pointer in ready to run queue
    public var nextReadyToRun: AtomicPtr = nextReadyToRunCtorArg
        internal set

    // Queue that we'll be enqueued to when woken
    public var readyToRunQueue: Weak<ReadyToRunQueue<Fut>, Global> = readyToRunQueueCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    // `Task` can be sent across threads safely because it ensures that
    // the underlying `Fut` type isn't touched from any of its methods.
    //
    // The parent (`super`) module is trusted not to access `future`
    // across different threads.

    /**
     * Spins until `nextAll` is no longer set to `pendingNextAll`.
     *
     * The temporary `pendingNextAll` value is typically overwritten fairly
     * quickly after a node is inserted into the list of all futures, so this
     * should rarely spin much.
     *
     * When it returns, the correct `nextAll` value is returned.
     *
     * `Relaxed` or `Acquire` ordering can be used. `Acquire` ordering must be
     * used before `lenAll` can be safely read.
     */
    public open fun spinNextAll(pendingNextAll: MutPtr, ordering: Ordering): ConstPtr {
        while (true) {
            val next = this.nextAll.load(ordering)
            if (((next).rawAddress.toULong() != (pendingNextAll).rawAddress.toULong())) {
                return (next).asConstPtr()
            }
        }
    }

    public open fun drop() {
        // Since `Task<Fut>` is sent across all threads for any scope,
        // regardless of `Fut`, we, to guarantee memory safety, can't actually
        // touch `Fut` at any time except when we have a reference to the
        // `FuturesUnordered` itself .
        //
        // Consequently it *should* be the case that we always drop futures from
        // the `FuturesUnordered` instance. This is a bomb, just in case there's
        // a bug in that logic.
        if (rustDerefPtr<Fut?>(this.future.get()) != null) {
            abort("future still here when dropping")
        }
    }

    public companion object {
        public operator fun <Fut> invoke(
            future: UnsafeCell<Fut?>,
            nextAll: AtomicPtr,
            prevAll: UnsafeCell<ConstPtr>,
            lenAll: UnsafeCell<Int>,
            nextReadyToRun: AtomicPtr,
            readyToRunQueue: Weak<ReadyToRunQueue<Fut>, Global>,
            queued: AtomicBool,
            woken: AtomicBool,
        ): Task<Fut> = Task<Fut>(
            future = future,
            nextAllCtorArg = nextAll,
            prevAllCtorArg = prevAll,
            lenAllCtorArg = lenAll,
            nextReadyToRunCtorArg = nextReadyToRun,
            readyToRunQueueCtorArg = readyToRunQueue,
            queued = queued,
            woken = woken,
        )

        public fun <Fut> wakeByRef(arcSelf: Task<Fut>) {
            val inner1 =
                when (val matchVal = arcSelf.readyToRunQueue.upgrade()) {
                    null -> { return }
                    else -> {
                        val inner = matchVal
                        inner
                    }
                }
            arcSelf.woken.store(true, Relaxed)
            // It's our job to enqueue this task it into the ready to run queue. To
            // do this we set the `queued` flag, and if successful we then do the
            // actual queueing operation, ensuring that we're only queued once.
            //
            // Once the task is inserted call `wake` to notify the parent task,
            // as it'll want to come along and run our task later.
            //
            // Note that we don't change the reference count of the task here,
            // we merely enqueue the raw pointer. The `FuturesUnordered`
            // implementation guarantees that if we set the `queued` flag that
            // there's a reference count held by the main `FuturesUnordered` queue
            // still.
            val prev = arcSelf.queued.swap(true, SeqCst)
            if (!prev) {
                inner1.enqueue(Arc.asPtr(arcSelf))
                inner1.waker.wake()
            }
        }

        /**
         * Returns a waker reference for this task without cloning the Arc.
         */
        public fun <Fut> wakerRef(thisRef: Task<Fut>): WakerRef = WakerRef.wakerRef(thisRef)
    }
}

public open class WakerRef internal constructor(
    wakerCtorArg: ManuallyDrop<Waker>,
    markerCtorArg: PhantomData<Unit>,
) {
    public var waker: ManuallyDrop<Waker> = wakerCtorArg
        internal set

    public var marker: PhantomData<Unit> = markerCtorArg
        internal set

    public open fun deref(): Waker = this.waker

    public companion object {
        public operator fun invoke(
            waker: ManuallyDrop<Waker>,
            marker: PhantomData<Unit>,
        ): WakerRef = WakerRef(
            wakerCtorArg = waker,
            markerCtorArg = marker,
        )

        public fun newUnowned(waker: ManuallyDrop<Waker>): WakerRef = WakerRef(waker = waker, marker = PhantomData())
    }
}

/**
 * Copy of `futureTask.wakerRef` without `W:` bound.
 *
 * # Safety
 *
 * The caller must guarantee that use-after-free will not occur.
 */
public fun <W> wakerRef(wake: W): WakerRef where W : ArcWake {
    // simply copy the pointer instead of using Arc.intoRaw,
    // as we don't actually keep a refcount by using ManuallyDrop.<
    val ptr = Arc.asPtr(wake).cast()
    val waker = io.github.kotlinmania.rustlang.core.mem.manuallydrop.ManuallyDrop.new(Waker.fromRaw(RawWaker.new(ptr, wakerVtable<W>())))
    return WakerRef.newUnowned(waker)
}

internal fun <W : ArcWake> wakerVtable(): RawWakerVTable = RawWakerVTable.new({ arg0: ConstPtr -> cloneArcRaw<W>(arg0) }, { arg0: ConstPtr -> wakeArcRaw<W>(arg0) }, { arg0: ConstPtr -> wakeByRefArcRaw<W>(arg0) }, { arg0: ConstPtr -> dropArcRaw<W>(arg0) })

// Note: panics on Arc.clone / refcount changes could wreak havoc on the
// code here. We should guard against this by aborting.
internal fun <T : ArcWake> increaseRefcount(data: ConstPtr) {
    // Retain Arc, but don't touch refcount by wrapping in ManuallyDrop
    val arc = io.github.kotlinmania.rustlang.core.mem.manuallydrop.ManuallyDrop.new(Arc.fromRaw(data.cast()))
    // Now increase refcount, but don't drop new refcount either
    run<io.github.kotlinmania.rustlang.core.mem.manuallydrop.ManuallyDrop> { arc.clone() }
}

internal fun <T : ArcWake> cloneArcRaw(data: ConstPtr): RawWaker {
    increaseRefcount<T>(data)
    return RawWaker.new(data, wakerVtable<T>())
}

internal fun <T : ArcWake> wakeArcRaw(data: ConstPtr) {
    val arc: T = Arc.fromRaw(data.cast())
    arc.wake()
}

internal fun <T : ArcWake> wakeByRefArcRaw(data: ConstPtr) {
    // Retain Arc, but don't touch refcount by wrapping in ManuallyDrop
    val arc = io.github.kotlinmania.rustlang.core.mem.manuallydrop.ManuallyDrop.new(Arc.fromRaw(data.cast()))
    ArcWake.wakeByRef(arc)
}

internal fun <T : ArcWake> dropArcRaw(data: ConstPtr) {
    drop(Arc.fromRaw(data.cast()))
}
