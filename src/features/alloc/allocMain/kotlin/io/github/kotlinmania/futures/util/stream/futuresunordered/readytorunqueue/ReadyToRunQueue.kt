// port-lint: source stream/futures_unordered/ready_to_run_queue.rs
package io.github.kotlinmania.futures.util.stream.futuresunordered.readytorunqueue

import io.github.kotlinmania.futures.core.task.internal.AtomicWaker
import io.github.kotlinmania.futures.util.stream.futuresunordered.abort.abort
import io.github.kotlinmania.futures.util.stream.futuresunordered.task.Task
import io.github.kotlinmania.rustlang.alloc.rcs.arc.fromRaw
import io.github.kotlinmania.rustlang.core.mem.AddressableLocal
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.TypeLayout
import io.github.kotlinmania.rustlang.core.mem.UnresolvedTypeLayout
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.swap
import io.github.kotlinmania.rustlang.core.slice.asMutPtr
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.AcqRel
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.Acquire
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.Relaxed
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.Release
import io.github.kotlinmania.rustlang.core.sync.atomic.asPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.core.sync.atomic.swap

public sealed class Dequeue<Fut> {
    public class Data<Fut> internal constructor(valueCtorArg: ConstPtr) : Dequeue<Fut>() {
        public var value: ConstPtr = valueCtorArg
            internal set

        public operator fun component1(): ConstPtr = this.value

        public fun copy(value: ConstPtr = this.value): Data<Fut> = Data<Fut>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Data<*>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun <Fut> invoke(
                value: ConstPtr,
            ): Data<Fut> = Data<Fut>(
                valueCtorArg = value,
            )
        }
    }
    public class Empty<Fut>() : Dequeue<Fut>()
    public class Inconsistent<Fut>() : Dequeue<Fut>()
}

public open class ReadyToRunQueue<Fut> internal constructor(
    // The waker of the task using `FuturesUnordered`.
    public var waker: AtomicWaker,
    headCtorArg: AtomicPtr,
    tailCtorArg: AddressableLocal<ConstPtr>,
    internal var skeletalImpl: Task<Fut>,
) : AutoCloseable {
    // Head/tail of the readiness queue
    public var head: AtomicPtr = headCtorArg
        internal set

    public var tail: AddressableLocal<ConstPtr> = tailCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    /**
     * An MPSC queue into which the tasks containing the futures are inserted
     * whenever the future inside is scheduled for polling.
     */
    // Note: this takes raw pointer without safety conditions.

    /**
     * The enqueue function from the 1024cores intrusive MPSC queue algorithm.
     */
    public open fun enqueue(task: ConstPtr, typeLayoutFut: TypeLayout<Fut> = UnresolvedTypeLayout()) {
        run {
            check(rustDerefPtr<Task<Fut>>(task).queued.load(Relaxed))
            // This action does not require any coordination
            rustDerefPtr<Task<Fut>>(task).nextReadyToRun.store(MutPtr(0L), Relaxed)
            // Note that these atomic orderings come from 1024cores
            val task1 = MutPtr(task.rawAddress, task.rawMeta)
            val prev = this.head.swap(task1, AcqRel)
            prev.nextReadyToRun.store(task1, Release)
        }
    }

    /**
     * The dequeue function from the 1024cores intrusive MPSC queue algorithm
     *
     * Note that this is unchecked as it required mutual exclusion (only one
     * thread can call this) to be guaranteed elsewhere.
     */
    public open fun dequeue(): Dequeue<Fut> {
        return run {
            var tail = (PrimitiveLayouts.constPtrLayout(64L)).readNative((this.tail.asMutPtr()).rawAddress)
            var next = rustDerefPtr<Task<Fut>>(tail).nextReadyToRun.load(Acquire)
            if (((tail).rawAddress.toULong() == (this.skeletalImpl()).rawAddress.toULong())) {
                if (next.isNull()) {
                    return Dequeue.Empty()
                }
                (PrimitiveLayouts.constPtrLayout(64L)).writeNative((this.tail.asMutPtr()).rawAddress, next)
                tail = next
                next = rustDerefPtr<Dequeue<Fut>>(next).nextReadyToRun.load(Acquire)
            }
            if (!next.isNull()) {
                (PrimitiveLayouts.constPtrLayout(64L)).writeNative((this.tail.asMutPtr()).rawAddress, next)
                check(((tail).rawAddress.toULong() != (this.skeletalImpl()).rawAddress.toULong()))
                return Dequeue.Data(tail)
            }
            if ((((this.head.load(Acquire)).let { ptrSrc -> ConstPtr(ptrSrc.rawAddress, ptrSrc.rawMeta) }).rawAddress.toULong() != (tail).rawAddress.toULong())) {
                return Dequeue.Inconsistent()
            }
            this.enqueue(this.skeletalImpl())
            next = rustDerefPtr<Task<Fut>>(tail).nextReadyToRun.load(Acquire)
            if (!next.isNull()) {
                (PrimitiveLayouts.constPtrLayout(64L)).writeNative((this.tail.asMutPtr()).rawAddress, next)
                return Dequeue.Data(tail)
            }
            Dequeue.Inconsistent()
        }
    }

    public open fun skeletalImpl(): ConstPtr = Arc.asPtr(this.skeletalImpl)

    public open fun drop() {
        // Once we're in the destructor for `Inner<Fut>` we need to clear out
        // the ready to run queue of tasks if there's anything left in there.
        //
        // Note that each task has a strong reference count associated with it
        // which is owned by the ready to run queue. All tasks should have had
        // their futures dropped already by the `FuturesUnordered` destructor
        // above, so we're just pulling out tasks and dropping their refcounts.
        while (true) {
            when (val matchVal = this.dequeue()) {
                is Dequeue.Empty -> { break }
                is Dequeue.Inconsistent -> abort("inconsistent in drop")
                is Dequeue.Data -> {
                    val (ptr) = matchVal
                    drop(Arc.fromRaw(ptr))
                }
            }
        }
    }

    public companion object {
        public operator fun <Fut> invoke(
            waker: AtomicWaker,
            head: AtomicPtr,
            tail: AddressableLocal<ConstPtr>,
            skeletalImpl: Task<Fut>,
        ): ReadyToRunQueue<Fut> = ReadyToRunQueue<Fut>(
            waker = waker,
            headCtorArg = head,
            tailCtorArg = tail,
            skeletalImpl = skeletalImpl,
        )
    }
}
