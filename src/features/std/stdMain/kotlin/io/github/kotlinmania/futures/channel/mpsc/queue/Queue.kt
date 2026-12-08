// port-lint: source mpsc/queue.rs
package io.github.kotlinmania.futures.channel.mpsc.queue

import io.github.kotlinmania.futures.channel.mpsc.queue.PopResult.*
import io.github.kotlinmania.rustlang.alloc.boxed.Box
import io.github.kotlinmania.rustlang.alloc.boxed.fromRaw
import io.github.kotlinmania.rustlang.alloc.boxed.intoRaw
import io.github.kotlinmania.rustlang.alloc.boxed.new
import io.github.kotlinmania.rustlang.core.cell.UnsafeCell
import io.github.kotlinmania.rustlang.core.mem.AddressableLocal
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.mutptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.swap
import io.github.kotlinmania.rustlang.core.slice.asMutPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.core.sync.atomic.swap

// A mostly lock-free multi-producer, single consumer queue for sending
// messages between asynchronous tasks.
//
// The queue implementation is essentially the same one used for mpsc channels
// in the standard library.
//
// Note that the current implementation of this queue has a caveat of the `pop`
// method, and see the method for more information about it. Due to this
// caveat, this queue may not be appropriate for all use-cases.

/**
 * A result of the `pop` function.
 */
public sealed class PopResult<T> {
    /**
     * Some data has been popped
     */
    public data class Data<T>(public var value: T) : PopResult<T>()
    /**
     * The queue is empty
     */
    public class Empty<T>() : PopResult<T>()
    /**
     * The queue is in an inconsistent state. Popping data should succeed, but
     * some pushers have yet to make enough progress in order allow a pop to
     * succeed. It is recommended that a pop() occur "in the near future" in
     * order to see if the sender has made progress or not
     */
    public class Inconsistent<T>() : PopResult<T>()
}

public open class Node<T> internal constructor(
    nextCtorArg: AtomicPtr,
    public var value: T?,
) {
    public var next: AtomicPtr = nextCtorArg
        internal set

    public companion object {
        public operator fun <T> invoke(
            next: AtomicPtr,
            value: T?,
        ): Node<T> = Node<T>(
            nextCtorArg = next,
            value = value,
        )

        public fun <T> new(v: T?): MutPtr = Box.intoRaw(Box.new(Node(next = AtomicPtr.new(MutPtr(0L)), value = v)))
    }
}

/**
 * The multi-producer single-consumer structure. This is not cloneable, but it
 * may be safely shared so long as it is guaranteed that there is only one
 * popper at a time (many pushers are allowed).
 */
public open class Queue<T> internal constructor(
    headCtorArg: AtomicPtr,
    tailCtorArg: AddressableLocal<MutPtr>,
) : AutoCloseable {
    public var head: AtomicPtr = headCtorArg
        internal set

    public var tail: AddressableLocal<MutPtr> = tailCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    /**
     * Pushes a new value onto this queue.
     */
    public open fun push(t: T) {
        run {
            val n = Node.new(t)
            val prev = this.head.swap(n, Ordering.AcqRel)
            prev.next.store(n, Ordering.Release)
        }
    }

    /**
     * Pops some data from this queue.
     *
     * Note that the current implementation means that this function cannot
     * return `Option<T>`. It is possible for this queue to be in an
     * inconsistent state where many pushes have succeeded and completely
     * finished, but pops cannot return `Some(t)`. This inconsistent state
     * happens when a pusher is preempted at an inopportune moment.
     *
     * This inconsistent state means that this queue does indeed have data, but
     * it does not currently have access to it at this time.
     *
     * This function is unchecked because only one thread can call it at a time.
     */
    public open fun pop(): PopResult<T> {
        return run {
            val tail = (PrimitiveLayouts.mutPtrLayout(64L)).readNative((this.tail.asMutPtr()).rawAddress)
            val next = rustDerefPtr<Node<T>>(tail).next.load(Ordering.Acquire)
            if (!next.isNull()) {
                (PrimitiveLayouts.mutPtrLayout(64L)).writeNative((this.tail.asMutPtr()).rawAddress, next)
                check(rustDerefPtr<Node<T>>(tail).value == null)
                check(rustDerefPtr<PopResult<T>>(next).value != null)
                val ret = rustDerefPtr<PopResult<T>>(next).value.take()!!
                drop(Box.fromRaw<PopResult<T>>(tail).deref())
                return Data(ret)
            }
            if (((this.head.load(Ordering.Acquire)).rawAddress.toULong() == (tail).rawAddress.toULong())) {
                Empty()
            } else {
                Inconsistent()
            }
        }
    }

    /**
     * Pop an element similarly to `pop` function, but spin-wait on inconsistent
     * queue state instead of returning `Inconsistent`.
     *
     * This function is unchecked because only one thread can call it at a time.
     */
    public open fun popSpin(): T? {
        while (true) {
            when (val matchVal = this.pop()) {
                is PopResult.Empty -> { return null }
                is PopResult.Data -> {
                    val (t) = matchVal
                    return t
                }
                // Inconsistent means that there will be a message to pop
                // in a short time. This branch can only be reached if
                // values are being produced from another thread, so there
                // are a few ways that we can deal with this:
                //
                // 1) Spin
                // 2) thread.yieldNow()
                // 3) task.current().unwrap() & return Pending
                //
                // For now, thread.yieldNow() is used, but it would
                // probably be better to spin a few times then yield.
                is PopResult.Inconsistent -> {
                    Thread.yieldNow()
                }
            }
        }
    }

    public open fun drop() {
        run {
            var cur = (PrimitiveLayouts.mutPtrLayout(64L)).readNative((this.tail.asMutPtr()).rawAddress)
            while (!cur.isNull()) {
                val next = rustDerefPtr<Node<T>>(cur).next.load(Ordering.Relaxed)
                drop(Box.fromRaw(cur))
                cur = next
            }
        }
    }

    public companion object {
        public operator fun <T> invoke(
            head: AtomicPtr,
            tail: AddressableLocal<MutPtr>,
        ): Queue<T> = Queue<T>(
            headCtorArg = head,
            tailCtorArg = tail,
        )

        /**
         * Creates a new queue that is safe to share among multiple producers and
         * one consumer.
         */
        public fun <T> new(): Queue<T> {
            val skeletalImpl = Node.new(null)
            return Queue(head = AtomicPtr.new(skeletalImpl), tail = UnsafeCell.new(skeletalImpl))
        }
    }
}
