// port-lint: source lock/bilock.rs
package io.github.kotlinmania.futures.util.lock.bilock

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.core.task.Waker
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.rustlang.alloc.boxed.Box
import io.github.kotlinmania.rustlang.alloc.boxed.fromRaw
import io.github.kotlinmania.rustlang.alloc.boxed.intoRaw
import io.github.kotlinmania.rustlang.alloc.boxed.new
import io.github.kotlinmania.rustlang.core.cell.UnsafeCell
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.DebugTuple
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.mem.transmuteWithLayouts
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.mutptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.swap
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.SeqCst
import io.github.kotlinmania.rustlang.core.sync.atomic.compareExchange
import io.github.kotlinmania.rustlang.core.sync.atomic.intoInner
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.swap

// Futures-powered synchronization primitives.

/**
 * A type of futures-powered synchronization primitive which is a mutex between
 * two possible owners.
 *
 * This primitive is not as generic as a full-blown mutex but is sufficient for
 * many use cases where there are only two possible owners of a resource. The
 * implementation of `BiLock` can be more optimized for just the two possible
 * owners.
 *
 * Note that it's possible to use this lock through a poll-style interface with
 * the `pollLock` method but you can also use it as a future with the `lock`
 * method that consumes a `BiLock` and returns a future that will resolve when
 * it's locked.
 *
 * A `BiLock` is typically used for "split" operations where data which serves
 * two purposes wants to be split into two to be worked with separately. For
 * example a TCP stream could be both a reader and a writer or a framing layer
 * could be both a stream and a sink for messages. A `BiLock` enables splitting
 * these two and then using each independently in a futures-powered fashion.
 *
 * This type is only available when the `bilock` feature of this
 * library is activated.
 */
public open class BiLock<T>(
    public var arc: Inner<T>,
) {
    /**
     * Attempt to acquire this lock, returning `Pending` if it can't be
     * acquired.
     *
     * This function will acquire the lock in a nonblocking fashion, returning
     * immediately if the lock is already held. If the lock is successfully
     * acquired then `Poll.Ready` is returned with a value that represents
     * the locked value (and can be used to access the protected data). The
     * lock is unlocked when the returned `BiLockGuard` is dropped.
     *
     * If the lock is already held then this function will return
     * `Poll.Pending`. In this case the current task will also be scheduled
     * to receive a notification when the lock would otherwise become
     * available.
     *
     * # Panics
     *
     * This function will panic if called outside the context of a future's
     * task.
     */
    public open fun pollLock(cx: Context): Poll<BiLockGuard<T>> {
        var waker = null
        while (true) {
            val n = this.arc.state.swap(invalidPtr(1), SeqCst)
            when (n.toInt()) {
                // Woohoo, we grabbed the lock!
                0 -> { return Poll.Ready(BiLockGuard(bilock = this)) }
                // Oops, someone else has locked the lock
                1 -> {}
                // A task was previously blocked on this lock, likely our task,
                // so we need to update that task.
                else -> run {
                    var prev = Box.fromRaw(n)
                    prev = cx.waker().clone()
                    waker = prev
                }
            }
            // type ascription for safety's sake!
            val me: Waker = (waker.also { waker = null } ?: cx.waker().clone())
            val me1 = Box.intoRaw(Box.new(me))
            run {
                val matchVal = this.arc.state.compareExchange(invalidPtr(1), me1, SeqCst, SeqCst)
                when {
                    // The lock is still locked, but we've now parked ourselves, so
                    // just report that we're scheduled to receive a notification.
                    matchVal is Result.Ok -> { return Poll.Pending() }
                    // Oops, looks like the lock was unlocked after our swap above
                    // and before the compareExchange. Deallocate what we just
                    // allocated and go through the loop again.
                    matchVal is Result.Err && matchVal.errValue().isNull() -> run {
                        waker = Box.fromRaw<UByte>(me1).deref()
                    }
                    // The top of this loop set the previous state to 1, so if we
                    // failed the CAS above then it's because the previous value was
                    // *not* zero or one. This indicates that a task was blocked,
                    // but we're trying to acquire the lock and there's only one
                    // other reference of the lock, so it should be impossible for
                    // that task to ever block itself.
                    matchVal is Result.Err -> {
                        val n1 = matchVal.errValue()
                        error("invalid state: ${n1.toInt()}")
                    }
                    else -> error("unreachable")
                }
            }
        }
    }

    /**
     * Returns `true` only if the other `BiLock<T>` originated from the same call to `BiLock.new`.
     */
    public open fun isPairOf(other: BiLock<T>): Boolean = Arc.ptrEq(this.arc, other.arc)

    /**
     * Attempts to put the two "halves" of a `BiLock<T>` back together and
     * recover the original value. Succeeds only if the two `BiLock<T>`s
     * originated from the same call to `BiLock.new`.
     */
    public open fun reunite(other: BiLock<T>): Result<T, ReuniteError<T>> =
        if (this.isPairOf(other)) {
            drop(other)
            val inner = (Arc.tryUnwrap(this.arc).ok() ?: error("futures: try_unwrap failed in BiLock<T>::reunite"))
            ok(inner.intoValue())
        } else {
            err(ReuniteError(this, other))
        }

    public open fun unlock() {
        val n = this.arc.state.swap(MutPtr(0L), SeqCst)
        when (n.toInt()) {
            // we've locked the lock, shouldn't be possible for us to see an
            // unlocked lock.
            0 -> error("invalid unlocked state")
            // Ok, no one else tried to get the lock, we're done.
            1 -> {}
            // Another task has parked themselves on this lock, let's wake them
            // up as its now their turn.
            else -> run {
                Box.fromRaw(n).wake()
            }
        }
    }

    public companion object {
        /**
         * Creates a new `BiLock` protecting the provided data.
         *
         * Two handles to the lock are returned, and these are the only two handles
         * that will ever be available to the lock. These can then be sent to separate
         * tasks to be managed there.
         *
         * The data behind the bilock is considered to be pinned, which allows `Pin`
         * references to locked data. However, this means that the locked value
         * will only be available through `Pin<T>` (not `T`) unless `T` is `Unpin`.
         * Similarly, reuniting the lock and extracting the inner value is only
         * possible when `T` is `Unpin`.
         */
        public fun <T> new(t: T): Pair<BiLock<T>, BiLock<T>> {
            val arc = Inner(state = AtomicPtr.new(MutPtr(0L)), value = UnsafeCell.new(t))
            return Pair(BiLock(arc = arc.clone()), BiLock(arc = arc))
        }
    }
}

public open class Inner<T> internal constructor(
    stateCtorArg: AtomicPtr,
    public var value: UnsafeCell<T>?,
) : AutoCloseable {
    public var state: AtomicPtr = stateCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    public open fun intoValue(): T = (this.value.also { this.value = null })!!.intoInner()

    public open fun drop() {
        check(this.state.load(SeqCst).isNull())
    }

    public companion object {
        public operator fun <T> invoke(
            state: AtomicPtr,
            value: UnsafeCell<T>?,
        ): Inner<T> = Inner<T>(
            stateCtorArg = state,
            value = value,
        )
    }
}

/**
 * Error indicating two `BiLock<T>`s were not two halves of a whole, and
 * thus could not be `reunite`d.
 */
public open class ReuniteError<T>(
    public var field0: BiLock<T>,
    public var field1: BiLock<T>,
) {
    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugTuple(f, "ReuniteError").field("...").finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun fmtDisplay(f: StringBuilder): Result<Unit, Error> = run { f.append("tried to reunite two BiLocks that don't form a pair"); Result.Ok<Unit, Error>(Unit) }

    public companion object
}

/**
 * Returned RAII guard from the `pollLock` method.
 *
 * This structure acts as a sentinel to the data in the `BiLock<T>` itself,
 * implementing `Deref` and `DerefMut` to `T`. When dropped, the lock will be
 * unlocked.
 */
public open class BiLockGuard<T>(
    public var bilock: BiLock<T>,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    // We allow parallel access to T via Deref, so Sync bound is also needed here.

    public open fun deref(): T = rustDerefPtr<T>(this.bilock.arc.value!!.get())

    public open fun derefMut(): T = rustDerefPtr<T>(this.bilock.arc.value!!.get())

    /**
     * Get a mutable pinned reference to the locked value.
     */
    public open fun asPinMut(): Pin<T> {
        // Safety: we never allow moving a !Unpin value out of a bilock, nor
        // allow mutable access to it
        return Pin.newUnchecked(rustDerefPtr<T>(this.bilock.arc.value!!.get()))
    }

    public open fun drop() {
        this.bilock.unlock()
    }

    public companion object
}

// Based on core.ptr.invalidMut. Equivalent to `addr as * T`, but is strict-provenance compatible.
internal fun invalidPtr(addr: Int): MutPtr {
    // SAFETY: every valid integer is also a valid pointer (as long as you don't dereference that
    // pointer).
    return transmuteWithLayouts<Int, MutPtr>(addr, PrimitiveLayouts.USIZE32, PrimitiveLayouts.mutPtrLayout(64L))
}
