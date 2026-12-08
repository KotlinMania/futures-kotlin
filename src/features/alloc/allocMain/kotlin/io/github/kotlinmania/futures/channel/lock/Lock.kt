// port-lint: source lock.rs
package io.github.kotlinmania.futures.channel.lock

import io.github.kotlinmania.rustlang.core.cell.UnsafeCell
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.SeqCst
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.core.sync.atomic.swap

// A "mutex" which only supports `tryLock`
//
// As a futures library the eventual call to an event loop should be the only
// thing that ever blocks, so this is assisted with a fast user-space
// implementation of a lock that can only have a `tryLock` operation.

/**
 * A "mutex" around a value, similar to `std.sync.Mutex<T>`.
 *
 * This lock only supports the `tryLock` operation, however, and does not
 * implement poisoning.
 */
public open class Lock<T>(
    public var locked: AtomicBool,
    public var data: UnsafeCell<T>,
) {
    // The `Lock` structure is basically just a `Mutex<T>`, and these two impls are
    // intended to mirror the standard library's corresponding impls for `Mutex<T>`.
    //
    // If a `T` is sendable across threads, so is the lock, and `T` must be sendable
    // across threads to be `Sync` because it allows mutable access from multiple
    // threads.

    /**
     * Attempts to acquire this lock, returning whether the lock was acquired or
     * not.
     *
     * If `Some` is returned then the data this lock protects can be accessed
     * through the sentinel. This sentinel allows both mutable and immutable
     * access.
     *
     * If `None` is returned then the lock is already locked, either elsewhere
     * on this thread or on another thread.
     */
    public open fun tryLock(): TryLock<T>? =
        if (!this.locked.swap(true, SeqCst)) {
            TryLock(ptr = this)
        } else {
            null
        }

    public companion object {
        /**
         * Creates a new lock around the given value.
         */
        public fun <T> new(t: T): Lock<T> = Lock(locked = AtomicBool.new(false), data = UnsafeCell.new(t))
    }
}

/**
 * Sentinel representing an acquired lock through which the data can be
 * accessed.
 */
public open class TryLock<T>(
    public var ptr: Lock<T>,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun deref(): T {
        // The existence of `TryLock` represents that we own the lock, so we
        // can safely access the data here.
        return rustDerefPtr<T>(this.ptr.data.get())
    }

    public open fun derefMut(): T {
        // The existence of `TryLock` represents that we own the lock, so we
        // can safely access the data here.
        //
        // Additionally, we're the *only* `TryLock` in existence so mutable
        // access should be ok.
        return rustDerefPtr<T>(this.ptr.data.get())
    }

    public open fun drop() {
        this.ptr.locked.store(false, SeqCst)
    }

    public companion object
}
