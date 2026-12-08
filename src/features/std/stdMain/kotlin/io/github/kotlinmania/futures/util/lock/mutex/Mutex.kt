// port-lint: source lock/mutex.rs
package io.github.kotlinmania.futures.util.lock.mutex

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.core.task.Waker
import io.github.kotlinmania.rustlang.core.cell.UnsafeCell
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.forget
import io.github.kotlinmania.rustlang.core.mem.replace
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.asRef
import io.github.kotlinmania.rustlang.core.ptr.constptr.len
import io.github.kotlinmania.rustlang.core.ptr.mutptr.asRef
import io.github.kotlinmania.rustlang.core.ptr.mutptr.len
import io.github.kotlinmania.rustlang.core.ptr.nonnull.NonNull
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.asPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchAnd
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchOr
import io.github.kotlinmania.rustlang.core.sync.atomic.getMut
import io.github.kotlinmania.rustlang.core.sync.atomic.intoInner
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.slab.Slab
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex as StdMutex

/**
 * A futures-aware mutex.
 *
 * # Fairness
 *
 * This mutex provides no fairness guarantees. Tasks may not acquire the mutex
 * in the order that they requested the lock, and it's possible for a single task
 * which repeatedly takes the lock to starve other tasks, which may be left waiting
 * indefinitely.
 */
public open class Mutex<T> internal constructor(
    public var state: AtomicUsize,
    waitersCtorArg: StdMutex<Slab<Waiter>>,
    public var value: UnsafeCell<T>,
) {
    public var waiters: StdMutex<Slab<Waiter>> = waitersCtorArg
        internal set

    public open fun fmt(f: StringBuilder): Result<Unit, Error> {
        val state = this.state.load(Ordering.SeqCst)
        return run { DebugStruct(f, "Mutex").field("is_locked", ((state and IS_LOCKED) != 0)).field("has_waiters", ((state and HAS_WAITERS) != 0)).finish(); Result.Ok<Unit, Error>(Unit) }
    }

    /**
     * Consumes this mutex, returning the underlying data.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.lock.Mutex
     *
     * val mutex = Mutex.new(0)
     * check(mutex.intoInner() == 0)
     * ```
     */
    public open fun intoInner(): T = this.value.intoInner()

    /**
     * Attempt to acquire the lock immediately.
     *
     * If the lock is currently held, this will return `None`.
     */
    public open fun tryLock(): MutexGuard<T>? {
        val oldState = this.state.fetchOr(IS_LOCKED, Ordering.Acquire)
        return if ((oldState and IS_LOCKED) == 0) {
            MutexGuard(mutex = this)
        } else {
            null
        }
    }

    /**
     * Attempt to acquire the lock immediately.
     *
     * If the lock is currently held, this will return `None`.
     */
    public open fun tryLockOwned(): OwnedMutexGuard<T>? {
        val oldState = this.state.fetchOr(IS_LOCKED, Ordering.Acquire)
        return if ((oldState and IS_LOCKED) == 0) {
            OwnedMutexGuard(mutex = this.clone())
        } else {
            null
        }
    }

    /**
     * Acquire the lock asynchronously.
     *
     * This method returns a future that will resolve once the lock has been
     * successfully acquired.
     */
    public open fun lock(): MutexLockFuture<T> = MutexLockFuture(mutex = this, waitKey = WAIT_KEY_NONE)

    /**
     * Acquire the lock asynchronously.
     *
     * This method returns a future that will resolve once the lock has been
     * successfully acquired.
     */
    public open fun lockOwned(): OwnedMutexLockFuture<T> = OwnedMutexLockFuture(mutex = this, waitKey = WAIT_KEY_NONE)

    /**
     * Returns a mutable reference to the underlying data.
     *
     * Since this call borrows the `Mutex` mutably, no actual locking needs to
     * take place -- the mutable borrow statically guarantees no locks exist.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.lock.Mutex
     *
     * var mutex = Mutex.new(0)
     * mutex.getMut() = 10
     * check(mutex.lock() == 10)
     * ```
     */
    public open fun getMut(): T {
        // We know statically that there are no other references to `self`, so
        // there's no need to lock the inner mutex.
        return rustDerefPtr<T>(this.value.get())
    }

    public open fun removeWaker(waitKey: Int, wakeAnother: Boolean) {
        if (waitKey != WAIT_KEY_NONE) {
            val waiters = this.waiters.lock().unwrap()
            when (waiters.remove(waitKey)) {
                is Waiter.Waiting -> {}
                Waiter.Woken -> {
                    // We were awoken, but then dropped before we could
                    // wake up to acquire the lock. Wake up another
                    // waiter.
                    if (wakeAnother) {
                        when (val matchVal1 = waiters.iterMut().next()) {
                            null -> {}
                            else -> {
                                val waiter = matchVal1.second
                                waiter.wake()
                            }
                        }
                    }
                }
            }
            if (waiters.isEmpty()) {
                this.state.fetchAnd(HAS_WAITERS.inv(), Ordering.Relaxed)
                // released by mutex unlock
            }
        }
    }

    // Unlocks the mutex. Called by MutexGuard and MappedMutexGuard when they are
    // dropped.
    public open fun unlock() {
        val oldState = this.state.fetchAnd(IS_LOCKED.inv(), Ordering.AcqRel)
        if ((oldState and HAS_WAITERS) != 0) {
            val waiters = this.waiters.lock().unwrap()
            when (val matchVal = waiters.iterMut().next()) {
                null -> {}
                else -> {
                    val waiter = matchVal.second
                    waiter.wake()
                }
            }
        }
    }

    // Mutexes can be moved freely between threads and acquired on any thread so long
    // as the inner value can be safely sent between threads.

    public companion object {
        public operator fun <T> invoke(
            state: AtomicUsize,
            waiters: StdMutex<Slab<Waiter>>,
            value: UnsafeCell<T>,
        ): Mutex<T> = Mutex<T>(
            state = state,
            waitersCtorArg = waiters,
            value = value,
        )

        public fun <T> from(t: T): Mutex<T> = Mutex.new(t)

        public fun <T> default(defaultTFn: () -> T): Mutex<T> = Mutex.new(defaultTFn())

        /**
         * Creates a new futures-aware mutex.
         */
        public fun <T> new(t: T): Mutex<T> = Mutex(state = AtomicUsize.new(0), waiters = StdMutex.new(Slab.new()), value = UnsafeCell.new(t))
    }
}

public sealed class Waiter {
    public data class Waiting(public var value: Waker) : Waiter()
    public data object Woken : Waiter()

    public open fun register(waker: Waker) {
        var selfMut = this
        when {
            selfMut is Waiter.Waiting && waker.willWake(selfMut.value) -> {}
            else -> selfMut = Waiter.Waiting(waker.clone())
        }
    }

    public open fun wake() {
        when (val matchVal = replace(this, Waiter.Woken)) {
            is Waiter.Waiting -> {
                val (waker) = matchVal
                waker.wake()
            }
            Waiter.Woken -> {}
        }
    }
}

public val IS_LOCKED: Int = 1 shl 0

public val HAS_WAITERS: Int = 1 shl 1

// Sentinel for when no slot in the `Slab` has been dedicated to this object.
public val WAIT_KEY_NONE: Int = Int.MAX_VALUE

/**
 * A future which resolves when the target mutex has been successfully acquired, owned version.
 */
public open class OwnedMutexLockFuture<T>(
    // `None` indicates that the mutex was successfully acquired.
    public var mutex: Mutex<T>?,
    public var waitKey: Int,
) : FusedFuture, Future<OwnedMutexGuard<T>>, AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
DebugStruct(f, "OwnedMutexLockFuture").field("was_acquired", this.mutex == null).field("mutex", this.mutex).field("wait_key", (if (this.waitKey == WAIT_KEY_NONE) {
            null
        } else {
            this.waitKey
        })).finish()
Result.Ok<Unit, Error>(Unit)
}

    public open fun isTerminated(): Boolean = this.mutex == null

    public open fun poll(cx: Context): Poll<OwnedMutexGuard<T>> {
        val thisRef = this.getMut()
        val mutex = thisRef.mutex.asRef().expect("polled OwnedMutexLockFuture after completion")
        when (val matchVal = mutex.tryLockOwned()) {
            null -> {}
            else -> {
                val lock = matchVal
                mutex.removeWaker(thisRef.waitKey, false)
                thisRef.mutex = null
                return Poll.Ready(lock)
            }
        }
        run {
            val waiters = mutex.waiters.lock().unwrap()
            if (thisRef.waitKey == WAIT_KEY_NONE) {
                thisRef.waitKey = waiters.insert(Waiter.Waiting(cx.waker().clone()))
                if (waiters.len() == 1) {
                    mutex.state.fetchOr(HAS_WAITERS, Ordering.Relaxed)
                    // released by mutex unlock
                }
            } else {
                waiters[thisRef.waitKey].register(cx.waker())
            }
        }
        // Ensure that we haven't raced `MutexGuard.drop`s unlock path by
        // attempting to acquire the lock again.
        when (val matchVal1 = mutex.tryLockOwned()) {
            null -> {}
            else -> {
                val lock1 = matchVal1
                mutex.removeWaker(thisRef.waitKey, false)
                thisRef.mutex = null
                return Poll.Ready(lock1)
            }
        }
        return Poll.Pending()
    }

    public open fun drop() {
        when (val matchVal = this.mutex) {
            null -> {}
            else -> {
                val mutex = matchVal
                // This future was dropped before it acquired the mutex.
                //
                // Remove ourselves from the map, waking up another waiter if we
                // had been awoken to acquire the lock.
                mutex.removeWaker(this.waitKey, true)
            }
        }
    }

    // It's safe to switch which thread the acquire is being attempted on so long as
    // `T` can be accessed on that thread.

    // doesn't have any interesting `self` methods (only Debug)

    public companion object
}

/**
 * An RAII guard returned by the `lockOwned` and `tryLockOwned` methods.
 * When this structure is dropped (falls out of scope), the lock will be
 * unlocked.
 */
public open class OwnedMutexGuard<T>(
    public var mutex: Mutex<T>,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "OwnedMutexGuard").field("value", this.deref()).field("mutex", this.mutex).finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun drop() {
        this.mutex.unlock()
    }

    public open fun deref(): T = rustDerefPtr<T>(this.mutex.value.get())

    public open fun derefMut(): T = rustDerefPtr<T>(this.mutex.value.get())

    public companion object
}

/**
 * A future which resolves when the target mutex has been successfully acquired.
 */
public open class MutexLockFuture<T>(
    // `None` indicates that the mutex was successfully acquired.
    public var mutex: Mutex<T>?,
    public var waitKey: Int,
) : FusedFuture, Future<MutexGuard<T>>, AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
DebugStruct(f, "MutexLockFuture").field("was_acquired", this.mutex == null).field("mutex", this.mutex).field("wait_key", (if (this.waitKey == WAIT_KEY_NONE) {
            null
        } else {
            this.waitKey
        })).finish()
Result.Ok<Unit, Error>(Unit)
}

    public open fun isTerminated(): Boolean = this.mutex == null

    public open fun poll(cx: Context): Poll<MutexGuard<T>> {
        val mutex = (this.mutex ?: error("polled MutexLockFuture after completion"))
        when (val matchVal = mutex.tryLock()) {
            null -> {}
            else -> {
                val lock = matchVal
                mutex.removeWaker(this.waitKey, false)
                this.mutex = null
                return Poll.Ready(lock)
            }
        }
        run {
            val waiters = mutex.waiters.lock().unwrap()
            if (this.waitKey == WAIT_KEY_NONE) {
                this.waitKey = waiters.insert(Waiter.Waiting(cx.waker().clone()))
                if (waiters.len() == 1) {
                    mutex.state.fetchOr(HAS_WAITERS, Ordering.Relaxed)
                    // released by mutex unlock
                }
            } else {
                waiters[this.waitKey].register(cx.waker())
            }
        }
        // Ensure that we haven't raced `MutexGuard.drop`s unlock path by
        // attempting to acquire the lock again.
        when (val matchVal1 = mutex.tryLock()) {
            null -> {}
            else -> {
                val lock1 = matchVal1
                mutex.removeWaker(this.waitKey, false)
                this.mutex = null
                return Poll.Ready(lock1)
            }
        }
        return Poll.Pending()
    }

    public open fun drop() {
        when (val matchVal = this.mutex) {
            null -> {}
            else -> {
                val mutex = matchVal
                // This future was dropped before it acquired the mutex.
                //
                // Remove ourselves from the map, waking up another waiter if we
                // had been awoken to acquire the lock.
                mutex.removeWaker(this.waitKey, true)
            }
        }
    }

    // It's safe to switch which thread the acquire is being attempted on so long as
    // `T` can be accessed on that thread.

    // doesn't have any interesting `self` methods (only Debug)

    public companion object
}

/**
 * An RAII guard returned by the `lock` and `tryLock` methods.
 * When this structure is dropped (falls out of scope), the lock will be
 * unlocked.
 */
public open class MutexGuard<T>(
    public var mutex: Mutex<T>,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "MutexGuard").field("value", this.deref()).field("mutex", this.mutex).finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun drop() {
        this.mutex.unlock()
    }

    public open fun deref(): T = rustDerefPtr<T>(this.mutex.value.get())

    public open fun derefMut(): T = rustDerefPtr<T>(this.mutex.value.get())

    // Safe to send since we don't track any thread-specific details-- the inner
    // lock is essentially spinlock-equivalent (attempt to flip an atomic bool)

    public companion object {
        /**
         * Returns a locked view over a portion of the locked data.
         *
         * # Example
         *
         * ```kotlin
         * import futures.lock.Mutex
         * import futures.lock.MutexGuard
         * import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
         *
         * val data = Mutex.new(RustAllocString.from("value"))
         * run {
         *     val lockedStr = MutexGuard.map(data.lock(), { opt -> opt.asMut().unwrap() })
         *     check(lockedStr == "value")
         * }
         * ```
         */
        public fun <T, U> map(thisRef: MutexGuard<T>, f: (T) -> U): MappedMutexGuard<T, U> {
            val mutex = thisRef.mutex
            val value = f(rustDerefPtr<T>(thisRef.mutex.value.get()))
            // Don't run the `drop` method for MutexGuard. The ownership of the underlying
            // locked state is being moved to the returned MappedMutexGuard.
            forget(thisRef)
            return MappedMutexGuard<T, U>(mutex = mutex, value = NonNull.from(value).asPtr(), marker = PhantomData())
        }
    }
}

/**
 * An RAII guard returned by the `MutexGuard.map` and `MappedMutexGuard.map` methods.
 * When this structure is dropped (falls out of scope), the lock will be unlocked.
 */
public open class MappedMutexGuard<T, U>(
    public var mutex: Mutex<T>,
    public var value: MutPtr,
    public var marker: PhantomData<U>,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "MappedMutexGuard").field("value", this.deref()).field("mutex", this.mutex).finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun drop() {
        this.mutex.unlock()
    }

    public open fun deref(): U = rustDerefPtr<U>(this.value)

    public open fun derefMut(): U = rustDerefPtr<U>(this.value)

    public companion object {
        /**
         * Returns a locked view over a portion of the locked data.
         *
         * # Example
         *
         * ```kotlin
         * import futures.lock.MappedMutexGuard
         * import futures.lock.Mutex
         * import futures.lock.MutexGuard
         * import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
         *
         * val data = Mutex.new(RustAllocString.from("value"))
         * run {
         *     val lockedStr = MutexGuard.map(data.lock(), { opt -> opt.asMut().unwrap() })
         *     val lockedChar = MappedMutexGuard.map(lockedStr, { s -> s.getMut(0 until 1)!! })
         *     check(lockedChar == "v")
         * }
         * ```
         */
        public fun <T, U, V> map(thisRef: MappedMutexGuard<T, U>, f: (U) -> V): MappedMutexGuard<T, V> {
            val mutex = thisRef.mutex
            val value = f(rustDerefPtr<U>(thisRef.value))
            // Don't run the `drop` method for MappedMutexGuard. The ownership of the underlying
            // locked state is being moved to the returned MappedMutexGuard.
            forget(thisRef)
            return MappedMutexGuard<T, V>(mutex = mutex, value = NonNull.from(value).asPtr(), marker = PhantomData())
        }
    }
}
