// port-lint: source future/future/shared.rs
package io.github.kotlinmania.futures.util.future.future.shared

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.core.task.Waker
import io.github.kotlinmania.futures.util.task.ArcWake
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.rcs.arc.Weak
import io.github.kotlinmania.rustlang.core.cell.UnsafeCell
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.hash.Hasher
import io.github.kotlinmania.rustlang.core.mem.RustMutableReference
import io.github.kotlinmania.rustlang.core.mem.TransparentTypeLayout
import io.github.kotlinmania.rustlang.core.mem.TypeLayout
import io.github.kotlinmania.rustlang.core.mem.UnresolvedTypeLayout
import io.github.kotlinmania.rustlang.core.mem.allocateNativeCell
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.read
import io.github.kotlinmania.rustlang.core.ptr.hash
import io.github.kotlinmania.rustlang.core.ptr.mutptr.asMut
import io.github.kotlinmania.rustlang.core.ptr.mutptr.read
import io.github.kotlinmania.rustlang.core.ptr.mutptr.write
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.Acquire
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.SeqCst
import io.github.kotlinmania.rustlang.core.sync.atomic.asPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.compareExchange
import io.github.kotlinmania.rustlang.core.sync.atomic.intoInner
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex
import io.github.kotlinmania.slab.Slab

/**
 * Future for the [`shared`](FutureExt.shared) method.
 */
public open class Shared<Fut : Future<Output>, Output> internal constructor(
    innerCtorArg: Inner<Fut, Output>?,
    public var wakerKey: Int,
) : FusedFuture, Future<Output>, AutoCloseable {
    public var inner: Inner<Fut, Output>? = innerCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Shared").field("inner", this.inner).field("waker_key", this.wakerKey).finish(); Result.Ok<Unit, Error>(Unit) }

    /**
     * Returns [Some] containing a reference to this [Shared]s output if
     * it has already been computed by a clone or [None] if it hasn't been
     * computed yet or this [Shared] already returned its output from
     * [`poll`](Future.poll).
     */
    public open fun peek(): Output? {
        when (val matchVal = this.inner) {
            null -> {}
            else -> {
                val inner = matchVal
                when (inner.notifier.state.load(SeqCst)) {
                    COMPLETE -> return inner.output()
                    POISONED -> error("inner future panicked during poll")
                    else -> {}
                }
            }
        }
        return null
    }

    /**
     * Creates a new [WeakShared] for this [Shared].
     *
     * Returns [None] if it has already been polled to completion.
     */
    public open fun downgrade(): WeakShared<Fut, Output>? {
        when (val matchVal = this.inner) {
            null -> {}
            else -> {
                val inner = matchVal
                return WeakShared(Arc.downgrade(inner), fieldLayout = UnresolvedTypeLayout<Weak<Inner<Fut, Output>, Global>>())
            }
        }
        return null
    }

    /**
     * Gets the number of strong pointers to this allocation.
     *
     * Returns [None] if it has already been polled to completion.
     *
     * # Safety
     *
     * This method by itself is safe, but using it correctly requires extra care. Another thread
     * can change the strong count at any time, including potentially between calling this method
     * and acting on the result.
     */
    public open fun strongCount(): Int? = this.inner?.let({ arc -> Arc.strongCount(arc) })

    /**
     * Gets the number of weak pointers to this allocation.
     *
     * Returns [None] if it has already been polled to completion.
     *
     * # Safety
     *
     * This method by itself is safe, but using it correctly requires extra care. Another thread
     * can change the weak count at any time, including potentially between calling this method
     * and acting on the result.
     */
    public open fun weakCount(): Int? = this.inner?.let({ arc -> Arc.weakCount(arc) })

    /**
     * Hashes the internal state of this `Shared` in a way that's compatible with `ptrEq`.
     */
    public open fun <H : Hasher> ptrHash(state: H) {
        when (val matchVal = this.inner) {
            null -> {
                state.writeU8(0u.toUByte())
            }
            else -> {
                val arc = matchVal
                state.writeU8(1u.toUByte())
                hash(Arc.asPtr(arc), state)
            }
        }
    }

    /**
     * Returns `true` if the two `Shared`s point to the same future (in a vein similar to
     * `Arc.ptrEq`).
     *
     * Returns `false` if either `Shared` has terminated.
     */
    public open fun ptrEq(rhs: Shared<Fut, Output>): Boolean {
        val lhs1 =
            when (val matchVal = this.inner) {
                null -> { return false }
                else -> {
                    val lhs = matchVal
                    lhs
                }
            }
        val rhs2 =
            when (val matchVal1 = rhs.inner) {
                null -> { return false }
                else -> {
                    val rhs1 = matchVal1
                    rhs1
                }
            }
        return Arc.ptrEq(lhs1, rhs2)
    }

    public open fun isTerminated(): Boolean = this.inner == null

    public open fun poll(cx: Context): Poll<Output> {
        open class Reset(
            public var state: AtomicUsize,
            public var didNotPanic: Boolean,
        ) {
            public open fun drop() {
                if (!this.didNotPanic) {
                    this.state.store(POISONED, SeqCst)
                }
            }
        }
        val thisRef = this
        val inner = (thisRef.inner.also { thisRef.inner = null } ?: error("Shared future polled again after completion"))
        // Fast path for when the wrapped future has already completed
        if (inner.notifier.state.load(Acquire) == COMPLETE) {
            // Safety: We're in the COMPLETE state
            return Poll.Ready(inner.takeOrCloneOutput())
        }
        inner.recordWaker(thisRef.wakerKey, cx)
        when (inner.notifier.state.compareExchange(IDLE, POLLING, SeqCst, SeqCst).unwrapOrElse({ x -> x })) {
            IDLE -> {
                // Lock acquired, fall through
            }
            POLLING -> {
                // Another task is currently polling, at this point we just want
                // to ensure that the waker for this task is registered
                thisRef.inner = inner
                return Poll.Pending
            }
            COMPLETE -> {
                // Safety: We're in the COMPLETE state
                return Poll.Ready(inner.takeOrCloneOutput())
            }
            POISONED -> error("inner future panicked during poll")
            else -> error("unreachable")
        }
        val waker = wakerRef(inner.notifier)
        val cx1 = Context.fromWaker(waker)
        val reset = Reset(state = inner.notifier.state, didNotPanic = false)
        val output1 = run {
            val future =
                when (val matchVal = inner.futureOrOutput.get()) {
                    is FutureOrOutput.Future<Output> -> {
                        val (fut) = matchVal as FutureOrOutput.Future<Output>
                        Pin.newUnchecked(fut)
                    }
                    else -> error("unreachable")
                }
            val pollResult = future.poll(cx1)
            reset.didNotPanic = true
            when (pollResult) {
                Poll.Pending -> {
                    if (inner.notifier.state.compareExchange(POLLING, IDLE, SeqCst, SeqCst).isOk()) {
                        // Success
                        drop(reset)
                        thisRef.inner = inner
                        return Poll.Pending
                    } else {
                        error("unreachable")
                    }
                }
                is Poll.Ready -> {
                    val (output) = pollResult
                    output
                }
            }
        }
        run {
            inner.futureOrOutput.get() = FutureOrOutput.Output(output1)
        }
        inner.notifier.state.store(COMPLETE, SeqCst)
        // Wake all tasks and drop the slab
        val wakersGuard = inner.notifier.wakers.lock().unwrap()
        val wakers = wakersGuard.take()!!
        for (waker1 in wakers.drain().flatten()) {
            waker1.wake()
        }
        drop(reset)
        // Make borrow checker happy
        drop(wakersGuard)
        // Safety: We're in the COMPLETE state
        return Poll.Ready(inner.takeOrCloneOutput())
    }

    public open fun clone(): Shared<Fut, Output> = Shared(inner = this.inner, wakerKey = NULL_WAKER_KEY)

    public open fun drop() {
        if (this.wakerKey != NULL_WAKER_KEY) {
            when (val matchVal = this.inner) {
                null -> {}
                else -> {
                    val inner = matchVal
                    when (val matchVal1 = inner.notifier.wakers.lock()) {
                        is Result.Ok -> {
                            val wakers = matchVal1.okValue()
                            when (val matchVal2 = wakers.asMut()) {
                                null -> {}
                                else -> {
                                    val wakers1 = matchVal2
                                    wakers1.remove(this.wakerKey)
                                }
                            }
                        }
                        else -> {}
                    }
                }
            }
        }
    }

    public companion object {
        public operator fun <Fut : Future<Output>, Output> invoke(
            inner: Inner<Fut, Output>?,
            wakerKey: Int,
        ): Shared<Fut, Output> = Shared<Fut, Output>(
            innerCtorArg = inner,
            wakerKey = wakerKey,
        )

        public fun <Output, Fut : Future<Output>> new(future: Fut): Shared<Fut, Output> {
            val inner = Inner(futureOrOutput = UnsafeCell.new(FutureOrOutput.Future(future)), notifier = Notifier(state = AtomicUsize.new(IDLE), wakers = Mutex.new(Slab.new())))
            return Shared(inner = inner, wakerKey = NULL_WAKER_KEY)
        }
    }
}

public open class Inner<Fut : Future<Output>, Output> internal constructor(
    futureOrOutputCtorArg: UnsafeCell<FutureOrOutput<Fut, Output>>,
    public var notifier: Notifier,
) {
    public var futureOrOutput: UnsafeCell<FutureOrOutput<Fut, Output>> = futureOrOutputCtorArg
        internal set

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Inner").finish(); Result.Ok<Unit, Error>(Unit) }

    /**
     * Safety: callers must first ensure that `self.inner.state`
     * is `COMPLETE`
     */
    public open fun output(): Output =
        when (val matchVal = rustDerefPtr<FutureOrOutput<Fut, Output>>(this.futureOrOutput.get())) {
            is FutureOrOutput.Output -> {
                val (item) = matchVal
                item
            }
            is FutureOrOutput.Future<Output> -> error("unreachable")
        }

    /**
     * Registers the current task to receive a wakeup when we are awoken.
     */
    public open fun recordWaker(wakerKey: RustMutableReference<Int>, cx: Context) {
        val wakerKey1 = wakerKey
        val wakersGuard = this.notifier.wakers.lock()
        var wakers1 =
            when (val matchVal = wakersGuard.asMut()) {
                null -> { return }
                else -> {
                    val wakers = matchVal
                    wakers
                }
            }
        val newWaker = cx.waker()
        if ((wakerKey1).read() == NULL_WAKER_KEY) {
            (wakerKey1).write(wakers1.insert(newWaker.clone()))
        } else {
            run {
                val matchVal1 = wakers1[(wakerKey1).read()]
                when {
                    matchVal1 != null && newWaker.willWake(matchVal1) -> {}
                    // Could use cloneFrom here, but Waker doesn't specialize it.
                    else -> {
                        var slot = matchVal1
                        slot = newWaker.clone()
                    }
                }
            }
        }
        check((wakerKey1).read() != NULL_WAKER_KEY)
    }

    /**
     * Safety: callers must first ensure that `inner.state`
     * is `COMPLETE`
     */
    public open fun takeOrCloneOutput(): Output =
        run {
            val matchVal = Arc.tryUnwrap(this)
            when (matchVal) { is Result.Ok -> {
                val inner = matchVal.okValue()
                when (val matchVal1 = inner.futureOrOutput.intoInner()) {
                    is FutureOrOutput.Output -> {
                        val (item) = matchVal1
                        item
                    }
                    is FutureOrOutput.Future<Output> -> error("unreachable")
                }
            }; is Result.Err -> {
                val inner1 = matchVal.errValue()
                inner1.output().clone()
            } }
        }

    public companion object {
        public operator fun <Fut : Future<Output>, Output> invoke(
            futureOrOutput: UnsafeCell<FutureOrOutput<Fut, Output>>,
            notifier: Notifier,
        ): Inner<Fut, Output> = Inner<Fut, Output>(
            futureOrOutputCtorArg = futureOrOutput,
            notifier = notifier,
        )
    }
}

public open class Notifier internal constructor(
    public var state: AtomicUsize,
    wakersCtorArg: Mutex<Slab<Waker?>?>,
) : ArcWake {
    public var wakers: Mutex<Slab<Waker?>?> = wakersCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            state: AtomicUsize,
            wakers: Mutex<Slab<Waker?>?>,
        ): Notifier = Notifier(
            state = state,
            wakersCtorArg = wakers,
        )

        public fun wakeByRef(arcSelf: Notifier) {
            val wakers = arcSelf.wakers.lock().deref()
            when (val matchVal = wakers.asMut()) {
                null -> {}
                else -> {
                    val wakers1 = matchVal
                    for ((key, optWaker) in wakers1) {
                        when (val matchVal1 = optWaker.take()) {
                            null -> {}
                            else -> {
                                val waker = matchVal1
                                waker.wake()
                            }
                        }
                    }
                }
            }
        }
    }
}

/**
 * A weak reference to a [Shared] that can be upgraded much like an `Arc`.
 */
public open class WeakShared<Fut : Future<Output>, Output> internal constructor(
    public val fieldStorage: MutPtr,
    public val fieldLayout: TypeLayout<Weak<Inner<Fut, Output>, Global>> = UnresolvedTypeLayout(),
) {
    public var field0: Weak<Inner<Fut, Output>, Global>
        get() = value
        set(v) {
            value = v
        }

    public var value: Weak<Inner<Fut, Output>, Global>
        get() = fieldLayout.readNative(fieldStorage.rawAddress)
        internal set(value) { fieldLayout.writeNative(fieldStorage.rawAddress, value) }

    internal constructor(value: Weak<Inner<Fut, Output>, Global>, fieldLayout: TypeLayout<Weak<Inner<Fut, Output>, Global>> = UnresolvedTypeLayout()) : this(allocateNativeCell(value, fieldLayout), fieldLayout)

    public fun pointerLayout(): TypeLayout<WeakShared<Fut, Output>> = TransparentTypeLayout(fieldLayout, { ptr, layout -> WeakShared<Fut, Output>(ptr, layout) }, { it.value })

    public open fun clone(): WeakShared<Fut, Output> = WeakShared(this.value.clone(), fieldLayout = this.fieldLayout)

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "WeakShared").finish(); Result.Ok<Unit, Error>(Unit) }

    /**
     * Attempts to upgrade this [WeakShared] into a [Shared].
     *
     * Returns [None] if all clones of the [Shared] have been dropped or polled
     * to completion.
     */
    public open fun upgrade(): Shared<Fut, Output>? {
        return Shared(inner = (this.value.upgrade() ?: return null), wakerKey = NULL_WAKER_KEY)
    }

    public companion object {
        public operator fun <Fut : Future<Output>, Output> invoke(value: Weak<Inner<Fut, Output>, Global>, fieldLayout: TypeLayout<Weak<Inner<Fut, Output>, Global>> = UnresolvedTypeLayout()): WeakShared<Fut, Output> = WeakShared<Fut, Output>(value, fieldLayout)

        public fun <Fut : Future<Output>, Output> fromFieldStorage(fieldStorage: MutPtr, fieldLayout: TypeLayout<Weak<Inner<Fut, Output>, Global>> = UnresolvedTypeLayout()): WeakShared<Fut, Output> = WeakShared<Fut, Output>(fieldStorage, fieldLayout)
    }
}

public sealed class FutureOrOutput<Fut : io.github.kotlinmania.futures.core.future.Future<Any?>, Output> {
    public data class Future<Fut : io.github.kotlinmania.futures.core.future.Future<Any?>, Output>(public var value: Fut) : FutureOrOutput<Fut, Output>()
    public data class Output<Fut : io.github.kotlinmania.futures.core.future.Future<Any?>, Output>(public var value: Output) : FutureOrOutput<Fut, Output>()
}

public val IDLE: Int = 0

public val POLLING: Int = 1

public val COMPLETE: Int = 2

public val POISONED: Int = 3

public val NULL_WAKER_KEY: Int = Int.MAX_VALUE
