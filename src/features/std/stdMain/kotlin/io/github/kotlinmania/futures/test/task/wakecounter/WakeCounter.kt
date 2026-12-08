// port-lint: source task/wake_counter.rs
package io.github.kotlinmania.futures.test.task.wakecounter

import io.github.kotlinmania.futures.core.task.Waker
import io.github.kotlinmania.futures.util.task
import io.github.kotlinmania.futures.util.task.ArcWake
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchAdd
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new

/**
 * Number of times the waker was awoken.
 *
 * See [newCountWaker] for usage.
 */
public open class AwokenCount(
    public var inner: WakerInner,
) {
    /**
     * Get the current count.
     */
    public open fun get(): Int = this.inner.count.load(Ordering.SeqCst)

    public open fun eq(other: Int): Boolean = this.get() == other

    public companion object
}

public open class WakerInner(
    public var count: AtomicUsize,
) : ArcWake {
    public companion object {
        public fun wakeByRef(arcSelf: WakerInner) {
            arcSelf.count.fetchAdd(1, Ordering.SeqCst)
        }
    }
}

/**
 * Create a new [Waker] that counts the number of times it's awoken.
 *
 * [Waker]: futuresCore.task.Waker
 *
 * # Examples
 *
 * ```kotlin
 * import futurestest.task.newCountWaker
 *
 * val (waker, count) = newCountWaker()
 * check(count == 0)
 * waker.wakeByRef()
 * waker.wake()
 * check(count == 2)
 * ```
 */
public fun newCountWaker(): Pair<Waker, AwokenCount> {
    val inner = WakerInner(count = AtomicUsize.new(0))
    return Pair(io.github.kotlinmania.futures.util.task.Waker(inner.clone()), AwokenCount(inner = inner))
}
