// port-lint: source noop_waker.rs
package io.github.kotlinmania.futures.task.noopwaker

import io.github.kotlinmania.rustlang.core.mem.constPtrFromRustCast
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.task.wake.RawWaker
import io.github.kotlinmania.rustlang.core.task.wake.RawWakerVTable
import io.github.kotlinmania.rustlang.core.task.wake.Waker

// Utilities for creating zero-cost wakers that don't do anything.

internal fun noopClone(data: ConstPtr): RawWaker = noopRawWaker()

internal fun noop(data: ConstPtr) {}

public val NOOP_WAKER_VTABLE: RawWakerVTable = RawWakerVTable.new(::noopClone, ::noop, ::noop, ::noop)

internal fun noopRawWaker(): RawWaker = RawWaker.new(ConstPtr(0L), NOOP_WAKER_VTABLE)

/**
 * Create a new [Waker] which does
 * nothing when `wake()` is called on it.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.task.noopWaker
 *
 * val waker = noopWaker()
 * waker.wake()
 * ```
 */
public fun noopWaker(): Waker {
    // Note: Since 1.46.0 we can use reinterpret in consts, allowing this function to be const.
    return Waker.fromRaw(noopRawWaker())
}

/**
 * Get a static reference to a [Waker] which
 * does nothing when `wake()` is called on it.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.task.noopWakerRef
 *
 * val waker = noopWakerRef()
 * waker.wakeByRef()
 * ```
 */
public fun noopWakerRef(): Waker {
    open class SyncRawWaker(
        public var value: RawWaker,
    ) {
        public var field0: RawWaker
            get() = value
            set(v) {
                value = v
            }
    }
    val NOOP_WAKER_INSTANCE: SyncRawWaker = SyncRawWaker(noopRawWaker())
    // SAFETY: `Waker` is @repr(transparent) over its `RawWaker`.
    return rustDerefPtr<Waker>(((constPtrFromRustCast(NOOP_WAKER_INSTANCE.value)).let { ptrSrc -> ConstPtr(ptrSrc.rawAddress, ptrSrc.rawMeta) }))
}
