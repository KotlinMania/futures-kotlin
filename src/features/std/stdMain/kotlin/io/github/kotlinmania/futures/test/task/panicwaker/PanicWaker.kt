// port-lint: source task/panic_waker.rs
package io.github.kotlinmania.futures.test.task.panicwaker

import io.github.kotlinmania.futures.core.task.RawWaker
import io.github.kotlinmania.futures.core.task.RawWakerVTable
import io.github.kotlinmania.futures.core.task.Waker
import io.github.kotlinmania.rustlang.core.mem.constPtrFromRustCast
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.std.thread.functions.panicking

internal fun clonePanicWaker(data: ConstPtr): RawWaker = rawPanicWaker()

internal fun noop(data: ConstPtr) {}

internal fun wakePanic(data: ConstPtr) {
    if (!panicking()) {
        error("should not be woken")
    }
}

public val PANIC_WAKER_VTABLE: RawWakerVTable = RawWakerVTable.new(::clonePanicWaker, ::wakePanic, ::wakePanic, ::noop)

internal fun rawPanicWaker(): RawWaker = RawWaker.new(ConstPtr(0L), PANIC_WAKER_VTABLE)

/**
 * Create a new [`Waker`](futuresCore.task.Waker) which will
 * panic when `wake()` is called on it. The [Waker] can be converted
 * into a [Waker] which will behave the same way.
 *
 * # Examples
 *
 * ```kotlin
 * import futurestest.task.panicWaker
 *
 * val waker = panicWaker()
 * waker.wake()
 * // Will panic
 * ```
 */
public fun panicWaker(): Waker {
    // Note: Since 1.46.0 we can use reinterpret in consts, allowing this function to be const.
    return Waker.fromRaw(rawPanicWaker())
}

/**
 * Get a global reference to a
 * [`Waker`](futuresCore.task.Waker) referencing a singleton
 * instance of a [Waker] which panics when woken.
 *
 * # Examples
 *
 * ```kotlin
 * import futurestest.task.panicWakerRef
 *
 * val waker = panicWakerRef()
 * waker.wakeByRef()
 * // Will panic
 * ```
 */
public fun panicWakerRef(): Waker {
    open class SyncRawWaker(
        public var value: RawWaker,
    ) {
        public var field0: RawWaker
            get() = value
            set(v) {
                value = v
            }
    }
    val PANIC_WAKER_INSTANCE: SyncRawWaker = SyncRawWaker(rawPanicWaker())
    // SAFETY: `Waker` is @repr(transparent) over its `RawWaker`.
    return rustDerefPtr<Waker>(((constPtrFromRustCast(PANIC_WAKER_INSTANCE.value)).let { ptrSrc -> ConstPtr(ptrSrc.rawAddress, ptrSrc.rawMeta) }))
}
