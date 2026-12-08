// port-lint: source waker.rs
package io.github.kotlinmania.futures.task.waker

import io.github.kotlinmania.futures.task.arcwake.ArcWake
import io.github.kotlinmania.rustlang.alloc.rcs.arc.fromRaw
import io.github.kotlinmania.rustlang.alloc.rcs.arc.intoRaw
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.manuallydrop.ManuallyDrop
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.cast
import io.github.kotlinmania.rustlang.core.task.wake.RawWaker
import io.github.kotlinmania.rustlang.core.task.wake.RawWakerVTable
import io.github.kotlinmania.rustlang.core.task.wake.Waker

public fun <W : ArcWake<W>> wakerVtable(): RawWakerVTable = RawWakerVTable.new({ arg0: ConstPtr -> cloneArcRaw<W>(arg0) }, { arg0: ConstPtr -> wakeArcRaw<W>(arg0) }, { arg0: ConstPtr -> wakeByRefArcRaw<W>(arg0) }, { arg0: ConstPtr -> dropArcRaw<W>(arg0) })

/**
 * Creates a [Waker] from an `Arc<implementation ArcWake>`.
 *
 * The returned [Waker] will call
 * [`ArcWake.wake`](ArcWake.wake) if awoken.
 */
public fun <W> waker(wake: W): Waker where W : ArcWake<W> {
    val ptr = Arc.intoRaw(wake).cast()
    return Waker.fromRaw(RawWaker.new(ptr, wakerVtable<W>()))
}

// Note: panics on Arc.clone / refcount changes could wreak havoc on the
// code here. We should guard against this by aborting.
// The clone here isn't actually redundant.
internal fun <T : ArcWake<T>> increaseRefcount(data: ConstPtr) {
    // Retain Arc, but don't touch refcount by wrapping in ManuallyDrop
    val arc = ManuallyDrop.new(Arc.fromRaw(data.cast()))
    // Now increase refcount, but don't drop new refcount either
    run<ManuallyDrop> { arc.clone() }
}

// used by `wakerRef`
internal fun <T : ArcWake<T>> cloneArcRaw(data: ConstPtr): RawWaker {
    increaseRefcount<T>(data)
    return RawWaker.new(data, wakerVtable<T>())
}

internal fun <T : ArcWake<T>> wakeArcRaw(data: ConstPtr) {
    val arc: T = Arc.fromRaw(data.cast())
    arc.wake()
}

// used by `wakerRef`
internal fun <T : ArcWake<T>> wakeByRefArcRaw(data: ConstPtr) {
    // Retain Arc, but don't touch refcount by wrapping in ManuallyDrop
    val arc = ManuallyDrop.new(Arc.fromRaw(data.cast()))
    ArcWake.wakeByRef(arc)
}

internal fun <T : ArcWake<T>> dropArcRaw(data: ConstPtr) {
    drop(Arc.fromRaw(data.cast()))
}
