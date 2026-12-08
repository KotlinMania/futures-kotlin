// port-lint: source waker_ref.rs
package io.github.kotlinmania.futures.task.wakerref

import io.github.kotlinmania.futures.task.arcwake.ArcWake
import io.github.kotlinmania.futures.task.waker.wakerVtable
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.UnresolvedTypeLayout
import io.github.kotlinmania.rustlang.core.mem.manuallydrop.ManuallyDrop
import io.github.kotlinmania.rustlang.core.ptr.constptr.cast
import io.github.kotlinmania.rustlang.core.ptr.nonnull.NonNull
import io.github.kotlinmania.rustlang.core.ptr.read
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.task.wake.RawWaker
import io.github.kotlinmania.rustlang.core.task.wake.Waker

/**
 * A [Waker] that is only valid for a given scope.
 *
 * Note: this type implements [`Deref.Target.Waker`](std.ops.Deref),
 * so it can be used to get a `Waker`.
 */
public open class WakerRef internal constructor(
    wakerCtorArg: ManuallyDrop<Waker>,
    markerCtorArg: PhantomData<Unit>,
) {
    public var waker: ManuallyDrop<Waker> = wakerCtorArg
        internal set

    public var marker: PhantomData<Unit> = markerCtorArg
        internal set

    public open fun deref(): Waker = this.waker.deref()

    public companion object {
        public operator fun invoke(
            waker: ManuallyDrop<Waker>,
            marker: PhantomData<Unit>,
        ): WakerRef = WakerRef(
            wakerCtorArg = waker,
            markerCtorArg = marker,
        )

        /**
         * Create a new [WakerRef] from a [Waker] reference.
         */
        public fun new(waker: Waker): WakerRef {
            // copy the underlying (raw) waker without calling a clone,
            // as we won't call Waker.drop either.
            val waker1 = ManuallyDrop.new(read<Waker>(NonNull.from(waker).asPtr().asConstPtr(), typeLayoutT = UnresolvedTypeLayout<Waker>()))
            return WakerRef(waker = waker1, marker = PhantomData())
        }

        /**
         * Create a new [WakerRef] from a [Waker] that must not be dropped.
         *
         * Note: this if for rare cases where the caller created a [Waker] in
         * an unchecked way (that will be valid only for a scope to be determined
         * by the caller), and the [Waker] doesn't need to or must not be
         * destroyed.
         */
        public fun newUnowned(waker: ManuallyDrop<Waker>): WakerRef = WakerRef(waker = waker, marker = PhantomData())
    }
}

/**
 * Creates a reference to a [Waker] from a reference to `Arc<implementation ArcWake>`.
 *
 * The resulting [Waker] will call
 * [`ArcWake.wake`](ArcWake.wake) if awoken.
 */
public fun <W> wakerRef(wake: W): WakerRef where W : ArcWake<W> {
    // simply copy the pointer instead of using Arc.intoRaw,
    // as we don't actually keep a refcount by using ManuallyDrop.<
    val ptr = Arc.asPtr(wake).cast()
    val waker = ManuallyDrop.new(Waker.fromRaw(RawWaker.new(ptr, wakerVtable<W>())))
    return WakerRef.newUnowned(waker)
}
