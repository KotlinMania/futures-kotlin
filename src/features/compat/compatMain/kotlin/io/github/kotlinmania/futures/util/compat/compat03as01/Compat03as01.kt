// port-lint: source compat/compat03as01.rs
package io.github.kotlinmania.futures.util.compat.compat03as01

import io.github.kotlinmania.futures.core.task.RawWaker
import io.github.kotlinmania.futures.core.task.RawWakerVTable
import io.github.kotlinmania.futures.task.Task
import io.github.kotlinmania.futures.task.current
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.task.WakerRef
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.mem.TypeLayout
import io.github.kotlinmania.rustlang.core.mem.UnresolvedTypeLayout
import io.github.kotlinmania.rustlang.core.mem.alignUpBytes
import io.github.kotlinmania.rustlang.core.mem.constPtrFromRustCast
import io.github.kotlinmania.rustlang.core.mem.manuallydrop.ManuallyDrop
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.mem.transmuteWithLayouts
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.task.wake.Waker
import io.github.kotlinmania.futures.Async as Async01
import io.github.kotlinmania.futures.Future as Future01
import io.github.kotlinmania.futures.Poll as Poll01
import io.github.kotlinmania.futures.Stream as Stream01
import io.github.kotlinmania.futures.core.future.TryFuture as TryFuture03
import io.github.kotlinmania.futures.core.stream.TryStream as TryStream03
import io.github.kotlinmania.futures.util.task.ArcWake as ArcWake03

// clippy bug, see https://github.com/rust-lang/rust-clippy/issues/13315

/**
 * Converts a futures 0.3 [`TryFuture`](futuresCore.future.TryFuture) or
 * [`TryStream`](futuresCore.stream.TryStream) into a futures 0.1
 * [`Future`](futures01.future.Future) or
 * [`Stream`](futures01.stream.Stream).
 */
public open class Compat<T>(
    public var inner: T,
) {
    public open fun clone(): Compat<T> = Compat(inner)

    /**
     * Get a reference to 0.3 Future, Stream, AsyncRead, or AsyncWrite object
     * contained within.
     */
    public open fun getRef(): T = this.inner

    /**
     * Get a mutable reference to 0.3 Future, Stream, AsyncRead, or AsyncWrite object
     * contained within.
     */
    public open fun getMut(): kotlin.reflect.KMutableProperty0<T> {
        return this::inner
    }

    /**
     * Returns the inner item.
     */
    public open fun intoInner(): T = this.inner

    public companion object {
        public fun <T> typeLayout(typeLayoutT: TypeLayout<T>): TypeLayout<Compat<T>> =
            object : TypeLayout<Compat<T>> {
                override val alignBytes: Long = listOf(1L, typeLayoutT.alignBytes).max()
                override val sizeBytes: Long = alignUpBytes(typeLayoutT.sizeBytes, alignBytes)
                override fun readNative(addr: Long): Compat<T> =
                    Compat(
                        (typeLayoutT).readNative(addr),
                    )
                override fun writeNative(addr: Long, value: Compat<T>) {
                    (typeLayoutT).writeNative(addr, value.inner)
                }
                override fun readBytes(buf: ByteArray, offset: Int): Compat<T> =
                    Compat(
                        (typeLayoutT).readBytes(buf, offset),
                    )
                override fun writeBytes(buf: ByteArray, offset: Int, value: Compat<T>) {
                    (typeLayoutT).writeBytes(buf, offset, value.inner)
                }
            }

        /**
         * Creates a new [Compat].
         *
         * For types which implement appropriate futures `0.3`
         * traits, the result will be a type which implements
         * the corresponding futures 0.1 type.
         */
        public fun <T> new(inner: T): Compat<T> = Compat(inner = inner)
    }
}

internal fun <T, E> poll03To01(x: Poll<Result<T, E>>): Result<Async01<T>, E> {
    return when (val matchVal = when (val tryResult = x) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Async01<T>, E>((tryResult.errValue() as E)); else -> error("Unexpected Result variant: $tryResult") }) {
        is Poll.Ready -> {
            val (t) = matchVal
            ok(Async01.Ready(t))
        }
        Poll.Pending -> ok(Async01.NotReady)
    }
}

public fun <Fut> Compat<Fut>.poll(): Poll01<Ok, Error> where Fut : TryFuture03 = withContext(this, { inner, cx: Context -> poll03To01(inner.tryPoll(cx)) })

public open class Current(
    public var value: Task,
) : ArcWake03 {
    public var field0: Task
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): Current = Current(value)

    public open fun asWaker(): WakerRef {
        fun ptrToCurrent(ptr: ConstPtr): Current = rustDerefPtr<Current>((ConstPtr(ptr.rawAddress, ptr.rawMeta)))
        fun currentToPtr(current: Current): ConstPtr = (constPtrFromRustCast(current)).let { ptrSrc -> ConstPtr(ptrSrc.rawAddress, ptrSrc.rawMeta) }
        fun clone(ptr: ConstPtr): RawWaker {
            // Lazily create the `Arc` only when the waker is actually cloned.
            // Note: remove `reinterpret` when a `Waker` -> `RawWaker` conversion
            // function is landed in `core`.
            return transmuteWithLayouts<Waker, RawWaker>(Waker(ptrToCurrent(ptr).clone()), UnresolvedTypeLayout<Waker>(), UnresolvedTypeLayout<RawWaker>())
        }
        fun drop(arg0: ConstPtr) {}
        fun wake(ptr: ConstPtr) {
            ptrToCurrent(ptr).value.notify()
        }
        val ptr = currentToPtr(this)
        val vtable = RawWakerVTable.new(::clone, ::wake, ::wake, ::drop)
        return WakerRef.newUnowned(ManuallyDrop.new(Waker.fromRaw(RawWaker.new(ptr, vtable))))
    }

    public companion object {
        public fun new(): Current = Current(current())

        public fun wakeByRef(arcSelf: Current) {
            arcSelf.value.notify()
        }
    }
}

internal fun <T, R> withContext(compat: Compat<T>, f: (Pin<T>, Context) -> R): R {
    val current = Current.new()
    val waker = current.asWaker()
    val cx = Context.fromWaker(waker)
    return f(Pin.new(compat.inner), cx)
}
