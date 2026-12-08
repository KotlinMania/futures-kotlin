// port-lint: source compat/compat01as03.rs
package io.github.kotlinmania.futures.util.compat.compat01as03

import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.core.task.Waker
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.rustlang.alloc.boxed.Box
import io.github.kotlinmania.rustlang.alloc.boxed.fromRaw
import io.github.kotlinmania.rustlang.alloc.boxed.intoRaw
import io.github.kotlinmania.rustlang.alloc.boxed.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.nonnull.NonNull
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.futures.Async as Async01
import io.github.kotlinmania.futures.Future as Future01
import io.github.kotlinmania.futures.Stream as Stream01
import io.github.kotlinmania.futures.core.future.Future as Future03
import io.github.kotlinmania.futures.core.stream.Stream as Stream03
import io.github.kotlinmania.futures.executor.Notify as Notify01
import io.github.kotlinmania.futures.executor.NotifyHandle as NotifyHandle01
import io.github.kotlinmania.futures.executor.Spawn as Spawn01
import io.github.kotlinmania.futures.executor.UnsafeNotify as UnsafeNotify01
import io.github.kotlinmania.futures.executor.spawn as spawn01

public typealias Output<Fut> = Result<Fut.Item, Fut.Error>

/**
 * Converts a futures 0.1 Future, Stream, AsyncRead, or AsyncWrite
 * object to a futures 0.3-compatible version,
 */
public open class Compat01As03<T>(
    public var inner: Spawn01<T>,
) {
    public open fun <R> inNotify(cx: Context, f: (T) -> R): R {
        val notify = WakerToHandle(cx.waker())
        return this.inner.pollFnNotify(notify, 0, f)
    }

    /**
     * Get a reference to 0.1 Future, Stream, AsyncRead, or AsyncWrite object contained within.
     */
    public open fun getRef(): T = this.inner.getRef()

    /**
     * Get a mutable reference to 0.1 Future, Stream, AsyncRead or AsyncWrite object contained
     * within.
     */
    public open fun getMut(): T = this.inner.getMut()

    /**
     * Consume this wrapper to return the underlying 0.1 Future, Stream, AsyncRead, or
     * AsyncWrite object.
     */
    public open fun intoInner(): T = this.inner.intoInner()

    public companion object {
        /**
         * Wraps a futures 0.1 Future, Stream, AsyncRead, or AsyncWrite
         * object in a futures 0.3-compatible wrapper.
         */
        public fun <T> new(obj: T): Compat01As03<T> = Compat01As03(inner = spawn01(obj))
    }
}

/**
 * Extension trait for futures 0.1 [`Future`](futures01.future.Future)
 */
public interface Future01CompatExt<T> : Future01 {
    /**
     * Converts a futures 0.1
     * [`Future.Item.T.Error.E`](futures01.future.Future)
     * into a futures 0.3
     * [`Future.Output.Result.T.E`](futuresCore.future.Future).
     *
     * ```kotlin
     * import futures01.future.ok
     * import futuresutil.compat.Future01CompatExt
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = ok<UInt, Unit>(1)
     * check((future.compat()).rustEquals(Result.Ok(1)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun compat(): Compat01As03<T> = Compat01As03.new((this as T))
}

/**
 * Converts a futures 0.1
 * [`Future.Item.T.Error.E`](futures01.future.Future)
 * into a futures 0.3
 * [`Future.Output.Result.T.E`](futuresCore.future.Future).
 *
 * ```kotlin
 * import futures01.future.ok
 * import futuresutil.compat.Future01CompatExt
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val future = ok<UInt, Unit>(1)
 * check((future.compat()).rustEquals(Result.Ok(1)))
 * ```
 */
public fun <Fut : Future01> Fut.compat(): Compat01As03<Fut> = Compat01As03.new(this)

/**
 * Extension trait for futures 0.1 [`Stream`](futures01.stream.Stream)
 */
public interface Stream01CompatExt<T> : Stream01 {
    /**
     * Converts a futures 0.1
     * [`Stream.Item.T.Error.E`](futures01.stream.Stream)
     * into a futures 0.3
     * [`Stream.Item.Result.T.E`](futuresCore.stream.Stream).
     *
     * ```kotlin
     * import futures.stream.StreamExt
     * import futuresutil.compat.Stream01CompatExt
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val stream = listOf<UInt, Unit>(Result.Ok(1))
     * var stream1 = stream.compat()
     * check(stream1.next() == Result.Ok(1))
     * check(stream1.next() == null)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun compat(): Compat01As03<T> = Compat01As03.new((this as T))
}

/**
 * Converts a futures 0.1
 * [`Stream.Item.T.Error.E`](futures01.stream.Stream)
 * into a futures 0.3
 * [`Stream.Item.Result.T.E`](futuresCore.stream.Stream).
 *
 * ```kotlin
 * import futures.stream.StreamExt
 * import futuresutil.compat.Stream01CompatExt
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val stream = listOf<UInt, Unit>(Result.Ok(1))
 * var stream1 = stream.compat()
 * check(stream1.next() == Result.Ok(1))
 * check(stream1.next() == null)
 * ```
 */
public fun <St : Stream01> St.compat(): Compat01As03<St> = Compat01As03.new(this)

internal fun <T, E> poll01To03(x: Result<Async01<T>, E>): Poll<Result<T, E>> {
    return when (val matchVal = when (val tryResult = x) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }) {
        else -> {
            val t = matchVal.value
            Poll.Ready(ok(t))
        }
        Async01.NotReady -> Poll.Pending
    }
}

public fun <Fut : Future01> Compat01As03<Fut>.poll(cx: Context): Poll<Result<Item, Error>> = poll01To03(this.inNotify(cx, Future01::poll))

public fun <St : Stream01> Compat01As03<St>.pollNext(cx: Context): Poll<Result<Item, Error>?> {
    return run {
        val matchVal = when (val tryResult = this.inNotify(cx, Stream01::poll)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()); else -> error("Unexpected Result variant: $tryResult") }
        when {
            matchVal.value != null -> {
                val t = matchVal.value!!
                Poll.Ready(ok(t))
            }
            matchVal.value == null -> Poll.Ready(null)
            else -> Poll.Pending
        }
    }
}

public open class NotifyWaker(
    public var value: Waker,
) : Notify01, UnsafeNotify01 {
    public var field0: Waker
        get() = value
        set(v) {
            value = v
        }

    public open fun notify(arg0: Int) {
        this.value.wakeByRef()
    }

    public open fun cloneRaw(): NotifyHandle01 = fromNotifyHandle01(WakerToHandle(this.value))

    public open fun dropRaw() {
        val ptr: ConstPtr = NonNull.from(this).asPtr().asConstPtr()
        drop(Box.fromRaw(MutPtr(ptr.rawAddress, ptr.rawMeta)))
    }

    public companion object
}

// false positive: this is private type
public open class WakerToHandle(
    public var value: Waker,
) {
    public var field0: Waker
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): WakerToHandle = WakerToHandle(value)

    public companion object
}

public fun fromNotifyHandle01(handle: WakerToHandle): NotifyHandle01 {
    val ptr = NotifyWaker(handle.value.clone())
    return NotifyHandle01.new(Box.intoRaw(Box.new(ptr)))
}
