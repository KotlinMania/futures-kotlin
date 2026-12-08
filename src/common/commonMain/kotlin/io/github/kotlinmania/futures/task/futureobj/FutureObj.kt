// port-lint: source future_obj.rs
package io.github.kotlinmania.futures.task.futureobj

import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.mutPtrFromRustCast
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getUncheckedMut
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

/**
 * A custom trait object for polling futures, roughly akin to
 * `Holder<dynamic Future<Output = T> + >`.
 *
 * This custom trait object was introduced as currently it is not possible to
 * take `dynamic Trait` by value and `Holder<dynamic Trait>` is not available in noStd
 * contexts.
 */
public open class LocalFutureObj<T> internal constructor(
    futureCtorArg: MutPtr,
    dropFnCtorArg: (MutPtr) -> Unit,
    markerCtorArg: PhantomData<Unit>,
) : Future<T>, AutoCloseable {
    public var future: MutPtr = futureCtorArg
        internal set

    public var dropFn: (MutPtr) -> Unit = dropFnCtorArg
        internal set

    public var marker: PhantomData<Unit> = markerCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    // As LocalFutureObj only holds pointers, even if we move it, the pointed to values won't move,
    // so this is safe as long as we don't provide any way for a user to directly access the pointers
    // and move their values.

    /**
     * Converts the `LocalFutureObj` into a `FutureObj`.
     *
     * # Safety
     *
     * To make this operation safe one has to ensure that the `UnsafeFutureObj`
     * instance from which this `LocalFutureObj` was created actually
     * implements `Send`.
     */
    public open fun intoFutureObj(): FutureObj<T> = FutureObj(this)

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "LocalFutureObj").finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun poll(cx: Context): Poll<T> = Pin.newUnchecked(rustDerefPtr<Future<T>>(this.future)).poll(cx)

    public open fun drop() {
        (this.dropFn)(this.future)
    }

    public companion object {
        public operator fun <T> invoke(
            future: MutPtr,
            dropFn: (MutPtr) -> Unit,
            marker: PhantomData<Unit>,
        ): LocalFutureObj<T> = LocalFutureObj<T>(
            futureCtorArg = future,
            dropFnCtorArg = dropFn,
            markerCtorArg = marker,
        )

        /**
         * Create a `LocalFutureObj` from a custom trait object representation.
         */
        public fun <T, F : UnsafeFutureObj<T>> new(f: F, dropFFn: (MutPtr) -> Unit): LocalFutureObj<T> = LocalFutureObj<T>(future = removeFutureLifetime(f.intoRaw()), dropFn = removeDropLifetime(dropFFn), marker = PhantomData())

        public fun <T> from(f: FutureObj<T>): LocalFutureObj<T> = f.value
    }
}

internal fun removeFutureLifetime(ptr: MutPtr): MutPtr = ptr

internal fun removeDropLifetime(ptr: (MutPtr) -> Unit): (MutPtr) -> Unit = ptr

/**
 * A custom trait object for polling futures, roughly akin to
 * `Holder<dynamic Future<Output = T> + Send + >`.
 *
 * This custom trait object was introduced as currently it is not possible to
 * take `dynamic Trait` by value and `Holder<dynamic Trait>` is not available in noStd
 * contexts.
 *
 * You should generally not need to use this type outside of `noStd` or when
 * implementing `Spawn`, consider using `BoxFuture` instead.
 */
public open class FutureObj<T>(
    public var value: LocalFutureObj<T>,
) : Future<T> {
    public var field0: LocalFutureObj<T>
        get() = value
        set(v) {
            value = v
        }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "FutureObj").finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun poll(cx: Context): Poll<T> = Pin.new(this.value).poll(cx)

    public companion object {
        /**
         * Create a `FutureObj` from a custom trait object representation.
         */
        public fun <T, F : UnsafeFutureObj<T>> new(f: F, dropFFn: (MutPtr) -> Unit): FutureObj<T> = FutureObj(LocalFutureObj.new<T, F>(f, dropFFn))
    }
}

/**
 * A custom implementation of a future trait object for `FutureObj`, providing
 * a vtable with drop support.
 *
 * This custom representation is typically used only in `noStd` contexts,
 * where the default `Holder`-based implementation is not available.
 *
 * # Safety
 *
 * See the safety notes on individual methods for what guarantees an
 * implementor must provide.
 */
public interface UnsafeFutureObj<T> {
    /**
     * Convert an owned instance into a (conceptually owned) fat pointer.
     *
     * # Safety
     *
     * ## Implementor
     *
     * The trait implementor must guarantee that it is safe to convert the
     * provided `* (dynamic Future<Output = T> +)` into a `Pin<(dynamic
     * Future<Output = T> + a)>` and call methods on it, non-reentrantly,
     * until `UnsafeFutureObj.drop` is called with it.
     */
    public fun intoRaw(): MutPtr

    /**
     * Drops the future represented by the given fat pointer.
     *
     * # Safety
     *
     * ## Implementor
     *
     * The trait implementor must guarantee that it is safe to call this
     * function once per `intoRaw` invocation.
     *
     * ## Caller
     *
     * The caller must ensure:
     *
     *  * the pointer passed was obtained from an `intoRaw` invocation from
     *    this same trait object
     *  * the pointer is not currently in use as a `Pin<(dynamic Future<Output
     *    = T> + a)>`
     *  * the pointer must not be used again after this function is called
     */
    public fun drop(ptr: MutPtr)
}

public fun <T, F> F.intoRaw(): MutPtr where F : Future<T> = mutPtrFromRustCast(this)

public fun <T, F> unsafeFutureObjDropF(ptr: MutPtr) where F : Future<T> {}

public fun <T> Future<T>.intoRaw(): MutPtr = mutPtrFromRustCast(this)

public fun unsafeFutureObjDropFutureT(ptr: MutPtr) {}

public fun <T, F> Pin<F>.intoRaw(): MutPtr where F : Future<T> = mutPtrFromRustCast(this.getUncheckedMut())

public fun <T, F> unsafeFutureObjDropPinF(ptr: MutPtr) where F : Future<T> {}

public fun <T> Pin<Future<T>>.intoRawT(): MutPtr = mutPtrFromRustCast(this.getUncheckedMut())

public fun unsafeFutureObjDropPinFutureT(ptr: MutPtr) {}
