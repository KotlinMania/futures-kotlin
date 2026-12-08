package io.github.kotlinmania.futures.util.future.tryfuture

import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.tryfuture.intofuture.IntoFuture
import io.github.kotlinmania.futures.util.future.tryfuture.tryflatten.TryFlatten
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.futures.util.stream.trystream.andthen.AndThen
import io.github.kotlinmania.futures.util.stream.trystream.andthen.new
import io.github.kotlinmania.futures.util.stream.trystream.orelse.OrElse
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Adapters specific to [Result]-returning futures
 */
public interface TryFutureExt<SelfType> : TryFuture {
    /**
     * Maps this future's success value to a different value.
     *
     * This method can be used to change the [`Ok`](TryFuture.Ok) type of the
     * future into a different type. It is similar to the [Result.map]
     * method. You can use this method to chain along a computation once the
     * future has been resolved.
     *
     * The provided closure `f` will only be called if this future is resolved
     * to an [Ok]. If it resolves to an [Err], panics, or is dropped, then
     * the provided closure will never be invoked.
     *
     * Note that this method consumes the future it is called on and returns a
     * wrapped version of it.
     *
     * # Examples
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Ok<Int, Int>(1)
     * val future1 = future.mapOk({ x -> x + 3 })
     * check((future1).rustEquals(Result.Ok(4)))
     * ```
     *
     * Calling [`mapOk`](TryFutureExt.mapOk) on an errored future has no
     * effect:
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Err<Int, Int>(1)
     * val future1 = future.mapOk({ x -> x + 3 })
     * check((future1).rustEquals(Result.Err(1)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <T> mapOk(f: (Ok) -> T): MapOk<SelfType, (Ok) -> T> = assertFuture<Any?>(MapOk.new((this as SelfType), f))

    /**
     * Maps this future's success value to a different value, and permits for error handling resulting in the same type.
     *
     * This method can be used to coalesce your [`Ok`](TryFuture.Ok) type and [`Error`](TryFuture.Error) into another type,
     * where that type is the same for both outcomes.
     *
     * The provided closure `f` will only be called if this future is resolved
     * to an [Ok]. If it resolves to an [Err], panics, or is dropped, then
     * the provided closure will never be invoked.
     *
     * The provided closure `e` will only be called if this future is resolved
     * to an [Err]. If it resolves to an [Ok], panics, or is dropped, then
     * the provided closure will never be invoked.
     *
     * Note that this method consumes the future it is called on and returns a
     * wrapped version of it.
     *
     * # Examples
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Ok<Int, Int>(5)
     * val future1 = future.mapOkOrElse({ x -> x * 2 }, { x -> x + 3 })
     * check(future1 == 8)
     * val future2 = Result.Err<Int, Int>(5)
     * val future3 = future2.mapOkOrElse({ x -> x * 2 }, { x -> x + 3 })
     * check(future3 == 10)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <T> mapOkOrElse(e: (Error) -> T, f: (Ok) -> T): MapOkOrElse<SelfType, (Ok) -> T, (Error) -> T> = assertFuture<Any?>(MapOkOrElse.new((this as SelfType), f, e))

    /**
     * Maps this future's error value to a different value.
     *
     * This method can be used to change the [`Error`](TryFuture.Error) type
     * of the future into a different type. It is similar to the
     * [Result.mapErr] method. You can use this method for example to
     * ensure that futures have the same [`Error`](TryFuture.Error) type when
     * using [select] or [join].
     *
     * The provided closure `f` will only be called if this future is resolved
     * to an [Err]. If it resolves to an [Ok], panics, or is dropped, then
     * the provided closure will never be invoked.
     *
     * Note that this method consumes the future it is called on and returns a
     * wrapped version of it.
     *
     * # Examples
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Err<Int, Int>(1)
     * val future1 = future.mapErr({ x -> x + 3 })
     * check((future1).rustEquals(Result.Err(4)))
     * ```
     *
     * Calling [`mapErr`](TryFutureExt.mapErr) on a successful future has
     * no effect:
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Ok<Int, Int>(1)
     * val future1 = future.mapErr({ x -> x + 3 })
     * check((future1).rustEquals(Result.Ok(1)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <E> mapErr(f: (Error) -> E): MapErr<SelfType, (Error) -> E> = assertFuture<Any?>(MapErr.new((this as SelfType), f))

    /**
     * Maps this future's [`Error`](TryFuture.Error) to a new error type
     * using the [`Into`](std.convert.Into) trait.
     *
     * This method does for futures what the `?`-operator does for
     * [Result]: It lets the compiler infer the type of the resulting
     * error. Just as [`mapErr`](TryFutureExt.mapErr), this is useful for
     * example to ensure that futures have the same [`Error`](TryFuture.Error)
     * type when using [select] or [join].
     *
     * Note that this method consumes the future it is called on and returns a
     * wrapped version of it.
     *
     * # Examples
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val futureErrU8 = Result.Err<Unit, UByte>(1)
     * val futureErrI32 = futureErrU8.errInto<Int>()
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <E> errInto(): ErrInto<SelfType, E> = assertFuture<Any?>(ErrInto.new((this as SelfType)))

    /**
     * Maps this future's [`Ok`](TryFuture.Ok) to a new type
     * using the [`Into`](std.convert.Into) trait.
     */
    @Suppress("UNCHECKED_CAST")
    public fun <U> okInto(): OkInto<SelfType, U> = assertFuture<Any?>(OkInto.new((this as SelfType)))

    /**
     * Executes another future after this one resolves successfully. The
     * success value is passed to a closure to create this subsequent future.
     *
     * The provided closure `f` will only be called if this future is resolved
     * to an [Ok]. If this future resolves to an [Err], panics, or is
     * dropped, then the provided closure will never be invoked. The
     * [`Error`](TryFuture.Error) type of this future and the future
     * returned by `f` have to match.
     *
     * Note that this method consumes the future it is called on and returns a
     * wrapped version of it.
     *
     * # Examples
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Ok<Int, Int>(1)
     * val future1 = future.andThen({ x -> Result.Ok<Int, Int>(x + 3) })
     * check((future1).rustEquals(Result.Ok(4)))
     * ```
     *
     * Calling [`andThen`](TryFutureExt.andThen) on an errored future has no
     * effect:
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Err<Int, Int>(1)
     * val future1 = future.andThen({ x -> Result.Err<Int, Int>(x + 3) })
     * check((future1).rustEquals(Result.Err(1)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> andThen(f: (Ok) -> Fut): AndThen<SelfType, Fut, (Ok) -> Fut> where Fut : TryFuture<Error> = assertFuture<Any?>(AndThen.new((this as SelfType), f))

    /**
     * Executes another future if this one resolves to an error. The
     * error value is passed to a closure to create this subsequent future.
     *
     * The provided closure `f` will only be called if this future is resolved
     * to an [Err]. If this future resolves to an [Ok], panics, or is
     * dropped, then the provided closure will never be invoked. The
     * [`Ok`](TryFuture.Ok) type of this future and the future returned by `f`
     * have to match.
     *
     * Note that this method consumes the future it is called on and returns a
     * wrapped version of it.
     *
     * # Examples
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Err<Int, Int>(1)
     * val future1 = future.orElse({ x -> Result.Err<Int, Int>(x + 3) })
     * check((future1).rustEquals(Result.Err(4)))
     * ```
     *
     * Calling [`orElse`](TryFutureExt.orElse) on a successful future has
     * no effect:
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Ok<Int, Int>(1)
     * val future1 = future.orElse({ x -> Result.Ok<Int, Int>(x + 3) })
     * check((future1).rustEquals(Result.Ok(1)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> orElse(f: (Error) -> Fut): OrElse<SelfType, Fut, (Error) -> Fut> where Fut : TryFuture<Ok> = assertFuture<Any?>(OrElse.new((this as SelfType), f))

    /**
     * Do something with the success value of a future before passing it on.
     *
     * When using futures, you'll often chain several of them together.  While
     * working on such code, you might want to check out what's happening at
     * various parts in the pipeline, without consuming the intermediate
     * value. To do that, insert a call to `inspectOk`.
     *
     * # Examples
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Ok<Any?, Unit>(1)
     * val newFuture = future.inspectOk({ x -> println("about to resolve: $x") })
     * check((newFuture).rustEquals(Result.Ok(1)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun inspectOk(f: (Ok) -> Unit): InspectOk<SelfType, (Ok) -> Unit> = assertFuture<Any?>(InspectOk.new((this as SelfType), f))

    /**
     * Do something with the error value of a future before passing it on.
     *
     * When using futures, you'll often chain several of them together.  While
     * working on such code, you might want to check out what's happening at
     * various parts in the pipeline, without consuming the intermediate
     * value. To do that, insert a call to `inspectErr`.
     *
     * # Examples
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Err<Unit, Any?>(1)
     * val newFuture = future.inspectErr({ x -> println("about to error: $x") })
     * check((newFuture).rustEquals(Result.Err(1)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun inspectErr(f: (Error) -> Unit): InspectErr<SelfType, (Error) -> Unit> = assertFuture<Any?>(InspectErr.new((this as SelfType), f))

    /**
     * Flatten the execution of this future when the successful result of this
     * future is another future.
     *
     * This is equivalent to `future.andThen(| x | x)`.
     */
    @Suppress("UNCHECKED_CAST")
    public fun tryFlatten(): TryFlatten<SelfType, Ok> = assertFuture<Any?>(TryFlatten.new((this as SelfType)))

    /**
     * Flatten the execution of this future when the successful result of this
     * future is a stream.
     *
     * This can be useful when stream initialization is deferred, and it is
     * convenient to work with that stream as if stream was available at the
     * call site.
     *
     * Note that this function consumes this future and returns a wrapped
     * version of it.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val streamItems = Vec.from(listOf(17, 18, 19)).intoIter().map({ Result.Ok(it) })
     * val futureOfAStream = Result.Ok<Any?, Unit>(iter(streamItems))
     * val stream = futureOfAStream.tryFlattenStream()
     * val list = stream.tryCollect<Vec>()
     * check((list).rustEquals(Result.Ok(Vec.from(listOf(17, 18, 19)))))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun tryFlattenStream(): TryFlattenStream<SelfType> = assertStream<Any?>(TryFlattenStream.new((this as SelfType)))

    /**
     * Unwraps this future's output, producing a future with this future's
     * [`Ok`](TryFuture.Ok) type as its
     * [`Output`](std.future.Future.Output) type.
     *
     * If this future is resolved successfully, the returned future will
     * contain the original future's success value as output. Otherwise, the
     * closure `f` is called with the error value to produce an alternate
     * success value.
     *
     * This method is similar to the [Result.unwrapOrElse] method.
     *
     * # Examples
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val future = Result.Err<Unit, String>("Boom!")
     * val future1 = future.unwrapOrElse({ Unit })
     * check(future1 == Unit)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun unwrapOrElse(f: (Error) -> Ok): UnwrapOrElse<SelfType, (Error) -> Ok> = assertFuture<Any?>(UnwrapOrElse.new((this as SelfType), f))

    /**
     * Wraps a [TryFuture] into a type that implements
     * [`Future`](std.future.Future).
     *
     * [TryFuture]s currently do not implement the
     * [`Future`](std.future.Future) trait due to limitations of the
     * compiler.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future.Future
     * import futurescore.future.TryFuture
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * public typealias T = Int
     *
     * public typealias E = Unit
     *
     * internal fun doctestEntry() {
     *     fun makeTryFuture(): TryFuture<T, E> {
     *         // ... )
     *         return Result.Ok<Int, Unit>(1)
     *     }
     *     fun takeFuture(future: Future<Result<T, E>>) {
     *         // ...
     *     }
     *     takeFuture(makeTryFuture().intoFuture())
     * }
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun intoFuture(): IntoFuture<SelfType> = assertFuture<Any?>(IntoFuture.new((this as SelfType)))

    /**
     * A convenience method for calling [TryFuture.tryPoll] on [Unpin]
     * future types.
     */
    public fun tryPollUnpin(cx: Context): Poll<Result<Ok, Error>> = Pin.new(this).tryPoll(cx)
}
