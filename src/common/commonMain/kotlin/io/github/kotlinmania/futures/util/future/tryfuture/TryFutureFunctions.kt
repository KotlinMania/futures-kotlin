package io.github.kotlinmania.futures.util.future.tryfuture

import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.fns.IntoFn
import io.github.kotlinmania.futures.util.fns.inspectErrFn
import io.github.kotlinmania.futures.util.fns.inspectOkFn
import io.github.kotlinmania.futures.util.fns.mapErrFn
import io.github.kotlinmania.futures.util.fns.mapOkFn
import io.github.kotlinmania.futures.util.fns.mapOkOrElseFn
import io.github.kotlinmania.futures.util.fns.unwrapOrElseFn
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.future.Inspect
import io.github.kotlinmania.futures.util.future.future.map.Map
import io.github.kotlinmania.futures.util.future.tryfuture.intofuture.IntoFuture
import io.github.kotlinmania.futures.util.future.tryfuture.tryflatten.TryFlatten
import io.github.kotlinmania.futures.util.future.tryfuture.tryflatten.new
import io.github.kotlinmania.futures.util.future.tryfuture.tryflattenerr.TryFlattenErr
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.futures.util.stream.trystream.andthen.AndThen
import io.github.kotlinmania.futures.util.stream.trystream.orelse.OrElse
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

public fun <Fut1, Fut2> TryFlatten.Companion.new(x: Fut1): TryFlatten<Fut1, Fut2> = TryFlatten(inner = TryFlatten.new<Fut1, Fut2>(x))

public fun <Fut1, Fut2> TryFlatten<Fut1, Fut2>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut1, Fut2> TryFlatten<Fut1, Fut2>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut1, Fut2> TryFlatten<Fut1, Fut2>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut1, Fut2> TryFlattenErr.Companion.new(x: Fut1): TryFlattenErr<Fut1, Fut2> = TryFlattenErr(inner = TryFlattenErr.new<Fut1, Fut2>(x))

public fun <Fut1, Fut2> TryFlattenErr<Fut1, Fut2>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut1, Fut2> TryFlattenErr<Fut1, Fut2>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut1, Fut2> TryFlattenErr<Fut1, Fut2>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut> TryFlattenStream.Companion.new(x: Fut): TryFlattenStream<Fut> where Fut : TryFuture = TryFlattenStream(inner = TryFlatten.new(x))

public fun <Fut> TryFlattenStream<Fut>.isTerminated(): Boolean where Fut : TryFuture = this.inner.isTerminated()

public fun <Fut> TryFlattenStream<Fut>.pollNext(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Item?> where Fut : TryFuture = this.project().inner.pollNext(cx)

public fun <Fut> TryFlattenStream<Fut>.sizeHint(): Pair<Int, Int?> where Fut : TryFuture = this.inner.sizeHint()

public fun <Fut> TryFlattenStream<Fut>.fmt(f: StringBuilder): Result<Unit, Error> where Fut : TryFuture = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut1, Fut2, F> AndThen.Companion.new(x: Fut1, f: F): AndThen<Fut1, Fut2, F> = AndThen(inner = TryFlatten.new<MapOk, Fut2>(MapOk.new(x, f)))

public fun <Fut1, Fut2, F> AndThen<Fut1, Fut2, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut1, Fut2, F> AndThen<Fut1, Fut2, F>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut1, Fut2, F> AndThen<Fut1, Fut2, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut1, Fut2, F> OrElse.Companion.new(x: Fut1, f: F): OrElse<Fut1, Fut2, F> = OrElse(inner = TryFlattenErr.new<MapErr, Fut2>(MapErr.new(x, f)))

public fun <Fut1, Fut2, F> OrElse<Fut1, Fut2, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut1, Fut2, F> OrElse<Fut1, Fut2, F>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut1, Fut2, F> OrElse<Fut1, Fut2, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut, E> ErrInto.Companion.new(x: Fut): ErrInto<Fut, E> = ErrInto(inner = MapErr.new(x, IntoFn()))

public fun <Fut, E> ErrInto<Fut, E>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut, E> ErrInto<Fut, E>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut, E> ErrInto<Fut, E>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut, E> OkInto.Companion.new(x: Fut): OkInto<Fut, E> = OkInto(inner = MapOk.new(x, IntoFn()))

public fun <Fut, E> OkInto<Fut, E>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut, E> OkInto<Fut, E>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut, E> OkInto<Fut, E>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut, F> InspectOk.Companion.new(x: Fut, f: F): InspectOk<Fut, F> = InspectOk(inner = Inspect.new(IntoFuture.new(x), inspectOkFn(f)))

public fun <Fut, F> InspectOk<Fut, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut, F> InspectOk<Fut, F>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut, F> InspectOk<Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut, F> InspectErr.Companion.new(x: Fut, f: F): InspectErr<Fut, F> = InspectErr(inner = Inspect.new(IntoFuture.new(x), inspectErrFn(f)))

public fun <Fut, F> InspectErr<Fut, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut, F> InspectErr<Fut, F>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut, F> InspectErr<Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut, F> MapOk.Companion.new(x: Fut, f: F): MapOk<Fut, F> = MapOk(inner = Map.new(IntoFuture.new(x), mapOkFn(f)))

public fun <Fut, F> MapOk<Fut, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut, F> MapOk<Fut, F>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut, F> MapOk<Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut, F> MapErr.Companion.new(x: Fut, f: F): MapErr<Fut, F> = MapErr(inner = Map.new(IntoFuture.new(x), mapErrFn(f)))

public fun <Fut, F> MapErr<Fut, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut, F> MapErr<Fut, F>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut, F> MapErr<Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut, F, G> MapOkOrElse.Companion.new(x: Fut, f: F, g: G): MapOkOrElse<Fut, F, G> = MapOkOrElse(inner = Map.new(IntoFuture.new(x), mapOkOrElseFn(f, g)))

public fun <Fut, F, G> MapOkOrElse<Fut, F, G>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut, F, G> MapOkOrElse<Fut, F, G>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut, F, G> MapOkOrElse<Fut, F, G>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut, F> UnwrapOrElse.Companion.new(x: Fut, f: F): UnwrapOrElse<Fut, F> = UnwrapOrElse(inner = Map.new(IntoFuture.new(x), unwrapOrElseFn(f)))

public fun <Fut, F> UnwrapOrElse<Fut, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut, F> UnwrapOrElse<Fut, F>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut, F> UnwrapOrElse<Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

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
public fun <Fut : TryFuture, T> Fut.mapOk(f: (Ok) -> T): MapOk<Fut, (Ok) -> T> = assertFuture<Any?>(MapOk.new<Fut, (Ok) -> T>(this, f))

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
public fun <Fut : TryFuture, T> Fut.mapOkOrElse(e: (Error) -> T, f: (Ok) -> T): MapOkOrElse<Fut, (Ok) -> T, (Error) -> T> = assertFuture<Any?>(MapOkOrElse.new<Fut, (Ok) -> T, (Error) -> T>(this, f, e))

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
public fun <Fut : TryFuture, E> Fut.mapErr(f: (Error) -> E): MapErr<Fut, (Error) -> E> = assertFuture<Any?>(MapErr.new<Fut, (Error) -> E>(this, f))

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
public fun <Fut : TryFuture, E> Fut.errInto(): ErrInto<Fut, E> = assertFuture<Any?>(ErrInto.new<Fut, E>(this))

/**
 * Maps this future's [`Ok`](TryFuture.Ok) to a new type
 * using the [`Into`](std.convert.Into) trait.
 */
public fun <Fut : TryFuture, U> Fut.okInto(): OkInto<Fut, U> = assertFuture<Any?>(OkInto.new(this))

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
public fun <Fut> Fut.andThen(f: (Ok) -> Fut): AndThen<Fut, Fut, (Ok) -> Fut> where Fut : TryFuture, Fut : TryFuture<Error> = assertFuture<Any?>(AndThen.new(this, f))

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
public fun <Fut> Fut.orElse(f: (Error) -> Fut): OrElse<Fut, Fut, (Error) -> Fut> where Fut : TryFuture, Fut : TryFuture<Ok> = assertFuture<Any?>(OrElse.new(this, f))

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
public fun <Fut : TryFuture> Fut.inspectOk(f: (Ok) -> Unit): InspectOk<Fut, (Ok) -> Unit> = assertFuture<Any?>(InspectOk.new<Fut, (Ok) -> Unit>(this, f))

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
public fun <Fut : TryFuture> Fut.inspectErr(f: (Error) -> Unit): InspectErr<Fut, (Error) -> Unit> = assertFuture<Any?>(InspectErr.new<Fut, (Error) -> Unit>(this, f))

/**
 * Flatten the execution of this future when the successful result of this
 * future is another future.
 *
 * This is equivalent to `future.andThen(| x | x)`.
 */
public fun <Fut : TryFuture> Fut.tryFlatten(): TryFlatten<Fut, Ok> = assertFuture<Any?>(TryFlatten.new(this))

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
public fun <Fut : TryFuture> Fut.tryFlattenStream(): TryFlattenStream<Fut> = assertStream<Any?>(TryFlattenStream.new(this))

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
public fun <Fut : TryFuture> Fut.unwrapOrElse(f: (Error) -> Ok): UnwrapOrElse<Fut, (Error) -> Ok> = assertFuture<Any?>(UnwrapOrElse.new<Fut, (Error) -> Ok>(this, f))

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
public fun <Fut : TryFuture> Fut.intoFuture(): IntoFuture<Fut> = assertFuture<Any?>(IntoFuture.new(this))

/**
 * A convenience method for calling [TryFuture.tryPoll] on [Unpin]
 * future types.
 */
public fun <Fut : TryFuture> Fut.tryPollUnpin(cx: Context): Poll<Result<Ok, Error>> = Pin.new(this).tryPoll(cx)
