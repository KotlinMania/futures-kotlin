package io.github.kotlinmania.futures.util.future.future

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.task.noopWaker
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.either.Either
import io.github.kotlinmania.futures.util.future.future.flatten.Flatten
import io.github.kotlinmania.futures.util.future.future.fuse.Fuse
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.futures.util.stream.stream.then.Then
import io.github.kotlinmania.futures.util.stream.stream.then.new
import io.github.kotlinmania.futures.util.stream.trystream.intostream.IntoStream
import io.github.kotlinmania.pinutils.pinMut
import io.github.kotlinmania.rustlang.core.pin.Pin

/**
 * An extension trait for `Future`s that provides a variety of convenient
 * adapters.
 */
public interface FutureExt<T> : Future<Any?> {
    /**
     * Map this future's output to a different type, returning a new future of
     * the resulting type.
     *
     * This function is similar to the `Option.map` or `Iterator.map` where
     * it will change the type of the underlying future. This is useful to
     * chain along a computation once a future has been resolved.
     *
     * Note that this function consumes the receiving future and returns a
     * wrapped version of it, similar to the existing `map` methods in the
     * standard library.
     *
     * # Examples
     *
     * ```kotlin
     * val future = 1
     * val newFuture = future.map({ x -> x + 3 })
     * check(newFuture == 4)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <U> map(f: (Output) -> U): Map<T, (Output) -> U> = assertFuture<Any?>(Map.new((this as T), f))

    /**
     * Map this future's output to a different type, returning a new future of
     * the resulting type.
     *
     * This function is equivalent to calling `map(Into.into)` but allows naming
     * the return type.
     */
    @Suppress("UNCHECKED_CAST")
    public fun <U> mapInto(): MapInto<T, U> = assertFuture<Any?>(MapInto.new((this as T)))

    /**
     * Chain on a computation for when a future finished, passing the result of
     * the future to the provided closure `f`.
     *
     * The returned value of the closure must implement the `Future` trait
     * and can represent some more work to be done before the composed future
     * is finished.
     *
     * The closure `f` is only run *after* successful completion of the `self`
     * future.
     *
     * Note that this function consumes the receiving future and returns a
     * wrapped version of it.
     *
     * # Examples
     *
     * ```kotlin
     * val futureOf1 = 1
     * val futureOf4 = futureOf1.then({ x -> x + 3 })
     * check(futureOf4 == 4)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Output, Fut> then(f: (Output) -> Fut): Then<T, Fut, (Output) -> Fut> where Fut : Future<Output> = assertFuture<Any?>(Then.new((this as T), f))

    /**
     * Wrap this future in an `Either` future, making it the left-hand variant
     * of that `Either`.
     *
     * This can be used in combination with the `rightFuture` method to write `if`
     * statements that evaluate to different futures in different branches.
     *
     * # Examples
     *
     * ```kotlin
     * val x = 6
     * val future = if (x < 10) {
     *     true.leftFuture()
     * } else {
     *     false.rightFuture()
     * }
     * check(future == true)
     * ```
     */
    public fun <B> leftFuture(): Either<T, B> where B : Future<Output> = assertFuture<Any?>(Either.Left(this))

    /**
     * Wrap this future in an `Either` future, making it the right-hand variant
     * of that `Either`.
     *
     * This can be used in combination with the `leftFuture` method to write `if`
     * statements that evaluate to different futures in different branches.
     *
     * # Examples
     *
     * ```kotlin
     * val x = 6
     * val future = if (x > 10) {
     *     true.leftFuture()
     * } else {
     *     false.rightFuture()
     * }
     * check(future == false)
     * ```
     */
    public fun <A> rightFuture(): Either<A, T> where A : Future<Output> = assertFuture<Any?>(Either.Right(this))

    /**
     * Convert this future into a single element stream.
     *
     * The returned stream contains single success if this future resolves to
     * success or single error if this future resolves into error.
     *
     * # Examples
     *
     * ```kotlin
     * val future = 17
     * val stream = future.intoStream()
     * val collected = stream.collect()
     * check(collected == Vec.from(listOf(17)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun intoStream(): IntoStream<T> = assertStream<Any?>(IntoStream.new((this as T)))

    /**
     * Flatten the execution of this future when the output of this
     * future is itself another future.
     *
     * This can be useful when combining futures together to flatten the
     * computation out the final result.
     *
     * This method is roughly equivalent to `self.then(| x | x)`.
     *
     * Note that this function consumes the receiving future and returns a
     * wrapped version of it.
     *
     * # Examples
     *
     * ```kotlin
     * val nestedFuture = 1
     * val future = nestedFuture.flatten()
     * check(future == 1)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Output> flatten(): Flatten<T> where Output : Future<*> {
        val f = Flatten.new((this as T))
        return assertFuture<Any?>(f)
    }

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
     *
     * val streamItems = Vec.from(listOf(17, 18, 19))
     * val futureOfAStream = iter(streamItems)
     * val stream = futureOfAStream.flattenStream()
     * val list = stream.collect()
     * check(list == Vec.from(listOf(17, 18, 19)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun flattenStream(): FlattenStream<T> = assertStream<Any?>(FlattenStream.new((this as T)))

    /**
     * Fuse a future such that `poll` will never again be called once it has
     * completed. This method can be used to turn any `Future` into a
     * `FusedFuture`.
     *
     * Normally, once a future has returned `Poll.Ready` from `poll`,
     * any further calls could exhibit bad behavior such as blocking
     * forever, panicking, never returning, etc. If it is known that `poll`
     * may be called too often then this method can be used to ensure that it
     * has defined semantics.
     *
     * If a `fuse`d future is `poll`ed after having returned `Poll.Ready`
     * previously, it will return `Poll.Pending`, from `poll` again (and will
     * continue to do so for all future calls to `poll`).
     *
     * This combinator will drop the underlying future as soon as it has been
     * completed to ensure resources are reclaimed as soon as possible.
     */
    @Suppress("UNCHECKED_CAST")
    public fun fuse(): Fuse<T> {
        val f = Fuse.new((this as T))
        return assertFuture<Any?>(f)
    }

    /**
     * Do something with the output of a future before passing it on.
     *
     * When using futures, you'll often chain several of them together.  While
     * working on such code, you might want to check out what's happening at
     * various parts in the pipeline, without consuming the intermediate
     * value. To do that, insert a call to `inspect`.
     *
     * # Examples
     *
     * ```kotlin
     * val future = 1
     * val newFuture = future.inspect({ x -> println("about to resolve: $x") })
     * check(newFuture == 1)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun inspect(f: (Output) -> Unit): Inspect<T, (Output) -> Unit> = assertFuture<Any?>(Inspect.new((this as T), f))

    /**
     * Turns a [`Future.Output.T`](Future) into a
     * [`TryFuture<Ok = T, Error = ()`>](futuresCore.future.TryFuture).
     */
    @Suppress("UNCHECKED_CAST")
    public fun unitError(): UnitError<T> = assertFuture<Any?>(UnitError.new((this as T)))

    /**
     * Turns a [`Future.Output.T`](Future) into a
     * [`TryFuture<Ok = T, Error = Never`>](futuresCore.future.TryFuture).
     */
    @Suppress("UNCHECKED_CAST")
    public fun neverError(): NeverError<T> = assertFuture<Any?>(NeverError.new((this as T)))

    /**
     * A convenience for calling `Future.poll` on `Unpin` future types.
     */
    public fun pollUnpin(cx: Context): Poll<Output> = Pin.new(this).poll(cx)

    /**
     * Evaluates and consumes the future, returning the resulting output if
     * the future is ready after the first call to `Future.poll`.
     *
     * If `poll` instead returns `Poll.Pending`, `None` is returned.
     *
     * This method is useful in cases where immediacy is more important than
     * waiting for a result. It is also convenient for quickly obtaining
     * the value of a future that is known to always resolve immediately.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future.pending
     * import futures.future.ready
     *
     * val futureReady = ready("foobar")
     * val futurePending = pending<String>()
     * check(futureReady.nowOrNever() == "foobar")
     * check(futurePending.nowOrNever() == null)
     * ```
     *
     * In cases where it is absolutely known that a future should always
     * resolve immediately and never return `Poll.Pending`, this method can
     * be combined with `expect()`:
     *
     * ```kotlin
     * val futureReady = ready("foobar")
     * check(futureReady.nowOrNever().expect("Future not ready") == "foobar")
     * ```
     */
    public fun nowOrNever(): Output? {
        val noopWaker = noopWaker()
        val cx = Context.fromWaker(noopWaker)
        val thisRef = this
        pinMut(thisRef)
        return when (val matchVal = thisRef.poll(cx)) {
            is Poll.Ready -> {
                val (x) = matchVal
                x
            }
            else -> null
        }
    }
}
