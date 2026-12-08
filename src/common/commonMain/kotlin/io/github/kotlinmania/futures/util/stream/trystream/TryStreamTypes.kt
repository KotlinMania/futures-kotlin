package io.github.kotlinmania.futures.util.stream.trystream

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.futures.util.stream.trystream.andthen.AndThen
import io.github.kotlinmania.futures.util.stream.trystream.andthen.new
import io.github.kotlinmania.futures.util.stream.trystream.intostream.IntoStream
import io.github.kotlinmania.futures.util.stream.trystream.orelse.OrElse
import io.github.kotlinmania.futures.util.stream.trystream.tryall.TryAll
import io.github.kotlinmania.futures.util.stream.trystream.tryany.TryAny
import io.github.kotlinmania.futures.util.stream.trystream.trycollect.TryCollect
import io.github.kotlinmania.futures.util.stream.trystream.tryconcat.TryConcat
import io.github.kotlinmania.futures.util.stream.trystream.tryfilter.TryFilter
import io.github.kotlinmania.futures.util.stream.trystream.tryfiltermap.TryFilterMap
import io.github.kotlinmania.futures.util.stream.trystream.tryflatten.TryFlatten
import io.github.kotlinmania.futures.util.stream.trystream.tryfold.TryFold
import io.github.kotlinmania.futures.util.stream.trystream.tryforeach.TryForEach
import io.github.kotlinmania.futures.util.stream.trystream.trynext.TryNext
import io.github.kotlinmania.futures.util.stream.trystream.tryskipwhile.TrySkipWhile
import io.github.kotlinmania.futures.util.stream.trystream.trytakewhile.TryTakeWhile
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.iter.traits.collect.Extend
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Adapters specific to `Result`-returning streams
 */
public interface TryStreamExt<SelfType> : TryStream {
    /**
     * Wraps the current stream in a new stream which converts the error type
     * into the one provided.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * var stream = iter(Vec.from(listOf(Result.Ok(Unit), Result.Err(5)))).errInto<Long>()
     * check((stream.tryNext()).rustEquals(Result.Ok(Unit)))
     * check((stream.tryNext()).rustEquals(Result.Err(5L)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <E> errInto(): ErrInto<SelfType, E> = assertStream<Any?>(ErrInto.new((this as SelfType)))

    /**
     * Wraps the current stream in a new stream which maps the success value
     * using the provided closure.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * var stream = iter(Vec.from(listOf(Result.Ok(5), Result.Err(0)))).mapOk({ x -> x + 2 })
     * check((stream.tryNext()).rustEquals(Result.Ok(7)))
     * check((stream.tryNext()).rustEquals(Result.Err(0)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <T> mapOk(f: (Ok) -> T): MapOk<SelfType, (Ok) -> T> = assertStream<Any?>(MapOk.new((this as SelfType), f))

    /**
     * Wraps the current stream in a new stream which maps the error value
     * using the provided closure.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * var stream = iter(Vec.from(listOf(Result.Ok(5), Result.Err(0)))).mapErr({ x -> x + 2 })
     * check((stream.tryNext()).rustEquals(Result.Ok(5)))
     * check((stream.tryNext()).rustEquals(Result.Err(2)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <E> mapErr(f: (Error) -> E): MapErr<SelfType, (Error) -> E> = assertStream<Any?>(MapErr.new((this as SelfType), f))

    /**
     * Chain on a computation for when a value is ready, passing the successful
     * results to the provided closure `f`.
     *
     * This function can be used to run a unit of work when the next successful
     * value on a stream is ready. The closure provided will be yielded a value
     * when ready, and the returned future will then be run to completion to
     * produce the next value on this stream.
     *
     * Any errors produced by this stream will not be passed to the closure,
     * and will be passed through.
     *
     * The returned value of the closure must implement the `TryFuture` trait
     * and can represent some more work to be done before the composed stream
     * is finished.
     *
     * Note that this function consumes the receiving stream and returns a
     * wrapped version of it.
     *
     * To process the entire stream and return a single future representing
     * success or error, use `tryForEach` instead.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.channel.mpsc.channel
     * import futures.future.ok
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val (tx, rx) = channel<Result<Int, Unit>>(1)
     * val rx1 = rx.andThen({ result ->
     *     ok(if (result % 2 == 0) {
     *         result
     *     } else {
     *         null
     *     })
     * })
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> andThen(f: (Ok) -> Fut): AndThen<SelfType, Fut, (Ok) -> Fut> where Fut : TryFuture<Error> = assertStream<Any?>(AndThen.new((this as SelfType), f))

    /**
     * Chain on a computation for when an error happens, passing the
     * erroneous result to the provided closure `f`.
     *
     * This function can be used to run a unit of work and attempt to recover from
     * an error if one happens. The closure provided will be yielded an error
     * when one appears, and the returned future will then be run to completion
     * to produce the next value on this stream.
     *
     * Any successful values produced by this stream will not be passed to the
     * closure, and will be passed through.
     *
     * The returned value of the closure must implement the [`TryFuture`](futuresCore.future.TryFuture) trait
     * and can represent some more work to be done before the composed stream
     * is finished.
     *
     * Note that this function consumes the receiving stream and returns a
     * wrapped version of it.
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> orElse(f: (Error) -> Fut): OrElse<SelfType, Fut, (Error) -> Fut> where Fut : TryFuture<Ok> = assertStream<Any?>(OrElse.new((this as SelfType), f))

    /**
     * Do something with the success value of this stream, afterwards passing
     * it on.
     *
     * This is similar to the `StreamExt.inspect` method where it allows
     * easily inspecting the success value as it passes through the stream, for
     * example to debug what's going on.
     */
    @Suppress("UNCHECKED_CAST")
    public fun inspectOk(f: (Ok) -> Unit): InspectOk<SelfType, (Ok) -> Unit> = assertStream<Any?>(InspectOk.new((this as SelfType), f))

    /**
     * Do something with the error value of this stream, afterwards passing it on.
     *
     * This is similar to the `StreamExt.inspect` method where it allows
     * easily inspecting the error value as it passes through the stream, for
     * example to debug what's going on.
     */
    @Suppress("UNCHECKED_CAST")
    public fun inspectErr(f: (Error) -> Unit): InspectErr<SelfType, (Error) -> Unit> = assertStream<Any?>(InspectErr.new((this as SelfType), f))

    /**
     * Wraps a [TryStream] into a type that implements
     * [`Stream`](futuresCore.stream.Stream)
     *
     * [TryStream]s currently do not implement the
     * [`Stream`](futuresCore.stream.Stream) trait because of limitations
     * of the compiler.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream.Stream
     * import futurescore.stream.TryStream
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * public typealias T = Int
     *
     * public typealias E = Unit
     *
     * internal fun doctestEntry() {
     *     fun makeTryStream(): TryStream<T, E> {
     *         // ... )
     *         return ArrayDeque()
     *     }
     *     fun takeStream(stream: Stream<Result<T, E>>) {
     *         // ...
     *     }
     *     takeStream(makeTryStream().intoStream())
     * }
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun intoStream(): IntoStream<SelfType> = assertStream<Any?>(IntoStream.new((this as SelfType)))

    /**
     * Creates a future that attempts to resolve the next item in the stream.
     * If an error is encountered before the next item, the error is returned
     * instead.
     *
     * This is similar to the `Stream.next` combinator, but returns a
     * `Result<Option<T>, E>` rather than an `Option<Result<T, E >>`, making
     * for easy use with the `?` operator.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * var stream = iter(Vec.from(listOf(Result.Ok(Unit), Result.Err(Unit))))
     * check((stream.tryNext()).rustEquals(Result.Ok(Unit)))
     * check((stream.tryNext()).rustEquals(Result.Err(Unit)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun tryNext(): TryNext<SelfType> = assertFuture<Any?>(TryNext.new((this as SelfType)))

    /**
     * Attempts to run this stream to completion, executing the provided
     * asynchronous closure for each element on the stream.
     *
     * The provided closure will be called for each item this stream produces,
     * yielding a future. That future will then be executed to completion
     * before moving on to the next item.
     *
     * The returned value is a [`Future`](futuresCore.future.Future) where the
     * [`Output`](futuresCore.future.Future.Output) type is
     * `Result<Unit, Self.Error>`. If any of the intermediate
     * futures or the stream returns an error, this future will return
     * immediately with an error.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future.ready
     * import futures.stream.repeat
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * var x = 0
     * run {
     *     val fut = repeat(Result.Ok(1)).tryForEach({ item ->
     *         x += item
     *         ready(if (x == 3) {
     *             Result.Err<Unit, Unit>(Unit)
     *         } else {
     *             Result.Ok<Unit, Unit>(Unit)
     *         })
     *     })
     *     check((fut).rustEquals(Result.Err(Unit)))
     * }
     * check(x == 3)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> tryForEach(f: (Ok) -> Fut): TryForEach<SelfType, Fut, (Ok) -> Fut> where Fut : TryFuture<Unit, Error> = assertFuture<Any?>(TryForEach.new((this as SelfType), f))

    /**
     * Skip elements on this stream while the provided asynchronous predicate
     * resolves to `true`.
     *
     * This function is similar to
     * [`StreamExt.skipWhile`](stream.StreamExt.skipWhile) but exits
     * early if an error occurs.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future.ready
     * import futures.stream
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val stream = iter(Vec.from(listOf(Result.Ok<Int, Int>(1), Result.Ok(3), Result.Ok(2))))
     * val stream1 = stream.trySkipWhile({ x -> ready(Result.Ok(x < 3)) })
     * val output: Result<Vec<Int, Global>, Int> = stream1.tryCollect()
     * check((output).rustEquals(Result.Ok<Vec<Int, Global>, Int>(Vec.from(listOf(3, 2)))))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> trySkipWhile(f: (Ok) -> Fut): TrySkipWhile<SelfType, Fut, (Ok) -> Fut> where Fut : TryFuture<Boolean, Error> = assertStream<Any?>(TrySkipWhile.new((this as SelfType), f))

    /**
     * Take elements on this stream while the provided asynchronous predicate
     * resolves to `true`.
     *
     * This function is similar to
     * [`StreamExt.takeWhile`](stream.StreamExt.takeWhile) but exits
     * early if an error occurs.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future.ready
     * import futures.stream
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val stream = iter(Vec.from(listOf(Result.Ok<Int, Int>(1), Result.Ok(2), Result.Ok(3), Result.Ok(2))))
     * val stream1 = stream.tryTakeWhile({ x -> ready(Result.Ok(x < 3)) })
     * val output: Result<Vec<Int, Global>, Int> = stream1.tryCollect()
     * check((output).rustEquals(Result.Ok<Vec<Int, Global>, Int>(Vec.from(listOf(1, 2)))))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> tryTakeWhile(f: (Ok) -> Fut): TryTakeWhile<SelfType, Fut, (Ok) -> Fut> where Fut : TryFuture<Boolean, Error> = assertStream<Any?>(TryTakeWhile.new((this as SelfType), f))

    /**
     * Attempt to transform a stream into a collection,
     * returning a future representing the result of that computation.
     *
     * This combinator will collect all successful results of this stream and
     * collect them into the specified collection type. If an error happens then all
     * collected elements will be dropped and the error will be returned.
     *
     * The returned future will be resolved when the stream terminates.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.channel.mpsc.unbounded
     * import io.github.kotlinmania.rustlang.core.result.Result
     * import io.github.kotlinmania.rustlang.std.thread.spawn
     *
     * val (tx, rx) = unbounded()
     * spawn({
     *     for (i in 1..5) {
     *         tx.unboundedSend(Result.Ok(i)).unwrap()
     *     }
     *     tx.unboundedSend(Result.Err(6)).unwrap()
     * })
     * val output: Result<Vec<Int, Global>, Int> = rx.tryCollect()
     * check((output).rustEquals(Result.Err<Vec<Int, Global>, Int>(6)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <C : Extend<Ok>> tryCollect(defaultCFn: () -> C): TryCollect<SelfType, C> = assertFuture<Any?>(TryCollect.new((this as SelfType), defaultCFn))

    /**
     * Attempt to filter the values produced by this stream according to the
     * provided asynchronous closure.
     *
     * As values of this stream are made available, the provided predicate `f`
     * will be run on them. If the predicate returns a `Future` which resolves
     * to `true`, then the stream will yield the value, but if the predicate
     * return a `Future` which resolves to `false`, then the value will be
     * discarded and the next value will be produced.
     *
     * All errors are passed through without filtering in this combinator.
     *
     * Note that this function consumes the stream passed into it and returns a
     * wrapped version of it, similar to the existing `filter` methods in
     * the standard library.
     *
     * # Examples
     * ```kotlin
     * import futures.future.ready
     * import futures.stream
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val stream = iter(Vec.from(listOf(Result.Ok(1), Result.Ok(2), Result.Ok(3), Result.Err("error"))))
     * var evens = stream.tryFilter({ x ->
     *     ready(x % 2 == 0)
     * })
     * check(evens.next() == Result.Ok(2))
     * check(evens.next() == Result.Err("error"))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> tryFilter(f: (Ok) -> Fut): TryFilter<SelfType, Fut, (Ok) -> Fut> where Fut : Future<Boolean> = assertStream<Any?>(TryFilter.new((this as SelfType), f))

    /**
     * Attempt to filter the values produced by this stream while
     * simultaneously mapping them to a different type according to the
     * provided asynchronous closure.
     *
     * As values of this stream are made available, the provided function will
     * be run on them. If the future returned by the predicate `f` resolves to
     * [`Some`](Some) then the stream will yield the value `item`, but if
     * it resolves to [None] then the next value will be produced.
     *
     * All errors are passed through without filtering in this combinator.
     *
     * Note that this function consumes the stream passed into it and returns a
     * wrapped version of it, similar to the existing `filterMap` methods in
     * the standard library.
     *
     * # Examples
     * ```kotlin
     * import futures.pinMut
     * import futures.stream
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val stream = iter(Vec.from(listOf(Result.Ok(1), Result.Ok(6), Result.Err("error"))))
     * val halves = stream.tryFilterMap({ x -> run {
     *     val ret = if (x % 2 == 0) {
     *         x / 2
     *     } else {
     *         null
     *     }
     *     Result.Ok(ret)
     * } })
     * pinMut(halves)
     * check(halves.next() == Result.Ok(3))
     * check(halves.next() == Result.Err("error"))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut, T> tryFilterMap(f: (Ok) -> Fut): TryFilterMap<SelfType, Fut, (Ok) -> Fut> where Fut : TryFuture<T?, Error> = assertStream<Any?>(TryFilterMap.new((this as SelfType), f))

    /**
     * Flattens a stream of streams into just one continuous stream.
     *
     * If this stream's elements are themselves streams then this combinator
     * will flatten out the entire stream to one long chain of elements. Any
     * errors are passed through without looking at them, but otherwise each
     * individual stream will get exhausted before moving on to the next.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.channel.mpsc.unbounded
     * import io.github.kotlinmania.rustlang.core.result.Result
     * import io.github.kotlinmania.rustlang.std.thread.spawn
     *
     * val (tx1, rx1) = unbounded()
     * val (tx2, rx2) = unbounded()
     * val (tx3, rx3) = unbounded()
     * spawn({
     *     tx1.unboundedSend(Result.Ok(1)).unwrap()
     * })
     * spawn({
     *     tx2.unboundedSend(Result.Ok(2)).unwrap()
     *     tx2.unboundedSend(Result.Err(3)).unwrap()
     *     tx2.unboundedSend(Result.Ok(4)).unwrap()
     * })
     * spawn({
     *     tx3.unboundedSend(Result.Ok(rx1)).unwrap()
     *     tx3.unboundedSend(Result.Ok(rx2)).unwrap()
     *     tx3.unboundedSend(Result.Err(5)).unwrap()
     * })
     * var stream = rx3.tryFlatten()
     * check(stream.next() == Result.Ok(1))
     * check(stream.next() == Result.Ok(2))
     * check(stream.next() == Result.Err(3))
     * check(stream.next() == Result.Ok(4))
     * check(stream.next() == Result.Err(5))
     * check(stream.next() == null)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun tryFlatten(): TryFlatten<SelfType> = assertStream<Any?>(TryFlatten.new((this as SelfType)))

    /**
     * Attempt to execute an accumulating asynchronous computation over a
     * stream, collecting all the values into one final result.
     *
     * This combinator will accumulate all values returned by this stream
     * according to the closure provided. The initial state is also provided to
     * this method and then is returned again by each execution of the closure.
     * Once the entire stream has been exhausted the returned future will
     * resolve to this value.
     *
     * This method is similar to [`fold`](stream.StreamExt.fold), but will
     * exit early if an error is encountered in either the stream or the
     * provided closure.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val numberStream = iter(Vec.from(listOf(Result.Ok<Int, Int>(1), Result.Ok(2))))
     * val sum = numberStream.tryFold(0, { acc, x -> Result.Ok(acc + x) })
     * check((sum).rustEquals(Result.Ok(3)))
     * val numberStreamWithErr = iter(Vec.from(listOf(Result.Ok<Int, Int>(1), Result.Err(2), Result.Ok(1))))
     * val sum1 = numberStreamWithErr.tryFold(0, { acc, x -> Result.Ok(acc + x) })
     * check((sum1).rustEquals(Result.Err(2)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <T, Fut> tryFold(init: T, f: (T, Ok) -> Fut): TryFold<SelfType, Fut, T, (T, Ok) -> Fut> where Fut : TryFuture<T, Error> = assertFuture<Any?>(TryFold.new((this as SelfType), f, init))

    /**
     * Attempt to concatenate all items of a stream into a single
     * extendable destination, returning a future representing the end result.
     *
     * This combinator will extend the first item with the contents of all
     * the subsequent successful results of the stream. If the stream is empty,
     * the default value will be returned.
     *
     * Works with all collections that implement the [`Extend`](std.iter.Extend) trait.
     *
     * This method is similar to [`concat`](stream.StreamExt.concat), but will
     * exit early if an error is encountered in the stream.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.channel.mpsc.unbounded
     * import io.github.kotlinmania.rustlang.core.result.Result
     * import io.github.kotlinmania.rustlang.std.thread.spawn
     *
     * val (tx, rx) = unbounded<Result<Vec<Int, Global>, Unit>>()
     * spawn({
     *     for (i in ArrayDeque((0 until 3).reversed().toList())) {
     *         val n = i * 3
     *         tx.unboundedSend(Result.Ok(Vec.from(listOf(n + 1, n + 2, n + 3)))).unwrap()
     *     }
     * })
     * val result = rx.tryConcat()
     * check((result).rustEquals(Result.Ok(Vec.from(listOf(7, 8, 9, 4, 5, 6, 1, 2, 3)))))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun tryConcat(): TryConcat<SelfType> = assertFuture<Any?>(TryConcat.new((this as SelfType)))

    /**
     * A convenience method for calling [TryStream.tryPollNext] on [Unpin]
     * stream types.
     */
    public fun tryPollNextUnpin(cx: Context): Poll<Result<Ok, Error>?> = Pin.new(this).tryPollNext(cx)

    /**
     * Attempt to execute a predicate over an asynchronous stream and evaluate if all items
     * satisfy the predicate. Exits early if an `Err` is encountered or if an `Ok` item is found
     * that does not satisfy the predicate.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val numberStream = iter(1 until 10).map({ Ok(it) })
     * val positive = numberStream.tryAll({ i -> i > 0 })
     * check((positive).rustEquals(Result.Ok(true)))
     * val streamWithErrors = iter(listOf(Result.Ok(1), Result.Err("err"), Result.Ok(3)))
     * val positive1 = streamWithErrors.tryAll({ i -> i > 0 })
     * check((positive1).rustEquals(Result.Err("err")))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> tryAll(f: (Ok) -> Fut): TryAll<SelfType, Fut, (Ok) -> Fut> where Fut : Future<Boolean> = assertFuture<Any?>(TryAll.new((this as SelfType), f))

    /**
     * Attempt to execute a predicate over an asynchronous stream and evaluate if any items
     * satisfy the predicate. Exits early if an `Err` is encountered or if an `Ok` item is found
     * that satisfies the predicate.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val numberStream = iter(0 until 10).map({ Ok(it) })
     * val containThree = numberStream.tryAny({ i -> i == 3 })
     * check((containThree).rustEquals(Result.Ok(true)))
     * val streamWithErrors = iter(listOf(Result.Ok(1), Result.Err("err"), Result.Ok(3)))
     * val containThree1 = streamWithErrors.tryAny({ i -> i == 3 })
     * check((containThree1).rustEquals(Result.Err("err")))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> tryAny(f: (Ok) -> Fut): TryAny<SelfType, Fut, (Ok) -> Fut> where Fut : Future<Boolean> = assertFuture<Any?>(TryAny.new((this as SelfType), f))
}
