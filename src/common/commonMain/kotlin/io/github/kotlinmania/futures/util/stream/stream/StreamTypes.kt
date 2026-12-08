package io.github.kotlinmania.futures.util.stream.stream

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.either.Either
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.futures.util.stream.stream.all.All
import io.github.kotlinmania.futures.util.stream.stream.any.Any
import io.github.kotlinmania.futures.util.stream.stream.chain.Chain
import io.github.kotlinmania.futures.util.stream.stream.collect.Collect
import io.github.kotlinmania.futures.util.stream.stream.concat.Concat
import io.github.kotlinmania.futures.util.stream.stream.count.Count
import io.github.kotlinmania.futures.util.stream.stream.cycle.Cycle
import io.github.kotlinmania.futures.util.stream.stream.enumerate.Enumerate
import io.github.kotlinmania.futures.util.stream.stream.enumerate.new
import io.github.kotlinmania.futures.util.stream.stream.filter.Filter
import io.github.kotlinmania.futures.util.stream.stream.filtermap.FilterMap
import io.github.kotlinmania.futures.util.stream.stream.flatten.Flatten
import io.github.kotlinmania.futures.util.stream.stream.fold.Fold
import io.github.kotlinmania.futures.util.stream.stream.foreach.ForEach
import io.github.kotlinmania.futures.util.stream.stream.fuse.Fuse
import io.github.kotlinmania.futures.util.stream.stream.intofuture.StreamFuture
import io.github.kotlinmania.futures.util.stream.stream.map.Map
import io.github.kotlinmania.futures.util.stream.stream.next.Next
import io.github.kotlinmania.futures.util.stream.stream.peek.Peekable
import io.github.kotlinmania.futures.util.stream.stream.scan.Scan
import io.github.kotlinmania.futures.util.stream.stream.selectnextsome.SelectNextSome
import io.github.kotlinmania.futures.util.stream.stream.skip.Skip
import io.github.kotlinmania.futures.util.stream.stream.skipwhile.SkipWhile
import io.github.kotlinmania.futures.util.stream.stream.take.Take
import io.github.kotlinmania.futures.util.stream.stream.takeuntil.TakeUntil
import io.github.kotlinmania.futures.util.stream.stream.takewhile.TakeWhile
import io.github.kotlinmania.futures.util.stream.stream.then.Then
import io.github.kotlinmania.futures.util.stream.stream.unzip.Unzip
import io.github.kotlinmania.futures.util.stream.stream.zip.Zip
import io.github.kotlinmania.rustlang.core.iter.traits.collect.Extend
import io.github.kotlinmania.rustlang.core.pin.Pin

/**
 * An extension trait for `Stream`s that provides a variety of convenient
 * combinator functions.
 */
public interface StreamExt<SelfType> : Stream {
    /**
     * Creates a future that resolves to the next item in the stream.
     *
     * Note that because `next` doesn't take ownership over the stream,
     * the [Stream] type must be [Unpin]. If you want to use `next` with a
     * [`Unpin`](Unpin) stream, you'll first have to pin the stream. This can
     * be done by boxing the stream using [Box.pin] or
     * pinning it to the stack using the `pinMut` macro from the `pinUtils`
     * crate.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     *
     * var stream = iter(1..3)
     * check(stream.next() == 1)
     * check(stream.next() == 2)
     * check(stream.next() == 3)
     * check(stream.next() == null)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun next(): Next<SelfType> = assertFuture<Any?>(Next.new((this as SelfType)))

    /**
     * Converts this stream into a future of `(nextItem, tailOfStream)`.
     * If the stream terminates, then the next item is [None].
     *
     * The returned future can be used to compose streams and futures together
     * by placing everything into the "world of futures".
     *
     * Note that because `intoFuture` moves the stream, the [Stream] type
     * must be [Unpin]. If you want to use `intoFuture` with a
     * [`Unpin`](Unpin) stream, you'll first have to pin the stream. This can
     * be done by boxing the stream using [Box.pin] or
     * pinning it to the stack using the `pinMut` macro from the `pinUtils`
     * crate.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..3)
     * val (item, stream1) = stream.intoFuture()
     * check(1 == item)
     * val (item1, stream2) = stream1.intoFuture()
     * check(2 == item1)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun intoFuture(): StreamFuture<SelfType> = assertFuture<Any?>(StreamFuture.new((this as SelfType)))

    /**
     * Maps this stream's items to a different type, returning a new stream of
     * the resulting type.
     *
     * The provided closure is executed over all elements of this stream as
     * they are made available. It is executed inline with calls to
     * [`pollNext`](Stream.pollNext).
     *
     * Note that this function consumes the stream passed into it and returns a
     * wrapped version of it, similar to the existing `map` methods in the
     * standard library.
     *
     * See [`StreamExt.then`](Self.then) if you want to use a closure that
     * returns a future instead of a value.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..3)
     * val stream1 = stream.map({ x -> x + 3 })
     * check(Vec.from(listOf(4, 5, 6)) == Vec.from(stream1.toList()))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <T> map(f: (Item) -> T): Map<SelfType, (Item) -> T> = assertStream<Any?>(Map.new((this as SelfType), f))

    /**
     * Creates a stream which gives the current iteration count as well as
     * the next value.
     *
     * The stream returned yields pairs `(i, val)`, where `i` is the
     * current index of iteration and `val` is the value returned by the
     * stream.
     *
     * `enumerate()` keeps its count as a [usize]. If you want to count by a
     * different sized integer, the [`zip`](StreamExt.zip) function provides similar
     * functionality.
     *
     * # Overflow Behavior
     *
     * The method does no guarding against overflows, so enumerating more than
     * [usize.Max] elements either produces the wrong result or panics. If
     * debug assertions are enabled, a panic is guaranteed.
     *
     * # Panics
     *
     * The returned stream might panic if the to-be-returned index would
     * overflow a [usize].
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(Vec.from(listOf('a', 'b', 'c')))
     * var stream1 = stream.mapIndexed { index, item -> Pair(index, item) }
     * check(stream1.next() == Pair(0, 'a'))
     * check(stream1.next() == Pair(1, 'b'))
     * check(stream1.next() == Pair(2, 'c'))
     * check(stream1.next() == null)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun enumerate(): Enumerate<SelfType> = assertStream<Any?>(Enumerate.new((this as SelfType)))

    /**
     * Filters the values produced by this stream according to the provided
     * asynchronous predicate.
     *
     * As values of this stream are made available, the provided predicate `f`
     * will be run against them. If the predicate returns a `Future` which
     * resolves to `true`, then the stream will yield the value, but if the
     * predicate returns a `Future` which resolves to `false`, then the value
     * will be discarded and the next value will be produced.
     *
     * Note that this function consumes the stream passed into it and returns a
     * wrapped version of it, similar to the existing `filter` methods in the
     * standard library.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future.ready
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..10)
     * val events = stream.filter({ x -> ready(x % 2 == 0) })
     * check(Vec.from(listOf(2, 4, 6, 8, 10)) == Vec.from(events.toList()))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> filter(f: (Item) -> Fut): Filter<SelfType, Fut, (Item) -> Fut> where Fut : Future<Boolean> = assertStream<Any?>(Filter.new((this as SelfType), f))

    /**
     * Filters the values produced by this stream while simultaneously mapping
     * them to a different type according to the provided asynchronous closure.
     *
     * As values of this stream are made available, the provided function will
     * be run on them. If the future returned by the predicate `f` resolves to
     * [`Some`](Some) then the stream will yield the value `item`, but if
     * it resolves to [None] then the next value will be produced.
     *
     * Note that this function consumes the stream passed into it and returns a
     * wrapped version of it, similar to the existing `filterMap` methods in
     * the standard library.
     *
     * # Examples
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..10)
     * val events = stream.mapNotNull({ x -> if (x % 2 == 0) {
     *     x + 1
     * } else {
     *     null
     * } })
     * check(Vec.from(listOf(3, 5, 7, 9, 11)) == Vec.from(events.toList()))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut, T> filterMap(f: (Item) -> Fut): FilterMap<SelfType, Fut, (Item) -> Fut> where Fut : Future<T?> = assertStream<Any?>(FilterMap.new((this as SelfType), f))

    /**
     * Computes from this stream's items new items of a different type using
     * an asynchronous closure.
     *
     * The provided closure `f` will be called with an `Item` once a value is
     * ready, it returns a future which will then be run to completion
     * to produce the next value on this stream.
     *
     * Note that this function consumes the stream passed into it and returns a
     * wrapped version of it.
     *
     * See [`StreamExt.map`](Self.map) if you want to use a closure that
     * returns a value instead of a future.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..3)
     * val stream1 = stream.then({ x -> x + 3 })
     * check(Vec.from(listOf(4, 5, 6)) == Vec.from(stream1.toList()))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Output, Fut> then(f: (Item) -> Fut): Then<SelfType, Fut, (Item) -> Fut> where Fut : Future<Output> = assertStream<Any?>(Then.new((this as SelfType), f))

    /**
     * Transforms a stream into a collection, returning a
     * future representing the result of that computation.
     *
     * The returned future will be resolved when the stream terminates.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.channel.mpsc.unbounded
     * import io.github.kotlinmania.rustlang.std.thread.spawn
     *
     * val (tx, rx) = unbounded()
     * spawn({
     *     for (i in 1..5) {
     *         tx.unboundedSend(i).unwrap()
     *     }
     * })
     * val output = Vec.from(rx.toList())
     * check(output == Vec.from(listOf(1, 2, 3, 4, 5)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <C : Extend<Item>> collect(defaultCFn: () -> C): Collect<SelfType, C> = assertFuture<Any?>(Collect.new((this as SelfType), defaultCFn))

    /**
     * Converts a stream of pairs into a future, which
     * resolves to pair of containers.
     *
     * `unzip()` produces a future, which resolves to two
     * collections: one from the left elements of the pairs,
     * and one from the right elements.
     *
     * The returned future will be resolved when the stream terminates.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.channel.mpsc.unbounded
     * import io.github.kotlinmania.rustlang.std.thread.spawn
     *
     * val (tx, rx) = unbounded()
     * spawn({
     *     tx.unboundedSend(Pair(1, 2)).unwrap()
     *     tx.unboundedSend(Pair(3, 4)).unwrap()
     *     tx.unboundedSend(Pair(5, 6)).unwrap()
     * })
     * val (o1: Vec, o2: Vec) = rx.unzip()
     * check(o1 == Vec.from(listOf(1, 3, 5)))
     * check(o2 == Vec.from(listOf(2, 4, 6)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <A, B, FromA, FromB> unzip(): Unzip<SelfType, FromA, FromB> where FromA : Extend<A>, FromB : Extend<B> = assertFuture<Any?>(Unzip.new((this as SelfType)))

    /**
     * Concatenate all items of a stream into a single extendable
     * destination, returning a future representing the end result.
     *
     * This combinator will extend the first item with the contents
     * of all the subsequent results of the stream. If the stream is
     * empty, the default value will be returned.
     *
     * Works with all collections that implement the
     * [`Extend`](std.iter.Extend) trait.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.channel.mpsc.unbounded
     * import io.github.kotlinmania.rustlang.std.thread.spawn
     *
     * val (tx, rx) = unbounded()
     * spawn({
     *     for (i in ArrayDeque((0 until 3).reversed().toList())) {
     *         val n = i * 3
     *         tx.unboundedSend(Vec.from(listOf(n + 1, n + 2, n + 3))).unwrap()
     *     }
     * })
     * val result = rx.concat()
     * check(result == Vec.from(listOf(7, 8, 9, 4, 5, 6, 1, 2, 3)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun concat(): Concat<SelfType> = assertFuture<Any?>(Concat.new((this as SelfType)))

    /**
     * Drives the stream to completion, counting the number of items.
     *
     * # Overflow Behavior
     *
     * The method does no guarding against overflows, so counting elements of a
     * stream with more than [usize.Max] elements either produces the wrong
     * result or panics. If debug assertions are enabled, a panic is guaranteed.
     *
     * # Panics
     *
     * This function might panic if the iterator has more than [usize.Max]
     * elements.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..10)
     * val count = stream.count()
     * check(count == 10)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun count(): Count<SelfType> = assertFuture<Any?>(Count.new((this as SelfType)))

    /**
     * Repeats a stream endlessly.
     *
     * The stream never terminates. Note that you likely want to avoid
     * usage of `collect` or such on the returned stream as it will exhaust
     * available memory as it tries to just fill up all RAM.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream.iter
     *
     * val a = listOf(1, 2, 3)
     * var s = iter(a.iter()).cycle()
     * check(s.next() == 1)
     * check(s.next() == 2)
     * check(s.next() == 3)
     * check(s.next() == 1)
     * check(s.next() == 2)
     * check(s.next() == 3)
     * check(s.next() == 1)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun cycle(): Cycle<SelfType> = assertStream<Any?>(Cycle.new((this as SelfType)))

    /**
     * Execute an accumulating asynchronous computation over a stream,
     * collecting all the values into one final result.
     *
     * This combinator will accumulate all values returned by this stream
     * according to the closure provided. The initial state is also provided to
     * this method and then is returned again by each execution of the closure.
     * Once the entire stream has been exhausted the returned future will
     * resolve to this value.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream.iter
     *
     * val numberStream = iter(0 until 6)
     * val sum = numberStream.fold(0, { acc, x -> acc + x })
     * check(sum == 15)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <T, Fut> fold(init: T, f: (T, Item) -> Fut): Fold<SelfType, Fut, T, (T, Item) -> Fut> where Fut : Future<T> = assertFuture<Any?>(Fold.new((this as SelfType), f, init))

    /**
     * Execute predicate over asynchronous stream, and return `true` if any element in stream satisfied a predicate.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream.iter
     *
     * val numberStream = iter(0 until 10)
     * val containThree = numberStream.any({ i -> i == 3 })
     * check(containThree == true)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> any(f: (Item) -> Fut): Any<SelfType, Fut, (Item) -> Fut> where Fut : Future<Boolean> = assertFuture<Any?>(Any.new((this as SelfType), f))

    /**
     * Execute predicate over asynchronous stream, and return `true` if all element in stream satisfied a predicate.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream.iter
     *
     * val numberStream = iter(0 until 10)
     * val lessThenTwenty = numberStream.all({ i -> i < 20 })
     * check(lessThenTwenty == true)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> all(f: (Item) -> Fut): All<SelfType, Fut, (Item) -> Fut> where Fut : Future<Boolean> = assertFuture<Any?>(All.new((this as SelfType), f))

    /**
     * Flattens a stream of streams into just one continuous stream.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.channel.mpsc.unbounded
     * import io.github.kotlinmania.rustlang.std.thread.spawn
     *
     * val (tx1, rx1) = unbounded()
     * val (tx2, rx2) = unbounded()
     * val (tx3, rx3) = unbounded()
     * spawn({
     *     tx1.unboundedSend(1).unwrap()
     *     tx1.unboundedSend(2).unwrap()
     * })
     * spawn({
     *     tx2.unboundedSend(3).unwrap()
     *     tx2.unboundedSend(4).unwrap()
     * })
     * spawn({
     *     tx3.unboundedSend(rx1).unwrap()
     *     tx3.unboundedSend(rx2).unwrap()
     * })
     * val output = Vec.from(rx3.flatten().toList())
     * check(output == Vec.from(listOf(1, 2, 3, 4)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun flatten(): Flatten<SelfType> = assertStream<Any?>(Flatten.new((this as SelfType)))

    /**
     * Maps a stream like [StreamExt.map] but flattens nested `Stream`s.
     *
     * [StreamExt.map] is very useful, but if it produces a `Stream` instead,
     * you would have to chain combinators like `.map(f).flatten()` while this
     * combinator provides ability to write `.flatMap(f)` instead of chaining.
     *
     * The provided closure which produces inner streams is executed over all elements
     * of stream as last inner stream is terminated and next stream item is available.
     *
     * Note that this function consumes the stream passed into it and returns a
     * wrapped version of it, similar to the existing `flatMap` methods in the
     * standard library.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..3)
     * val stream1 = stream.flatMap({ x -> iter(Vec.fromElem(x + 3, (x).toInt())) })
     * check(Vec.from(listOf(4, 5, 5, 6, 6, 6)) == Vec.from(stream1.toList()))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <U> flatMap(f: (Item) -> U): FlatMap<SelfType, U, (Item) -> U> where U : Stream = assertStream<Any?>(FlatMap.new((this as SelfType), f))

    /**
     * Combinator similar to [StreamExt.fold] that holds internal state
     * and produces a new stream.
     *
     * Accepts initial state and closure which will be applied to each element
     * of the stream until provided closure returns `None`. Once `None` is
     * returned, stream will be terminated.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future.ready
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..10)
     * val stream1 = stream.scan(0, { state, x ->
     *     state += x
     *     ready(if (state < 10) {
     *         x
     *     } else {
     *         null
     *     })
     * })
     * check(Vec.from(listOf(1, 2, 3)) == Vec.from(stream1.toList()))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <S, B, Fut> scan(initialState: S, f: (S, Item) -> Fut): Scan<SelfType, S, Fut, (S, Item) -> Fut> where Fut : Future<B?> = assertStream<Any?>(Scan.new((this as SelfType), initialState, f))

    /**
     * Skip elements on this stream while the provided asynchronous predicate
     * resolves to `true`.
     *
     * This function, like `Iterator.skipWhile`, will skip elements on the
     * stream until the predicate `f` resolves to `false`. Once one element
     * returns `false`, all future elements will be returned from the underlying
     * stream.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future.ready
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..10)
     * val stream1 = stream.skipWhile({ x -> ready(x <= 5) })
     * check(Vec.from(listOf(6, 7, 8, 9, 10)) == Vec.from(stream1.toList()))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> skipWhile(f: (Item) -> Fut): SkipWhile<SelfType, Fut, (Item) -> Fut> where Fut : Future<Boolean> = assertStream<Any?>(SkipWhile.new((this as SelfType), f))

    /**
     * Take elements from this stream while the provided asynchronous predicate
     * resolves to `true`.
     *
     * This function, like `Iterator.takeWhile`, will take elements from the
     * stream until the predicate `f` resolves to `false`. Once one element
     * returns `false`, it will always return that the stream is done.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future.ready
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..10)
     * val stream1 = stream.takeWhile({ x -> ready(x <= 5) })
     * check(Vec.from(listOf(1, 2, 3, 4, 5)) == Vec.from(stream1.toList()))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> takeWhile(f: (Item) -> Fut): TakeWhile<SelfType, Fut, (Item) -> Fut> where Fut : Future<Boolean> = assertStream<Any?>(TakeWhile.new((this as SelfType), f))

    /**
     * Take elements from this stream until the provided future resolves.
     *
     * This function will take elements from the stream until the provided
     * stopping future `fut` resolves. Once the `fut` future becomes ready,
     * this stream combinator will always return that the stream is done.
     *
     * The stopping future may return any type. Once the stream is stopped
     * the result of the stopping future may be accessed with `TakeUntil.takeResult()`.
     * The stream may also be resumed with `TakeUntil.takeFuture()`.
     * See the documentation of [TakeUntil] for more information.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future.pollFn
     * import futures.stream
     * import futures.stream.iter
     * import futurescore.task.Poll
     *
     * val stream = iter(1..10)
     * var i = 0
     * val stopFut = pollFn({ cx ->
     *     i += 1
     *     if (i <= 5) {
     *         Poll.Pending
     *     } else {
     *         Poll.Ready(Unit)
     *     }
     * })
     * val stream1 = stream.takeUntil(stopFut)
     * check(Vec.from(listOf(1, 2, 3, 4, 5)) == Vec.from(stream1.toList()))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Output, Fut> takeUntil(fut: Fut): TakeUntil<SelfType, Fut> where Fut : Future<Output> = assertStream<Any?>(TakeUntil.new((this as SelfType), fut))

    /**
     * Runs this stream to completion, executing the provided asynchronous
     * closure for each element on the stream.
     *
     * The closure provided will be called for each item this stream produces,
     * yielding a future. That future will then be executed to completion
     * before moving on to the next item.
     *
     * The returned value is a `Future` where the `Output` type is `()`; it is
     * executed entirely for its side effects.
     *
     * To process each item in the stream and produce another stream instead
     * of a single future, use `then` instead.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.future.ready
     * import futures.stream.repeat
     *
     * var x = 0
     * run {
     *     val fut = repeat(1).take(3).forEach({ item ->
     *         x += item
     *         ready(Unit)
     *     })
     *     fut
     * }
     * check(x == 3)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Fut> forEach(f: (Item) -> Fut): ForEach<SelfType, Fut, (Item) -> Fut> where Fut : Future<Unit> = assertFuture<Any?>(ForEach.new((this as SelfType), f))

    /**
     * Creates a new stream of at most `n` items of the underlying stream.
     *
     * Once `n` items have been yielded from this stream then it will always
     * return that the stream is done.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..10).take(3)
     * check(Vec.from(listOf(1, 2, 3)) == Vec.from(stream.toList()))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun take(n: Int): Take<SelfType> = assertStream<Any?>(Take.new((this as SelfType), n))

    /**
     * Creates a new stream which skips `n` items of the underlying stream.
     *
     * Once `n` items have been skipped from this stream then it will always
     * return the remaining items on this stream.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     *
     * val stream = iter(1..10).skip(5)
     * check(Vec.from(listOf(6, 7, 8, 9, 10)) == Vec.from(stream.toList()))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun skip(n: Int): Skip<SelfType> = assertStream<Any?>(Skip.new((this as SelfType), n))

    /**
     * Fuse a stream such that [`pollNext`](Stream.pollNext) will never
     * again be called once it has finished. This method can be used to turn
     * any `Stream` into a `FusedStream`.
     *
     * Normally, once a stream has returned [None] from
     * [`pollNext`](Stream.pollNext) any further calls could exhibit bad
     * behavior such as block forever, panic, never return, etc. If it is known
     * that [`pollNext`](Stream.pollNext) may be called after stream
     * has already finished, then this method can be used to ensure that it has
     * defined semantics.
     *
     * The [`pollNext`](Stream.pollNext) method of a `fuse`d stream
     * is guaranteed to return [None] after the underlying stream has
     * finished.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.executor.blockOnStream
     * import futures.stream
     * import futures.stream.pollFn
     * import futurescore.task.Poll
     *
     * var x = 0
     * val stream = pollFn({
     *     x += 1
     *     when (x) {
     *         in 0..2 -> Poll.Ready(x)
     *         3 -> Poll.Ready(null)
     *         else -> error("should not happen")
     *     }
     * }).fuse()
     * var iter = blockOnStream(stream)
     * check(1 == iter.next())
     * check(2 == iter.next())
     * check(null == iter.next())
     * check(null == iter.next())
     * // ...
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun fuse(): Fuse<SelfType> = assertStream<Any?>(Fuse.new((this as SelfType)))

    /**
     * Borrows a stream, rather than consuming it.
     *
     * This is useful to allow applying stream adaptors while still retaining
     * ownership of the original stream.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     *
     * var stream = iter(1 until 5)
     * val sum = stream.byRef().take(2).fold(0, { a, b -> a + b })
     * check(sum == 3)
     * // You can use the stream again
     * val sum1 = stream.take(2).fold(0, { a, b -> a + b })
     * check(sum1 == 7)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun byRef(): SelfType = (this as SelfType)

    /**
     * An adapter for zipping two streams together.
     *
     * The zipped stream waits for both streams to produce an item, and then
     * returns that pair. If either stream ends then the zipped stream will
     * also end.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.stream.iter
     *
     * val stream1 = iter(1..3)
     * val stream2 = iter(5..10)
     * val vec = Vec.from((stream1.zip(stream2)).toList())
     * check(Vec.from(listOf(Pair(1, 5), Pair(2, 6), Pair(3, 7))) == vec)
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <St> zip(other: St): Zip<SelfType, St> where St : Stream = assertStream<Any?>(Zip.new((this as SelfType), other))

    /**
     * Adapter for chaining two streams.
     *
     * The resulting stream emits elements from the first stream, and when
     * first stream reaches the end, emits the elements from the second stream.
     *
     * ```kotlin
     * import futures.stream
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val stream1 = iter(Vec.from(listOf(Result.Ok(10), Result.Err(false))))
     * val stream2 = iter(Vec.from(listOf(Result.Err(true), Result.Ok(20))))
     * val stream = stream1.chain(stream2)
     * val result = stream.collect()
     * check(result == Vec.from(listOf(Result.Ok(10), Result.Err(false), Result.Err(true), Result.Ok(20))))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <St> chain(other: St): Chain<SelfType, St> where St : Stream<Item> = assertStream<Any?>(Chain.new((this as SelfType), other))

    /**
     * Creates a new stream which exposes a `peek` method.
     *
     * Calling `peek` returns a reference to the next item in the stream.
     */
    @Suppress("UNCHECKED_CAST")
    public fun peekable(): Peekable<SelfType> = assertStream<Any?>(Peekable.new((this as SelfType)))

    /**
     * Do something with each item of this stream, afterwards passing it on.
     *
     * This is similar to the `Iterator.inspect` method in the standard
     * library where it allows easily inspecting each value as it passes
     * through the stream, for example to debug what's going on.
     */
    @Suppress("UNCHECKED_CAST")
    public fun inspect(f: (Item) -> Unit): Inspect<SelfType, (Item) -> Unit> = assertStream<Any?>(Inspect.new((this as SelfType), f))

    /**
     * Wrap this stream in an `Either` stream, making it the left-hand variant
     * of that `Either`.
     *
     * This can be used in combination with the `rightStream` method to write `if`
     * statements that evaluate to different streams in different branches.
     */
    public fun <B> leftStream(): Either<SelfType, B> where B : Stream<Item> = assertStream<Any?>(Either.Left(this))

    /**
     * Wrap this stream in an `Either` stream, making it the right-hand variant
     * of that `Either`.
     *
     * This can be used in combination with the `leftStream` method to write `if`
     * statements that evaluate to different streams in different branches.
     */
    public fun <B> rightStream(): Either<B, SelfType> where B : Stream<Item> = assertStream<Any?>(Either.Right(this))

    /**
     * A convenience method for calling [Stream.pollNext] on [Unpin]
     * stream types.
     */
    public fun pollNextUnpin(cx: Context): Poll<Item?> = Pin.new(this).pollNext(cx)
}

/**
 * Returns a [Future] that resolves when the next item in this stream is
 * ready.
 *
 * This is similar to the [`next`][StreamExt.next] method, but it won't
 * resolve to [None] if used on an empty [Stream]. Instead, the
 * returned future type will return `true` from
 * [`FusedFuture.isTerminated`][] when the [Stream] is empty, allowing
 * [`selectNextSome`][StreamExt.selectNextSome] to be easily used with
 * the [select] macro.
 *
 * If the future is polled after this [Stream] is empty it will panic.
 * Using the future with a [`FusedFuture`][]-aware primitive like the
 * [select] macro will prevent this.
 *
 * [FusedFuture]: futuresCore.future.FusedFuture
 * [FusedFuture.isTerminated]: futuresCore.future.FusedFuture.isTerminated
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future.ready
 * import futures.select
 * import futures.stream.FuturesUnordered
 *
 * var fut = ready(1)
 * var asyncTasks = FuturesUnordered.new()
 * var total = 0
 * while (true) {
 *     select(num, fut, total, num, asyncTasks, push, 5, num, asyncTasks, selectNextSome, total, num, complete)
 * }
 * check(total == 6)
 * ```
 */
public fun <SelfType> SelfType.selectNextSome(): SelectNextSome<SelfType> where SelfType : Stream, SelfType : FusedStream = assertFuture<Any?>(SelectNextSome.new(this))
