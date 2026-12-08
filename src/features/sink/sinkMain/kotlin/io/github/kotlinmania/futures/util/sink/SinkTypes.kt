package io.github.kotlinmania.futures.util.sink

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.assertFuture
import io.github.kotlinmania.futures.util.future.either.Either
import io.github.kotlinmania.futures.util.sink.close.Close
import io.github.kotlinmania.futures.util.sink.errinto.SinkErrInto
import io.github.kotlinmania.futures.util.sink.fanout.Fanout
import io.github.kotlinmania.futures.util.sink.feed.Feed
import io.github.kotlinmania.futures.util.sink.flush.Flush
import io.github.kotlinmania.futures.util.sink.maperr.SinkMapErr
import io.github.kotlinmania.futures.util.sink.send.Send
import io.github.kotlinmania.futures.util.sink.sendall.SendAll
import io.github.kotlinmania.futures.util.sink.with.With
import io.github.kotlinmania.futures.util.sink.with.new
import io.github.kotlinmania.futures.util.sink.withflatmap.WithFlatMap
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * An extension trait for `Sink`s that provides a variety of convenient
 * combinator functions.
 */
public interface SinkExt<Item, T> : Sink<Item> {
    /**
     * Composes a function *in front of* the sink.
     *
     * This adapter produces a new sink that passes each value through the
     * given function `f` before sending it to `self`.
     *
     * To process each value, `f` produces a *future*, which is then polled to
     * completion before passing its result down to the underlying sink. If the
     * future produces an error, that error is returned by the new sink.
     *
     * Note that this function consumes the given sink, returning a wrapped
     * version, much like `Iterator.map`.
     */
    @Suppress("UNCHECKED_CAST")
    public fun <U, Fut, E> with(f: (U) -> Fut): With<T, Item, U, Fut, (U) -> Fut> where Fut : Future<Result<Item, E>> = assertSink<Any?>(With.new((this as T), f))

    /**
     * Composes a function *in front of* the sink.
     *
     * This adapter produces a new sink that passes each value through the
     * given function `f` before sending it to `self`.
     *
     * To process each value, `f` produces a *stream*, of which each value
     * is passed to the underlying sink. A new value will not be accepted until
     * the stream has been drained
     *
     * Note that this function consumes the given sink, returning a wrapped
     * version, much like `Iterator.flatMap`.
     *
     * # Examples
     *
     * ```kotlin
     * import futures.channel.mpsc.channel
     * import futures.stream.iter
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val (tx, rx) = channel(5)
     * var tx1 = tx.withFlatMap({ x ->
     *     iter(Vec.fromElem(Result.Ok(42), (x).toInt()))
     * })
     * tx1.send(5).unwrap()
     * drop(tx1)
     * val received: Vec<Int, Global> = Vec.from(rx.toList())
     * check(received == Vec.from(listOf(42, 42, 42, 42, 42)))
     * ```
     */
    @Suppress("UNCHECKED_CAST")
    public fun <U, St> withFlatMap(f: (U) -> St): WithFlatMap<T, Item, U, St, (U) -> St> where St : Stream<Result<Item, Error>> = assertSink<Any?>(WithFlatMap.new((this as T), f))

    /**
     * Transforms the error returned by the sink.
     */
    @Suppress("UNCHECKED_CAST")
    public fun <E> sinkMapErr(f: (Error) -> E): SinkMapErr<T, (Error) -> E> = assertSink<Any?>(SinkMapErr.new((this as T), f))

    /**
     * Map this sink's error to a different error type using the `Into` trait.
     *
     * If wanting to map errors of a `Sink + Stream`, use `.sinkErrInto().errInto()`.
     */
    @Suppress("UNCHECKED_CAST")
    public fun <E> sinkErrInto(): SinkErrInto<T, Item, E> = assertSink<Any?>(SinkErrInto.new((this as T)))

    /**
     * Close the sink.
     */
    @Suppress("UNCHECKED_CAST")
    public fun close(): Close<T, Item> = assertFuture<Any?>(Close.new((this as T)))

    /**
     * Fanout items to multiple sinks.
     *
     * This adapter clones each incoming item and forwards it to both this as well as
     * the other sink at the same time.
     */
    @Suppress("UNCHECKED_CAST")
    public fun <Si> fanout(other: Si): Fanout<T, Si> where Si : Sink<Item, Error> = assertSink<Any?>(Fanout.new((this as T), other))

    /**
     * Flush the sink, processing all pending items.
     *
     * This adapter is intended to be used when you want to stop sending to the sink
     * until all current requests are processed.
     */
    @Suppress("UNCHECKED_CAST")
    public fun flush(): Flush<T, Item> = assertFuture<Any?>(Flush.new((this as T)))

    /**
     * A future that completes after the given item has been fully processed
     * into the sink, including flushing.
     *
     * Note that, **because of the flushing requirement, it is usually better
     * to batch together items to send via `feed` or `sendAll`,
     * rather than flushing between each item.**
     */
    @Suppress("UNCHECKED_CAST")
    public fun send(item: Item): Send<T, Item> = assertFuture<Any?>(Send.new((this as T), item))

    /**
     * A future that completes after the given item has been received
     * by the sink.
     *
     * Unlike `send`, the returned future does not flush the sink.
     * It is the caller's responsibility to ensure all pending items
     * are processed, which can be done via `flush` or `close`.
     */
    @Suppress("UNCHECKED_CAST")
    public fun feed(item: Item): Feed<T, Item> = assertFuture<Any?>(Feed.new((this as T), item))

    /**
     * A future that completes after the given stream has been fully processed
     * into the sink, including flushing.
     *
     * This future will drive the stream to keep producing items until it is
     * exhausted, sending each item to the sink. It will complete once both the
     * stream is exhausted, the sink has received all items, and the sink has
     * been flushed. Note that the sink is **not** closed. If the stream produces
     * an error, that error will be returned by this future without flushing the sink.
     *
     * Doing `sink.sendAll(stream)` is roughly equivalent to
     * `stream.forward(sink)`. The returned future will exhaust all items from
     * `stream` and send them to `self`.
     */
    @Suppress("UNCHECKED_CAST")
    public fun <St> sendAll(stream: St): SendAll<T, St> where St : TryStream<Item, Error>, St : Stream {
        // Note: type mismatch resolving `<St as Stream>.Item == std.result.Result<Item, <Self as futuresSink.Sink<Item >>.Error>`
        // assertFuture::<Result<(), Self.Error>, _>(SendAll.new(self, stream))
        return SendAll.new((this as T), stream)
    }

    /**
     * Wrap this sink in an `Either` sink, making it the left-hand variant
     * of that `Either`.
     *
     * This can be used in combination with the `rightSink` method to write `if`
     * statements that evaluate to different streams in different branches.
     */
    public fun <Si2> leftSink(): Either<T, Si2> where Si2 : Sink<Item, Error> = assertSink<Any?>(Either.Left(this))

    /**
     * Wrap this stream in an `Either` stream, making it the right-hand variant
     * of that `Either`.
     *
     * This can be used in combination with the `leftSink` method to write `if`
     * statements that evaluate to different streams in different branches.
     */
    public fun <Si1> rightSink(): Either<Si1, T> where Si1 : Sink<Item, Error> = assertSink<Any?>(Either.Right(this))

    /**
     * A convenience method for calling [Sink.pollReady] on [Unpin]
     * sink types.
     */
    public fun pollReadyUnpin(cx: Context): Poll<Result<Unit, Error>> = Pin.new(this).pollReady(cx)

    /**
     * A convenience method for calling [Sink.startSend] on [Unpin]
     * sink types.
     */
    public fun startSendUnpin(item: Item): Result<Unit, Error> = Pin.new(this).startSend(item)

    /**
     * A convenience method for calling [Sink.pollFlush] on [Unpin]
     * sink types.
     */
    public fun pollFlushUnpin(cx: Context): Poll<Result<Unit, Error>> = Pin.new(this).pollFlush(cx)

    /**
     * A convenience method for calling [Sink.pollClose] on [Unpin]
     * sink types.
     */
    public fun pollCloseUnpin(cx: Context): Poll<Result<Unit, Error>> = Pin.new(this).pollClose(cx)
}
