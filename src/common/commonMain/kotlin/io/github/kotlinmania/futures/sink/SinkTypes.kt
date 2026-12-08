package io.github.kotlinmania.futures.sink

import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

/**
 * A `Sink` is a value into which other values can be sent, asynchronously.
 *
 * Basic examples of sinks include the sending side of:
 *
 * - Channels
 * - Sockets
 * - Pipes
 *
 * In addition to such "primitive" sinks, it's typical to layer additional
 * functionality, such as buffering, on top of an existing sink.
 *
 * Sending to a sink is "asynchronous" in the sense that the value may not be
 * sent in its entirety immediately. Instead, values are sent in a two-phase
 * way: first by initiating a send, and then by polling for completion. This
 * two-phase setup is analogous to buffered writing in synchronous code, where
 * writes often succeed immediately, but internally are buffered and are
 * *actually* written only upon flushing.
 *
 * In addition, the `Sink` may be *full*, in which case it is not even possible
 * to start the sending process.
 *
 * As with `Future` and `Stream`, the `Sink` trait is built from a few core
 * required methods, and a host of default methods for working in a
 * higher-level way. The `Sink.sendAll` combinator is of particular
 * importance: you can use it to send an entire stream to a sink, which is
 * the simplest way to ultimately consume a stream.
 */
public interface Sink<Item, Error> {
    /**
     * Attempts to prepare the `Sink` to receive a value.
     *
     * This method must be called and return `Poll.Ready(Ok(()))` prior to
     * each call to `startSend`.
     *
     * This method returns `Poll.Ready` once the underlying sink is ready to
     * receive data. If this method returns `Poll.Pending`, the current task
     * is registered to be notified (via `cx.waker().wakeByRef()`) when `pollReady`
     * should be called again.
     *
     * In most cases, if the sink encounters an error, the sink will
     * permanently be unable to receive items.
     */
    public fun pollReady(cx: Context): Poll<Result<Unit, Error>>

    /**
     * Begin the process of sending a value to the sink.
     * Each call to this function must be preceded by a successful call to
     * `pollReady` which returned `Poll.Ready(Ok(()))`.
     *
     * As the name suggests, this method only *begins* the process of sending
     * the item. If the sink employs buffering, the item isn't fully processed
     * until the buffer is fully flushed. Since sinks are designed to work with
     * asynchronous I/O, the process of actually writing out the data to an
     * underlying object takes place asynchronously. **You *must* use
     * `pollFlush` or `pollClose` in order to guarantee completion of a
     * send**.
     *
     * Implementations of `pollReady` and `startSend` will usually involve
     * flushing behind the scenes in order to make room for new messages.
     * It is only necessary to call `pollFlush` if you need to guarantee that
     * *all* of the items placed into the `Sink` have been sent.
     *
     * In most cases, if the sink encounters an error, the sink will
     * permanently be unable to receive items.
     */
    public fun startSend(item: Item): Result<Unit, Error>

    /**
     * Flush any remaining output from this sink.
     *
     * Returns `Poll.Ready(Ok(()))` when no buffered items remain. If this
     * value is returned then it is guaranteed that all previous values sent
     * via `startSend` have been flushed.
     *
     * Returns `Poll.Pending` if there is more work left to do, in which
     * case the current task is scheduled (via `cx.waker().wakeByRef()`) to wake up when
     * `pollFlush` should be called again.
     *
     * In most cases, if the sink encounters an error, the sink will
     * permanently be unable to receive items.
     */
    public fun pollFlush(cx: Context): Poll<Result<Unit, Error>>

    /**
     * Flush any remaining output and close this sink, if necessary.
     *
     * Returns `Poll.Ready(Ok(()))` when no buffered items remain and the sink
     * has been successfully closed.
     *
     * Returns `Poll.Pending` if there is more work left to do, in which
     * case the current task is scheduled (via `cx.waker().wakeByRef()`) to wake up when
     * `pollClose` should be called again.
     *
     * If this function encounters an error, the sink should be considered to
     * have failed permanently, and no more `Sink` methods should be called.
     */
    public fun pollClose(cx: Context): Poll<Result<Unit, Error>>
}
