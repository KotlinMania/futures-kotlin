// port-lint: source stream.rs
package io.github.kotlinmania.futures.core.stream

import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

// Asynchronous streams.

/**
 * A stream of values produced asynchronously.
 *
 * If `Future<Output = T>` is an asynchronous version of `T`, then `Stream<Item
 * = T>`is an asynchronous version of`Iterator<Item = T>`. A stream
 * represents a sequence of value-producing events that occur asynchronously to
 * the caller.
 *
 * The trait is modeled after `Future`, but allows `pollNext` to be called
 * even after a value has been produced, yielding `None` once the stream has
 * been fully exhausted.
 */
public interface Stream<Item> {
    /**
     * Attempt to pull out the next value of this stream, registering the
     * current task for wakeup if the value is not yet available, and returning
     * `None` if the stream is exhausted.
     *
     * # Return value
     *
     * There are several possible return values, each indicating a distinct
     * stream state:
     *
     * - `Poll.Pending` means that this stream's next value is not ready
     *   yet. Implementations will ensure that the current task will be notified
     *   when the next value may be ready.
     *
     * - `Poll.Ready(Some(val))` means that the stream has successfully
     *   produced a value, `val`, and may produce further values on subsequent
     *   `pollNext` calls.
     *
     * - `Poll.Ready(None)` means that the stream has terminated, and
     *   `pollNext` should not be invoked again.
     *
     * # Panics
     *
     * Once a stream has finished (returned `Ready(None)` from `pollNext`), calling its
     * `pollNext` method again may panic, block forever, or cause other kinds of
     * problems; the `Stream` trait places no requirements on the effects of
     * such a call. However, as the `pollNext` method is not marked `unchecked`,
     * Rust's usual rules apply: calls must never cause undefined behavior
     * (memory corruption, incorrect use of `unchecked` functions, or the like),
     * regardless of the stream's state.
     *
     * If this is difficult to guard against then the [fuse] adapter can be used
     * to ensure that `pollNext` always returns `Ready(None)` in subsequent
     * calls.
     *
     * [fuse]: https://docs.rs/futures/0.3/futures/stream/trait.StreamExt.html#method.fuse
     */
    public fun pollNext(cx: Context): Poll<Item?>

    /**
     * Returns the bounds on the remaining length of the stream.
     *
     * Specifically, `sizeHint()` returns a tuple where the first element
     * is the lower bound, and the second element is the upper bound.
     *
     * The second half of the tuple that is returned is an [Option]`<`[usize]`>`.
     * A [None] here means that either there is no known upper bound, or the
     * upper bound is larger than [usize].
     *
     * # Implementation notes
     *
     * It is not enforced that a stream implementation yields the declared
     * number of elements. A buggy stream may yield less than the lower bound
     * or more than the upper bound of elements.
     *
     * `sizeHint()` is primarily intended to be used for optimizations such as
     * reserving space for the elements of the stream, but must not be
     * trusted to e.g., omit bounds checks in unchecked code. An incorrect
     * implementation of `sizeHint()` should not lead to memory safety
     * violations.
     *
     * That said, the implementation should provide a correct estimation,
     * because otherwise it would be a violation of the trait's protocol.
     *
     * The default implementation returns `(0,`[None]`)` which is correct for any
     * stream.
     */
    public fun sizeHint(): Pair<Int, Int?> = Pair(0, null)
}

public fun <Item, P> Pin<P>.pollNext(cx: Context): Poll<Item?> = this.getMut().pollNext(cx)

public fun <Item, P> Pin<P>.sizeHint(): Pair<Int, Int?> = this.sizeHint()

/**
 * A stream which tracks whether or not the underlying stream
 * should no longer be polled.
 *
 * `isTerminated` will return `true` if a future should no longer be polled.
 * Usually, this state occurs after `pollNext` (or `tryPollNext`) returned
 * `Poll.Ready(None)`. However, `isTerminated` may also return `true` if a
 * stream has become inactive and can no longer make progress and should be
 * ignored or dropped rather than being polled again.
 */
public interface FusedStream<Item> : Stream<Item> {
    /**
     * Returns `true` if the stream should no longer be polled.
     */
    public fun isTerminated(): Boolean
}

public fun <Item, P> Pin<P>.isTerminated(): Boolean = this.isTerminated()

public interface Sealed

/**
 * A convenience for streams that return `Result` values that includes
 * a variety of adapters tailored to such futures.
 */
public interface TryStream<Ok, Error, Item> : Stream<Item> {
    /**
     * Poll this `TryStream` as if it were a `Stream`.
     *
     * This method is a stopgap for a compiler limitation that prevents us from
     * directly inheriting from the `Stream` trait; in the future it won't be
     * needed.
     */
    public fun tryPollNext(cx: Context): Poll<Result<Ok, Error>?>
}

public fun <S, T, E> S.tryPollNext(cx: Context): Poll<Result<T, E>?> where S : Stream<Result<T, E>> = this.pollNext(cx)
