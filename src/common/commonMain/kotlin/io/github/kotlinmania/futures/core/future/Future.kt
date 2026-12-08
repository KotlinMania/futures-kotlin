// port-lint: source future.rs
package io.github.kotlinmania.futures.core.future

import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

// Futures.

/**
 * A future which tracks whether or not the underlying future
 * should no longer be polled.
 *
 * `isTerminated` will return `true` if a future should no longer be polled.
 * Usually, this state occurs after `poll` (or `tryPoll`) returned
 * `Poll.Ready`. However, `isTerminated` may also return `true` if a future
 * has become inactive and can no longer make progress and should be ignored
 * or dropped rather than being `poll`ed again.
 */
public interface FusedFuture : Future<Any?> {
    /**
     * Returns `true` if the underlying future should no longer be polled.
     */
    public fun isTerminated(): Boolean
}

public fun <P> Pin<P>.isTerminated(): Boolean = this.isTerminated()

public interface Sealed

/**
 * A convenience for futures that return `Result` values that includes
 * a variety of adapters tailored to such futures.
 */
public interface TryFuture<Ok, Error> : Future<Any?> {
    /**
     * Poll this `TryFuture` as if it were a `Future`.
     *
     * This method is a stopgap for a compiler limitation that prevents us from
     * directly inheriting from the `Future` trait; in the future it won't be
     * needed.
     */
    public fun tryPoll(cx: Context): Poll<Result<Ok, Error>>
}

public fun <F, T, E> F.tryPoll(cx: Context): Poll<Output> where F : Future<Result<T, E>> = this.poll(cx)
