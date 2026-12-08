// port-lint: source stream/stream/take_until.rs
package io.github.kotlinmania.futures.util.stream.stream.takeuntil

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <Output, St, Fut> TakeUntil<St, Fut>.fmt(f: StringBuilder): Result<Unit, Error> where St : Stream, Fut : Future<Output> = run { DebugStruct(f, "TakeUntil").field("stream", this.stream).field("fut", this.fut).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <Output, St, Fut> TakeUntil.Companion.new(stream: St, fut: Fut): TakeUntil<St, Fut> where St : Stream, Fut : Future<Output> = TakeUntil(stream = stream, fut = fut, futResult = null, free = false)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <Output, St, Fut> TakeUntil<St, Fut>.getRef(): St where St : Stream, Fut : Future<Output> = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Output, St, Fut> TakeUntil<St, Fut>.getMut(): kotlin.reflect.KMutableProperty0<St> where St : Stream, Fut : Future<Output> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Output, St, Fut> TakeUntil<St, Fut>.getPinMut(): Pin<St> where St : Stream, Fut : Future<Output> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <Output, St, Fut> TakeUntil<St, Fut>.intoInner(): St where St : Stream, Fut : Future<Output> = this.stream

/**
 * Extract the stopping future out of the combinator.
 * The future is returned only if it isn't resolved yet, ie. if the stream isn't stopped yet.
 * Taking out the future means the combinator will be yielding
 * elements from the wrapped stream without ever stopping it.
 */
public fun <Output, St, Fut> TakeUntil<St, Fut>.takeFuture(): Fut? where St : Stream, Fut : Future<Output> {
    if (this.fut != null) {
        this.free = true
    }
    return this.fut.also { this.fut = null }
}

/**
 * Once the stopping future is resolved, this method can be used
 * to extract the value returned by the stopping future.
 *
 * This may be used to retrieve arbitrary data from the stopping
 * future, for example a reason why the stream was stopped.
 *
 * This method will return `None` if the future isn't resolved yet,
 * or if the result was already taken out.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future
 * import futures.future.pollFn
 * import futures.stream
 * import futures.stream.StreamExt
 * import futures.stream.iter
 * import futures.task.Poll
 *
 * val stream = iter(1..10)
 * var i = 0
 * val stopFut = pollFn({ cx ->
 *     i += 1
 *     if (i <= 5) {
 *         Poll.Pending
 *     } else {
 *         Poll.Ready("reason")
 *     }
 * })
 * var stream1 = stream.takeUntil(stopFut)
 * Vec.from(stream1.byRef().toList())
 * val result = stream1.takeResult().unwrap()
 * check(result == "reason")
 * ```
 */
public fun <Output, St, Fut> TakeUntil<St, Fut>.takeResult(): Output? where St : Stream, Fut : Future<Output> = this.futResult.also { this.futResult = null }

/**
 * Whether the stream was stopped yet by the stopping future
 * being resolved.
 */
public fun <Output, St, Fut> TakeUntil<St, Fut>.isStopped(): Boolean where St : Stream, Fut : Future<Output> = !this.free && this.fut == null

public fun <Output, St, Fut> TakeUntil<St, Fut>.pollNext(cx: Context): Poll<Item?> where St : Stream, Fut : Future<Output> {
    val thisRef = this.project()
    when (val matchVal = thisRef.fut.asMut().asPinMut()) {
        null -> {}
        else -> {
            val f = matchVal
            when (val matchVal1 = f.poll(cx)) {
                is Poll.Ready -> {
                    val (result) = matchVal1
                    thisRef.fut.set(null)
                    thisRef.futResult = result
                }
                else -> {}
            }
        }
    }
    return if (!thisRef.free && thisRef.fut == null) {
        // Future resolved, inner stream stopped
        Poll.Ready(null)
    } else {
        // Future either not resolved yet or taken out by the user
        val item = ready(thisRef.stream.pollNext(cx))
        if (item == null) {
            thisRef.fut.set(null)
        }
        Poll.Ready(item)
    }
}

public fun <Output, St, Fut> TakeUntil<St, Fut>.sizeHint(): Pair<Int, Int?> where St : Stream, Fut : Future<Output> {
    if (this.isStopped()) {
        return Pair(0, 0)
    }
    return this.stream.sizeHint()
}

public fun <Output, St, Fut> TakeUntil<St, Fut>.isTerminated(): Boolean where St : Stream, Fut : Future<Output> = this.isStopped()
