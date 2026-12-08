// port-lint: source stream/try_stream/or_else.rs
package io.github.kotlinmania.futures.util.stream.trystream.orelse

import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.convert.num.from
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.saturatingAdd
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public typealias Item<St, Fut> = Result<St.Ok, Fut.Error>

public fun <St, Fut, F> OrElse<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "OrElse").field("stream", this.stream).field("future", this.future).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut> OrElse.Companion.new(stream: St, f: (Error) -> Fut): OrElse<St, Fut, (Error) -> Fut> where St : TryStream, Fut : TryFuture<Ok> = OrElse(stream = stream, future = null, f = f)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, Fut> (OrElse<St, Fut, (Error) -> Fut>).getRef(): St where St : TryStream, Fut : TryFuture<Ok> = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut> (OrElse<St, Fut, (Error) -> Fut>).getMut(): kotlin.reflect.KMutableProperty0<St> where St : TryStream, Fut : TryFuture<Ok> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut> (OrElse<St, Fut, (Error) -> Fut>).getPinMut(): Pin<St> where St : TryStream, Fut : TryFuture<Ok> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, Fut> (OrElse<St, Fut, (Error) -> Fut>).intoInner(): St where St : TryStream, Fut : TryFuture<Ok> = this.stream

public fun <St, Fut> (OrElse<St, Fut, (Error) -> Fut>).pollNext(cx: Context): Poll<Result<Ok, Error>?> where St : TryStream, Fut : TryFuture<Ok> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.future.asMut().asPinMut()) {
                null -> {
                    when (val matchVal = ready(thisRef.stream.asMut().tryPollNext(cx))) {
                        is Result.Ok -> {
                            val item = matchVal.okValue()
                            return@loopBlock0 ok(item)
                        }
                        is Result.Err -> {
                            val e = matchVal.errValue()
                            thisRef.future.set((thisRef.f)(e))
                        }
                        null -> { return@loopBlock0 null }
                    }
                }
                else -> {
                    val fut = matchVal1
                    val item1 = ready(fut.tryPoll(cx))
                    thisRef.future.set(null)
                    return@loopBlock0 item1
                }
            }
        }
        error("unreachable")
    })
}

public fun <St, Fut> (OrElse<St, Fut, (Error) -> Fut>).sizeHint(): Pair<Int, Int?> where St : TryStream, Fut : TryFuture<Ok> {
    val futureLen = Int.from(this.future != null)
    val (lower, upper) = this.stream.sizeHint()
    val lower1 = lower.saturatingAdd(futureLen)
    val upper1 =
        when (upper) {
            null -> null
            else -> {
                val x = upper
                x.checkedAdd(futureLen)
            }
        }
    return Pair(lower1, upper1)
}

public fun <St, Fut> (OrElse<St, Fut, (Error) -> Fut>).isTerminated(): Boolean where St : TryStream, St : FusedStream, Fut : TryFuture<Ok> = this.future == null && this.stream.isTerminated()
