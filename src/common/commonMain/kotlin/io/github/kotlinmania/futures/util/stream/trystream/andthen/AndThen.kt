// port-lint: source stream/try_stream/and_then.rs
package io.github.kotlinmania.futures.util.stream.trystream.andthen

import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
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

public typealias Item<St, Fut> = Result<Fut.Ok, St.Error>

public fun <St, Fut, F> AndThen<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "AndThen").field("stream", this.stream).field("future", this.future).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut> AndThen.Companion.new(stream: St, f: (Ok) -> Fut): AndThen<St, Fut, (Ok) -> Fut> where St : TryStream, Fut : TryFuture<Error> = AndThen(stream = stream, future = null, f = f)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, Fut> (AndThen<St, Fut, (Ok) -> Fut>).getRef(): St where St : TryStream, Fut : TryFuture<Error> = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut> (AndThen<St, Fut, (Ok) -> Fut>).getMut(): kotlin.reflect.KMutableProperty0<St> where St : TryStream, Fut : TryFuture<Error> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut> (AndThen<St, Fut, (Ok) -> Fut>).getPinMut(): Pin<St> where St : TryStream, Fut : TryFuture<Error> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, Fut> (AndThen<St, Fut, (Ok) -> Fut>).intoInner(): St where St : TryStream, Fut : TryFuture<Error> = this.stream

public fun <St, Fut> (AndThen<St, Fut, (Ok) -> Fut>).pollNext(cx: Context): Poll<Result<Ok, Error>?> where St : TryStream, Fut : TryFuture<Error> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.future.asMut().asPinMut()) {
                null -> {
                    when (val matchVal = ready(when (val tryResult = thisRef.stream.asMut().tryPollNext(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })) {
                        null -> {
                            return@loopBlock0 null
                        }
                        else -> {
                            val item = matchVal
                            thisRef.future.set((thisRef.f)(item))
                        }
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

public fun <St, Fut> (AndThen<St, Fut, (Ok) -> Fut>).sizeHint(): Pair<Int, Int?> where St : TryStream, Fut : TryFuture<Error> {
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

public fun <St, Fut> (AndThen<St, Fut, (Ok) -> Fut>).isTerminated(): Boolean where St : TryStream, St : FusedStream, Fut : TryFuture<Error> = this.future == null && this.stream.isTerminated()
