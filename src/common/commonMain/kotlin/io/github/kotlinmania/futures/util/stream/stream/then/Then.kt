// port-lint: source stream/stream/then.rs
package io.github.kotlinmania.futures.util.stream.stream.then

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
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

public fun <St, Fut, F> Then<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Then").field("stream", this.stream).field("future", this.future).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut> Then.Companion.new(stream: St, f: (Item) -> Fut): Then<St, Fut, (Item) -> Fut> where St : Stream = Then(stream = stream, future = null, f = f)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, Fut> (Then<St, Fut, (Item) -> Fut>).getRef(): St where St : Stream = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut> (Then<St, Fut, (Item) -> Fut>).getMut(): kotlin.reflect.KMutableProperty0<St> where St : Stream {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut> (Then<St, Fut, (Item) -> Fut>).getPinMut(): Pin<St> where St : Stream = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, Fut> (Then<St, Fut, (Item) -> Fut>).intoInner(): St where St : Stream = this.stream

public fun <Output, St, Fut> (Then<St, Fut, (Item) -> Fut>).isTerminated(): Boolean where St : FusedStream, Fut : Future<Output> = this.future == null && this.stream.isTerminated()

public fun <Output, St, Fut> (Then<St, Fut, (Item) -> Fut>).pollNext(cx: Context): Poll<Output?> where St : Stream, Fut : Future<Output> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.future.asMut().asPinMut()) {
                null -> {
                    when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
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
                    val item1 = ready(fut.poll(cx))
                    thisRef.future.set(null)
                    return@loopBlock0 item1
                }
            }
        }
        error("unreachable")
    })
}

public fun <Output, St, Fut> (Then<St, Fut, (Item) -> Fut>).sizeHint(): Pair<Int, Int?> where St : Stream, Fut : Future<Output> {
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
