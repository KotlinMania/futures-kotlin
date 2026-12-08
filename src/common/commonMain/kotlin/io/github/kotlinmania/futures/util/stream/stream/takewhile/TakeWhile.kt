// port-lint: source stream/stream/take_while.rs
package io.github.kotlinmania.futures.util.stream.stream.takewhile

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
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <St, Fut, F> TakeWhile<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> where St : Stream = run { DebugStruct(f, "TakeWhile").field("stream", this.stream).field("pending_fut", this.pendingFut).field("pending_item", this.pendingItem).field("done_taking", this.doneTaking).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut> TakeWhile.Companion.new(stream: St, f: (Item) -> Fut): TakeWhile<St, Fut, (Item) -> Fut> where St : Stream, Fut : Future<Boolean> = TakeWhile(stream = stream, f = f, pendingFut = null, pendingItem = null, doneTaking = false)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, Fut> (TakeWhile<St, Fut, (Item) -> Fut>).getRef(): St where St : Stream, Fut : Future<Boolean> = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut> (TakeWhile<St, Fut, (Item) -> Fut>).getMut(): kotlin.reflect.KMutableProperty0<St> where St : Stream, Fut : Future<Boolean> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut> (TakeWhile<St, Fut, (Item) -> Fut>).getPinMut(): Pin<St> where St : Stream, Fut : Future<Boolean> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, Fut> (TakeWhile<St, Fut, (Item) -> Fut>).intoInner(): St where St : Stream, Fut : Future<Boolean> = this.stream

public fun <St, Fut> (TakeWhile<St, Fut, (Item) -> Fut>).pollNext(cx: Context): Poll<Item?> where St : Stream, Fut : Future<Boolean> {
    if (this.doneTaking) {
        return Poll.Ready(null)
    }
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.pendingFut.asMut().asPinMut()) {
                null -> {
                    when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
                        null -> {
                            return@loopBlock0 null
                        }
                        else -> {
                            val item = matchVal
                            thisRef.pendingFut.set((thisRef.f)(item))
                            thisRef.pendingItem = item
                        }
                    }
                }
                else -> {
                    val fut = matchVal1
                    val take = ready(fut.poll(cx))
                    val item1 = thisRef.pendingItem.take()
                    thisRef.pendingFut.set(null)
                    if (take) {
                        return@loopBlock0 item1
                    } else {
                        thisRef.doneTaking = true
                        return@loopBlock0 null
                    }
                }
            }
        }
        error("unreachable")
    })
}

public fun <St, Fut> (TakeWhile<St, Fut, (Item) -> Fut>).sizeHint(): Pair<Int, Int?> where St : Stream, Fut : Future<Boolean> {
    if (this.doneTaking) {
        return Pair(0, 0)
    }
    val pendingLen = Int.from(this.pendingItem != null)
    val (_, upper) = this.stream.sizeHint()
    val upper1 =
        when (upper) {
            null -> null
            else -> {
                val x = upper
                x.checkedAdd(pendingLen)
            }
        }
    return Pair(0, upper1)
    // can't know a lower bound, due to the predicate
}

public fun <St, Fut> (TakeWhile<St, Fut, (Item) -> Fut>).isTerminated(): Boolean where St : FusedStream, Fut : Future<Boolean> = this.doneTaking || this.pendingItem == null && this.stream.isTerminated()
