// port-lint: source stream/stream/filter.rs
package io.github.kotlinmania.futures.util.stream.stream.filter

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.fns.FnMut1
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

public fun <St, Fut, F> Filter<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> where St : Stream = run { DebugStruct(f, "Filter").field("stream", this.stream).field("pending_fut", this.pendingFut).field("pending_item", this.pendingItem).finish(); Result.Ok<Unit, Error>(Unit) }

// https://github.com/rust-lang/rust/issues/55058
public fun <St, Fut, F> Filter.Companion.new(stream: St, f: F): Filter<St, Fut, F> where St : Stream, F : FnMut1<Item, Fut>, Fut : Future<Boolean> = Filter(stream = stream, f = f, pendingFut = null, pendingItem = null)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, Fut, F> Filter<St, Fut, F>.getRef(): St where St : Stream, F : FnMut1<Item, Fut>, Fut : Future<Boolean> = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut, F> Filter<St, Fut, F>.getMut(): kotlin.reflect.KMutableProperty0<St> where St : Stream, F : FnMut1<Item, Fut>, Fut : Future<Boolean> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut, F> Filter<St, Fut, F>.getPinMut(): Pin<St> where St : Stream, F : FnMut1<Item, Fut>, Fut : Future<Boolean> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, Fut, F> Filter<St, Fut, F>.intoInner(): St where St : Stream, F : FnMut1<Item, Fut>, Fut : Future<Boolean> = this.stream

public fun <St, Fut> (Filter<St, Fut, (Item) -> Fut>).isTerminated(): Boolean where St : Stream, St : FusedStream, Fut : Future<Boolean> = this.pendingFut == null && this.stream.isTerminated()

// https://github.com/rust-lang/rust/issues/55058
public fun <St, Fut, F> Filter<St, Fut, F>.pollNext(cx: Context): Poll<Item?> where St : Stream, F : FnMut1<Item, Fut>, Fut : Future<Boolean> {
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
                            thisRef.pendingFut.set(thisRef.f.callMut(item))
                            thisRef.pendingItem = item
                        }
                    }
                }
                else -> {
                    val fut = matchVal1
                    val res = ready(fut.poll(cx))
                    thisRef.pendingFut.set(null)
                    if (res) {
                        return@loopBlock0 thisRef.pendingItem.take()
                    }
                    thisRef.pendingItem = null
                }
            }
        }
        error("unreachable")
    })
}

public fun <St, Fut, F> Filter<St, Fut, F>.sizeHint(): Pair<Int, Int?> where St : Stream, F : FnMut1<Item, Fut>, Fut : Future<Boolean> {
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
