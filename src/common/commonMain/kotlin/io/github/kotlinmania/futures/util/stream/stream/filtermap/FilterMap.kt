// port-lint: source stream/stream/filter_map.rs
package io.github.kotlinmania.futures.util.stream.stream.filtermap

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

public fun <St, Fut, F> FilterMap<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "FilterMap").field("stream", this.stream).field("pending", this.pending).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <Output, St, Fut> FilterMap.Companion.new(stream: St, f: (Item) -> Fut): FilterMap<St, Fut, (Item) -> Fut> where St : Stream, Fut : Future<Output> = FilterMap(stream = stream, f = f, pending = null)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <Output, St, Fut> (FilterMap<St, Fut, (Item) -> Fut>).getRef(): St where St : Stream, Fut : Future<Output> = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Output, St, Fut> (FilterMap<St, Fut, (Item) -> Fut>).getMut(): kotlin.reflect.KMutableProperty0<St> where St : Stream, Fut : Future<Output> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <Output, St, Fut> (FilterMap<St, Fut, (Item) -> Fut>).getPinMut(): Pin<St> where St : Stream, Fut : Future<Output> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <Output, St, Fut> (FilterMap<St, Fut, (Item) -> Fut>).intoInner(): St where St : Stream, Fut : Future<Output> = this.stream

public fun <St, Fut, F, T> FilterMap<St, Fut, F>.isTerminated(): Boolean where St : Stream, St : FusedStream, F : FnMut1<Item, Fut>, Fut : Future<T?> = this.pending == null && this.stream.isTerminated()

public fun <St, Fut, F, T> FilterMap<St, Fut, F>.pollNext(cx: Context): Poll<T?> where St : Stream, F : FnMut1<Item, Fut>, Fut : Future<T?> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.pending.asMut().asPinMut()) {
                null -> {
                    when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
                        null -> {
                            // The stream is done
                            return@loopBlock0 null
                        }
                        else -> {
                            val item = matchVal
                            // No item in progress, but the stream is still going
                            thisRef.pending.set(thisRef.f.callMut(item))
                        }
                    }
                }
                else -> {
                    val p = matchVal1
                    // We have an item in progress, poll that until it's done
                    val item1 = ready(p.poll(cx))
                    thisRef.pending.set(null)
                    if (item1 != null) {
                        return@loopBlock0 item1
                    }
                }
            }
        }
        error("unreachable")
    })
}

public fun <St, Fut, F, T> FilterMap<St, Fut, F>.sizeHint(): Pair<Int, Int?> where St : Stream, F : FnMut1<Item, Fut>, Fut : Future<T?> {
    val pendingLen = Int.from(this.pending != null)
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
