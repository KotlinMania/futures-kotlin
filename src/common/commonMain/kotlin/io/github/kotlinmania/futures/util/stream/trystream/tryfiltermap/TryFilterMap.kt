// port-lint: source stream/try_stream/try_filter_map.rs
package io.github.kotlinmania.futures.util.stream.trystream.tryfiltermap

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
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public typealias Item<St, T> = Result<T, St.Error>

public fun <St, Fut, F> TryFilterMap<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "TryFilterMap").field("stream", this.stream).field("pending", this.pending).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut, F> TryFilterMap.Companion.new(stream: St, f: F): TryFilterMap<St, Fut, F> = TryFilterMap(stream = stream, f = f, pending = null)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, Fut, F> TryFilterMap<St, Fut, F>.getRef(): St = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut, F> TryFilterMap<St, Fut, F>.getMut(): kotlin.reflect.KMutableProperty0<St> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut, F> TryFilterMap<St, Fut, F>.getPinMut(): Pin<St> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, Fut, F> TryFilterMap<St, Fut, F>.intoInner(): St = this.stream

public fun <St, Fut, T> (TryFilterMap<St, Fut, (Ok) -> Fut>).isTerminated(): Boolean where St : TryStream, St : FusedStream, Fut : TryFuture<T?, Error> = this.pending == null && this.stream.isTerminated()

public fun <St, Fut, T> (TryFilterMap<St, Fut, (Ok) -> Fut>).pollNext(cx: Context): Poll<Result<T, Error>?> where St : TryStream, Fut : TryFuture<T?, Error> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.pending.asMut().asPinMut()) {
                null -> {
                    when (val matchVal = ready(when (val tryResult = thisRef.stream.asMut().tryPollNext(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })) {
                        null -> {
                            // The stream is done
                            return@loopBlock0 null
                        }
                        else -> {
                            val item = matchVal
                            // No item in progress, but the stream is still going
                            thisRef.pending.set((thisRef.f)(item))
                        }
                    }
                }
                else -> {
                    val p = matchVal1
                    // We have an item in progress, poll that until it's done
                    val res = ready(p.tryPoll(cx))
                    thisRef.pending.set(null)
                    val item1 = when (val tryResult = res) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                    if (item1 != null) {
                        return@loopBlock0 item1.map({ Result.Ok(it) })
                    }
                }
            }
        }
        error("unreachable")
    })
}

public fun <St, Fut, T> (TryFilterMap<St, Fut, (Ok) -> Fut>).sizeHint(): Pair<Int, Int?> where St : TryStream, Fut : TryFuture<T?, Error> {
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
