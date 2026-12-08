// port-lint: source stream/try_stream/try_filter.rs
package io.github.kotlinmania.futures.util.stream.trystream.tryfilter

import io.github.kotlinmania.futures.core.future.Future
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

public typealias Item<St> = Result<St.Ok, St.Error>

public fun <St, Fut, F> TryFilter<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> where St : TryStream = run { DebugStruct(f, "TryFilter").field("stream", this.stream).field("pending_fut", this.pendingFut).field("pending_item", this.pendingItem).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut, F> TryFilter.Companion.new(stream: St, f: F): TryFilter<St, Fut, F> where St : TryStream = TryFilter(stream = stream, f = f, pendingFut = null, pendingItem = null)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, Fut, F> TryFilter<St, Fut, F>.getRef(): St where St : TryStream = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut, F> TryFilter<St, Fut, F>.getMut(): kotlin.reflect.KMutableProperty0<St> where St : TryStream {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut, F> TryFilter<St, Fut, F>.getPinMut(): Pin<St> where St : TryStream = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, Fut, F> TryFilter<St, Fut, F>.intoInner(): St where St : TryStream = this.stream

public fun <St, Fut> (TryFilter<St, Fut, (Ok) -> Fut>).isTerminated(): Boolean where St : TryStream, St : FusedStream, Fut : Future<Boolean> = this.pendingFut == null && this.stream.isTerminated()

public fun <St, Fut> (TryFilter<St, Fut, (Ok) -> Fut>).pollNext(cx: Context): Poll<Result<Ok, Error>?> where St : TryStream, Fut : Future<Boolean> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.pendingFut.asMut().asPinMut()) {
                null -> {
                    when (val matchVal = ready(when (val tryResult = thisRef.stream.asMut().tryPollNext(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })) {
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
                    val res = ready(fut.poll(cx))
                    thisRef.pendingFut.set(null)
                    if (res) {
                        return@loopBlock0 thisRef.pendingItem.take()?.let({ Result.Ok(it) })
                    }
                    thisRef.pendingItem = null
                }
            }
        }
        error("unreachable")
    })
}

public fun <St, Fut> (TryFilter<St, Fut, (Ok) -> Fut>).sizeHint(): Pair<Int, Int?> where St : TryStream, Fut : Future<Boolean> {
    val pendingLen = Int.from(this.pendingFut != null)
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
