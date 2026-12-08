// port-lint: source stream/try_stream/try_take_while.rs
package io.github.kotlinmania.futures.util.stream.trystream.trytakewhile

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

public typealias Item<St> = Result<St.Ok, St.Error>

public fun <St, Fut, F> TryTakeWhile<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> where St : TryStream = run { DebugStruct(f, "TryTakeWhile").field("stream", this.stream).field("pending_fut", this.pendingFut).field("pending_item", this.pendingItem).field("done_taking", this.doneTaking).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut> TryTakeWhile.Companion.new(stream: St, f: (Ok) -> Fut): TryTakeWhile<St, Fut, (Ok) -> Fut> where St : TryStream, Fut : TryFuture<Boolean, Error> = TryTakeWhile(stream = stream, f = f, pendingFut = null, pendingItem = null, doneTaking = false)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, Fut> (TryTakeWhile<St, Fut, (Ok) -> Fut>).getRef(): St where St : TryStream, Fut : TryFuture<Boolean, Error> = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut> (TryTakeWhile<St, Fut, (Ok) -> Fut>).getMut(): kotlin.reflect.KMutableProperty0<St> where St : TryStream, Fut : TryFuture<Boolean, Error> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fut> (TryTakeWhile<St, Fut, (Ok) -> Fut>).getPinMut(): Pin<St> where St : TryStream, Fut : TryFuture<Boolean, Error> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, Fut> (TryTakeWhile<St, Fut, (Ok) -> Fut>).intoInner(): St where St : TryStream, Fut : TryFuture<Boolean, Error> = this.stream

public fun <St, Fut> (TryTakeWhile<St, Fut, (Ok) -> Fut>).pollNext(cx: Context): Poll<Result<Ok, Error>?> where St : TryStream, Fut : TryFuture<Boolean, Error> {
    val thisRef = this.project()
    if (thisRef.doneTaking) {
        return Poll.Ready(null)
    }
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
                    val res = ready(fut.tryPoll(cx))
                    thisRef.pendingFut.set(null)
                    val take = when (val tryResult = res) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                    val item1 = thisRef.pendingItem.take()
                    if (take) {
                        return@loopBlock0 item1.map({ Result.Ok(it) })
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

public fun <St, Fut> (TryTakeWhile<St, Fut, (Ok) -> Fut>).sizeHint(): Pair<Int, Int?> where St : TryStream, Fut : TryFuture<Boolean, Error> {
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

public fun <St, Fut> (TryTakeWhile<St, Fut, (Ok) -> Fut>).isTerminated(): Boolean where St : TryStream, St : FusedStream, Fut : TryFuture<Boolean, Error> = this.doneTaking || this.pendingItem == null && this.stream.isTerminated()
