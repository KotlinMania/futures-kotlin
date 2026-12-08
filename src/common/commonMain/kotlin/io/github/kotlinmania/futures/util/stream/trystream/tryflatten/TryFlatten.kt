// port-lint: source stream/try_stream/try_flatten.rs
package io.github.kotlinmania.futures.util.stream.trystream.tryflatten

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public typealias Item = Result<Ok, Error>

public fun <St> TryFlatten.Companion.new(stream: St): TryFlatten<St> where St : TryStream = TryFlatten(stream = stream, next = null)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St> TryFlatten<St>.getRef(): St where St : TryStream = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> TryFlatten<St>.getMut(): kotlin.reflect.KMutableProperty0<St> where St : TryStream {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> TryFlatten<St>.getPinMut(): Pin<St> where St : TryStream = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St> TryFlatten<St>.intoInner(): St where St : TryStream = this.stream

public fun <St> TryFlatten<St>.isTerminated(): Boolean where St : TryStream, St : FusedStream = this.next == null && this.stream.isTerminated()

public fun <St> TryFlatten<St>.pollNext(cx: Context): Poll<Result<Ok, Error>?> where St : TryStream {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.next.asMut().asPinMut()) {
                null -> {
                    when (val matchVal = ready(when (val tryResult = thisRef.stream.asMut().tryPollNext(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })) {
                        null -> {
                            return@loopBlock0 null
                        }
                        else -> {
                            val s = matchVal
                            thisRef.next.set(s)
                        }
                    }
                }
                else -> {
                    val s1 = matchVal1
                    when (val matchVal2 = ready(when (val tryResult = s1.tryPollNext(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })) {
                        null -> {
                            thisRef.next.set(null)
                        }
                        else -> {
                            val item = matchVal2
                            return@loopBlock0 ok(item)
                        }
                    }
                }
            }
        }
        error("unreachable")
    })
}
