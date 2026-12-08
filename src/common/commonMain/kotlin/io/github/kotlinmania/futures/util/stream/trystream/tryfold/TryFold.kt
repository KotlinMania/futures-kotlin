// port-lint: source stream/try_stream/try_fold.rs
package io.github.kotlinmania.futures.util.stream.trystream.tryfold

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.result.Result

public fun <St, Fut, T, F> TryFold<St, Fut, T, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "TryFold").field("stream", this.stream).field("accum", this.accum).field("future", this.future).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut, T> TryFold.Companion.new(stream: St, f: (T, Ok) -> Fut, t: T): TryFold<St, Fut, T, (T, Ok) -> Fut> where St : TryStream, Fut : TryFuture<T, Error> = TryFold(stream = stream, f = f, accum = t, future = null)

public fun <St, Fut, T> (TryFold<St, Fut, T, (T, Ok) -> Fut>).isTerminated(): Boolean where St : TryStream, Fut : TryFuture<T, Error> = this.accum == null && this.future == null

public fun <St, Fut, T> (TryFold<St, Fut, T, (T, Ok) -> Fut>).poll(cx: Context): Poll<Result<T, Error>> where St : TryStream, Fut : TryFuture<T, Error> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal = thisRef.future.asMut().asPinMut()) {
                null -> {
                    if (thisRef.accum != null) {
                        // we're waiting on a new item from the stream
                        val res = ready(thisRef.stream.asMut().tryPollNext(cx))
                        val a = thisRef.accum.take()!!
                        when (res) {
                            is Result.Ok -> {
                                val item = res.okValue()
                                thisRef.future.set((thisRef.f)(a, item))
                            }
                            is Result.Err -> {
                                val e = res.errValue()
                                return@loopBlock0 err(e)
                            }
                            null -> { return@loopBlock0 ok(a) }
                        }
                    } else {
                        error("Fold polled after completion")
                    }
                }
                else -> {
                    val fut = matchVal
                    // we're currently processing a future to produce a new accum value
                    val res1 = ready(fut.tryPoll(cx))
                    thisRef.future.set(null)
                    when (res1) { is Result.Ok -> {
                        val a1 = res1.okValue()
                        thisRef.accum = a1
                    }; is Result.Err -> {
                        val e1 = res1.errValue()
                        return@loopBlock0 err(e1)
                    } }
                }
            }
        }
        error("unreachable")
    })
}
