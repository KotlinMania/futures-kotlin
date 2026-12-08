// port-lint: source stream/try_stream/try_any.rs
package io.github.kotlinmania.futures.util.stream.trystream.tryany

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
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

public fun <St, Fut, F> TryAny<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "TryAny").field("stream", this.stream).field("done", this.done).field("future", this.future).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut> TryAny.Companion.new(stream: St, f: (Ok) -> Fut): TryAny<St, Fut, (Ok) -> Fut> where St : TryStream, Fut : Future<Boolean> = TryAny(stream = stream, f = f, done = false, future = null)

public fun <St, Fut> (TryAny<St, Fut, (Ok) -> Fut>).isTerminated(): Boolean where St : TryStream, Fut : Future<Boolean> = this.done && this.future == null

public fun <St, Fut> (TryAny<St, Fut, (Ok) -> Fut>).poll(cx: Context): Poll<Result<Boolean, Error>> where St : TryStream, Fut : Future<Boolean> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.future.asMut().asPinMut()) {
                null -> {
                    if (!thisRef.done) {
                        // we're waiting on a new item from the stream
                        when (val matchVal = ready(thisRef.stream.asMut().tryPollNext(cx))) {
                            is Result.Ok -> {
                                val item = matchVal.okValue()
                                thisRef.future.set((thisRef.f)(item))
                            }
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                thisRef.done = true
                                return@loopBlock0 err(err)
                            }
                            null -> {
                                thisRef.done = true
                                return@loopBlock0 ok(false)
                            }
                        }
                    } else {
                        error("TryAny polled after completion")
                    }
                }
                else -> {
                    val fut = matchVal1
                    // we're currently processing a future to produce a new value
                    val acc = ready(fut.poll(cx))
                    thisRef.future.set(null)
                    if (acc) {
                        thisRef.done = true
                        return@loopBlock0 ok(true)
                    }
                    // early exit
                }
            }
        }
        error("unreachable")
    })
}
