// port-lint: source stream/try_stream/try_for_each.rs
package io.github.kotlinmania.futures.util.stream.trystream.tryforeach

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.result.Result

public fun <St, Fut, F> TryForEach<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "TryForEach").field("stream", this.stream).field("future", this.future).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut> TryForEach.Companion.new(stream: St, f: (Ok) -> Fut): TryForEach<St, Fut, (Ok) -> Fut> where St : TryStream, Fut : TryFuture<Unit, Error> = TryForEach(stream = stream, f = f, future = null)

public fun <St, Fut> (TryForEach<St, Fut, (Ok) -> Fut>).poll(cx: Context): Poll<Result<Unit, Error>> where St : TryStream, Fut : TryFuture<Unit, Error> {
    val thisRef = this.project()
    while (true) {
        when (val matchVal1 = thisRef.future.asMut().asPinMut()) {
            null -> {
                when (val matchVal = ready(when (val tryResult = thisRef.stream.asMut().tryPollNext(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })) {
                    null -> { break }
                    else -> {
                        val e = matchVal
                        thisRef.future.set((thisRef.f)(e))
                    }
                }
            }
            else -> {
                val fut = matchVal1
                when (val tryResult = ready(fut.tryPoll(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                thisRef.future.set(null)
            }
        }
    }
    return Poll.Ready(ok(Unit))
}
