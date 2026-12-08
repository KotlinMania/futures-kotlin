// port-lint: source stream/stream/for_each.rs
package io.github.kotlinmania.futures.util.stream.stream.foreach

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.result.Result

public fun <St, Fut, F> ForEach<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "ForEach").field("stream", this.stream).field("future", this.future).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut> ForEach.Companion.new(stream: St, f: (Item) -> Fut): ForEach<St, Fut, (Item) -> Fut> where St : Stream, Fut : Future<Unit> = ForEach(stream = stream, f = f, future = null)

public fun <St, Fut> (ForEach<St, Fut, (Item) -> Fut>).isTerminated(): Boolean where St : FusedStream, Fut : Future<Unit> = this.future == null && this.stream.isTerminated()

public fun <St, Fut> (ForEach<St, Fut, (Item) -> Fut>).poll(cx: Context): Poll<Unit> where St : Stream, Fut : Future<Unit> {
    val thisRef = this.project()
    while (true) {
        when (val matchVal1 = thisRef.future.asMut().asPinMut()) {
            null -> {
                when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
                    null -> {
                        break
                    }
                    else -> {
                        val item = matchVal
                        thisRef.future.set((thisRef.f)(item))
                    }
                }
            }
            else -> {
                val fut = matchVal1
                ready(fut.poll(cx))
                thisRef.future.set(null)
            }
        }
    }
    return Poll.Ready(Unit)
}
