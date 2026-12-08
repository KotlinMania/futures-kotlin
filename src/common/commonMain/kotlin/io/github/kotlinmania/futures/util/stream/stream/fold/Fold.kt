// port-lint: source stream/stream/fold.rs
package io.github.kotlinmania.futures.util.stream.stream.fold

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.result.Result

public fun <St, Fut, T, F> Fold<St, Fut, T, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Fold").field("stream", this.stream).field("accum", this.accum).field("future", this.future).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut, T> Fold.Companion.new(stream: St, f: (T, Item) -> Fut, t: T): Fold<St, Fut, T, (T, Item) -> Fut> where St : Stream, Fut : Future<T> = Fold(stream = stream, f = f, accum = t, future = null)

public fun <St, Fut, T> (Fold<St, Fut, T, (T, Item) -> Fut>).isTerminated(): Boolean where St : Stream, Fut : Future<T> = this.accum == null && this.future == null

public fun <St, Fut, T> (Fold<St, Fut, T, (T, Item) -> Fut>).poll(cx: Context): Poll<T> where St : Stream, Fut : Future<T> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal = thisRef.future.asMut().asPinMut()) {
                null -> {
                    if (thisRef.accum != null) {
                        // we're waiting on a new item from the stream
                        val res = ready(thisRef.stream.asMut().pollNext(cx))
                        val a = thisRef.accum.take()!!
                        if (res != null) {
                            val item = res
                            thisRef.future.set((thisRef.f)(a, item))
                        } else {
                            return@loopBlock0 a
                        }
                    } else {
                        error("Fold polled after completion")
                    }
                }
                else -> {
                    val fut = matchVal
                    // we're currently processing a future to produce a new accum value
                    thisRef.accum = ready(fut.poll(cx))
                    thisRef.future.set(null)
                }
            }
        }
        error("unreachable")
    })
}
