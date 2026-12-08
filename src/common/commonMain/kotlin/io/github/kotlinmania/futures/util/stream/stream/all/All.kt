// port-lint: source stream/stream/all.rs
package io.github.kotlinmania.futures.util.stream.stream.all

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

public fun <St, Fut, F> All<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "All").field("stream", this.stream).field("done", this.done).field("future", this.future).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut> All.Companion.new(stream: St, f: (Item) -> Fut): All<St, Fut, (Item) -> Fut> where St : Stream, Fut : Future<Boolean> = All(stream = stream, f = f, done = false, future = null)

public fun <St, Fut> (All<St, Fut, (Item) -> Fut>).isTerminated(): Boolean where St : Stream, Fut : Future<Boolean> = this.done && this.future == null

public fun <St, Fut> (All<St, Fut, (Item) -> Fut>).poll(cx: Context): Poll<Boolean> where St : Stream, Fut : Future<Boolean> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.future.asMut().asPinMut()) {
                null -> {
                    if (!thisRef.done) {
                        // we're waiting on a new item from the stream
                        when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
                            null -> {
                                thisRef.done = true
                                return@loopBlock0 true
                            }
                            else -> {
                                val item = matchVal
                                thisRef.future.set((thisRef.f)(item))
                            }
                        }
                    } else {
                        error("All polled after completion")
                    }
                }
                else -> {
                    val fut = matchVal1
                    // we're currently processing a future to produce a new value
                    val res = ready(fut.poll(cx))
                    thisRef.future.set(null)
                    if (!res) {
                        thisRef.done = true
                        return@loopBlock0 false
                    }
                    // early exit
                }
            }
        }
        error("unreachable")
    })
}
