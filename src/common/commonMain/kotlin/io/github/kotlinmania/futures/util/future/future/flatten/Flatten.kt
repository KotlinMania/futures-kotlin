// port-lint: source future/future/flatten.rs
package io.github.kotlinmania.futures.util.future.future.flatten

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject

public fun <Fut1, Fut2> Flatten.Companion.new(future: Fut1): Flatten<Fut1, Fut2> = Flatten.First(f = future)

public fun <Output, Fut> Flatten<Fut, Output>.isTerminated(): Boolean where Fut : Future<Output>, Output : Future<*> =
    when (this) {
        is Flatten.Empty -> true
        else -> false
    }

public fun <Output, Fut> Flatten<Fut, Output>.poll(cx: Context): Poll<Output> where Fut : Future<Output>, Output : Future<*> {
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal = this.asMut().project()) {
                is FlattenProj.First -> {
                    val f = matchVal.f
                    val f1 = ready(f.poll(cx))
                    this.set(Flatten.Second(f = f1))
                }
                is FlattenProj.Second -> {
                    val f2 = matchVal.f
                    val output = ready(f2.poll(cx))
                    this.set(Flatten.Empty())
                    return@loopBlock0 output
                }
                is FlattenProj.Empty -> error("Flatten polled after completion")
            }
        }
        error("unreachable")
    })
}

public fun <Output, Fut> Flatten<Fut, Output>.pollNext(cx: Context): Poll<Item?> where Fut : Future<Output>, Output : Stream {
    return Poll.Ready(run loopBlock1@{
        while (true) {
            when (val matchVal = this.asMut().project()) {
                is FlattenProj.First -> {
                    val f = matchVal.f
                    val f1 = ready(f.poll(cx))
                    this.set(Flatten.Second(f = f1))
                }
                is FlattenProj.Second -> {
                    val f2 = matchVal.f
                    val output = ready(f2.pollNext(cx))
                    if (output == null) {
                        this.set(Flatten.Empty())
                    }
                    return@loopBlock1 output
                }
                is FlattenProj.Empty -> { return@loopBlock1 null }
            }
        }
        error("unreachable")
    })
}
