// port-lint: source stream/stream/for_each_concurrent.rs
package io.github.kotlinmania.futures.util.stream.stream.foreachconcurrent

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.futuresunordered.FuturesUnordered
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.num.nonzero.NonZeroUsize
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public fun <St, Fut, F> ForEachConcurrent<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "ForEachConcurrent").field("stream", this.stream).field("futures", this.futures).field("limit", this.limit).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut> ForEachConcurrent.Companion.new(stream: St, limit: Int?, f: (Item) -> Fut): ForEachConcurrent<St, Fut, (Item) -> Fut> where St : Stream, Fut : Future<Unit> = ForEachConcurrent(stream = stream, limit = limit?.let({ NonZeroUsize.new(it) }), f = f, futures = FuturesUnordered.new<Fut>())

public fun <St, Fut> (ForEachConcurrent<St, Fut, (Item) -> Fut>).isTerminated(): Boolean where St : Stream, Fut : Future<Unit> = this.stream == null && this.futures.isEmpty()

public fun <St, Fut> (ForEachConcurrent<St, Fut, (Item) -> Fut>).poll(cx: Context): Poll<Unit> where St : Stream, Fut : Future<Unit> {
    val thisRef = this.project()
    while (true) {
        var madeProgressThisIter = false
        // Check if we've already created a number of futures greater than `limit`
        if (thisRef.limit.map({ limit -> limit.get() > thisRef.futures.len() }).unwrapOr(true)) {
            var streamCompleted = false
            val elem1 =
                when (val matchVal = thisRef.stream.asMut().asPinMut()) {
                    null -> {
                        null
                    }
                    else -> {
                        val stream = matchVal
                        run {
                            val matchVal1 = stream.pollNext(cx)
                            when {
                                matchVal1 is Poll.Ready && matchVal1.value != null -> {
                                    val elem = matchVal1.value!!
                                    madeProgressThisIter = true
                                    elem
                                }
                                matchVal1 is Poll.Ready && matchVal1.value == null -> {
                                    streamCompleted = true
                                    null
                                }
                                else -> null
                            }
                        }
                    }
                }
            if (streamCompleted) {
                thisRef.stream.set(null)
            }
            if (elem1 != null) {
                val elem2 = elem1
                thisRef.futures.push((thisRef.f)(elem2))
            }
        }
        run {
            val matchVal2 = thisRef.futures.pollNextUnpin(cx)
            when {
                matchVal2 is Poll.Ready && matchVal2.value != null -> madeProgressThisIter = true
                matchVal2 is Poll.Ready && matchVal2.value == null -> {
                    if (thisRef.stream == null) {
                        return Poll.Ready(Unit)
                    }
                }
                else -> {}
            }
        }
        if (!madeProgressThisIter) {
            return Poll.Pending()
        }
    }
}
