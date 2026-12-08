// port-lint: source stream/try_stream/try_for_each_concurrent.rs
package io.github.kotlinmania.futures.util.stream.trystream.tryforeachconcurrent

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.stream.futuresunordered.FuturesUnordered
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.replace
import io.github.kotlinmania.rustlang.core.num.nonzero.NonZeroUsize
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public fun <St, Fut, F> TryForEachConcurrent<St, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "TryForEachConcurrent").field("stream", this.stream).field("futures", this.futures).field("limit", this.limit).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fut> (TryForEachConcurrent<St, Fut, (Ok) -> Fut>).isTerminated(): Boolean where St : TryStream, Fut : Future<Result<Unit, Error>> = this.stream == null && this.futures.isEmpty()

public fun <St, Fut> TryForEachConcurrent.Companion.new(stream: St, limit: Int?, f: (Ok) -> Fut): TryForEachConcurrent<St, Fut, (Ok) -> Fut> where St : TryStream, Fut : Future<Result<Unit, Error>> = TryForEachConcurrent(stream = stream, limit = limit?.let({ NonZeroUsize.new(it) }), f = f, futures = FuturesUnordered.new<Fut>())

public fun <St, Fut> (TryForEachConcurrent<St, Fut, (Ok) -> Fut>).poll(cx: Context): Poll<Result<Unit, Error>> where St : TryStream, Fut : Future<Result<Unit, Error>> {
    val thisRef = this.project()
    while (true) {
        var madeProgressThisIter = false
        // Check if we've already created a number of futures greater than `limit`
        if (thisRef.limit.map({ limit -> limit.get() > thisRef.futures.len() }).unwrapOr(true)) {
            val pollRes =
                when (val matchVal = thisRef.stream.asMut().asPinMut()) {
                    null -> Poll.Ready(null)
                    else -> {
                        val stream = matchVal
                        stream.tryPollNext(cx)
                    }
                }
            val elem1 =
                when {
                    pollRes is Poll.Ready && pollRes.value != null && pollRes.value is Result.Ok -> {
                        val elem = (pollRes.value!!).okValue()
                        madeProgressThisIter = true
                        elem
                    }
                    pollRes is Poll.Ready && pollRes.value == null -> {
                        thisRef.stream.set(null)
                        null
                    }
                    pollRes is Poll.Pending -> null
                    pollRes is Poll.Ready && pollRes.value != null && pollRes.value is Result.Err -> {
                        val e = (pollRes.value!!).errValue()
                        // Empty the stream and futures so that we know
                        // the future has completed.
                        thisRef.stream.set(null)
                        drop(replace(thisRef.futures, FuturesUnordered.new<Fut>()))
                        return Poll.Ready(err(e))
                    }
                    else -> error("unreachable")
                }
            if (elem1 != null) {
                val elem2 = elem1
                thisRef.futures.push((thisRef.f)(elem2))
            }
        }
        run {
            val matchVal1 = thisRef.futures.pollNextUnpin(cx)
            when {
                matchVal1 is Poll.Ready && matchVal1.value != null && matchVal1.value is Result.Ok -> madeProgressThisIter = true
                matchVal1 is Poll.Ready && matchVal1.value == null -> {
                    if (thisRef.stream == null) {
                        return Poll.Ready(ok(Unit))
                    }
                }
                matchVal1 is Poll.Pending -> {}
                matchVal1 is Poll.Ready && matchVal1.value != null && matchVal1.value is Result.Err -> {
                    val e1 = (matchVal1.value!!).errValue()
                    // Empty the stream and futures so that we know
                    // the future has completed.
                    thisRef.stream.set(null)
                    drop(replace(thisRef.futures, FuturesUnordered.new<Fut>()))
                    return Poll.Ready(err(e1))
                }
                else -> error("unreachable")
            }
        }
        if (!madeProgressThisIter) {
            return Poll.Pending()
        }
    }
}
