// port-lint: source stream/try_stream/try_collect.rs
package io.github.kotlinmania.futures.util.stream.trystream.trycollect

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.iter.traits.collect.Extend
import io.github.kotlinmania.rustlang.core.mem.take
import io.github.kotlinmania.rustlang.core.result.Result

public fun <St : TryStream, C> TryCollect.Companion.new(s: St, defaultCFn: () -> C): TryCollect<St, C> = TryCollect(stream = s, items = defaultCFn())

public fun <St, C> TryCollect<St, C>.isTerminated(): Boolean where St : TryStream, St : FusedStream, C : Extend<Ok> = this.stream.isTerminated()

public fun <St, C> TryCollect<St, C>.poll(cx: Context, defaultCFn: () -> C): Poll<Result<C, Error>> where St : TryStream, C : Extend<Ok> {
    val thisRef = this.project()
    return Poll.Ready(ok(run loopBlock0@{
        while (true) {
            when (val matchVal = ready(when (val tryResult = thisRef.stream.asMut().tryPollNext(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })) {
                null -> { return@loopBlock0 take(thisRef.items) }
                else -> {
                    val x = matchVal
                    thisRef.items.extend(x, defaultCFn)
                }
            }
        }
        error("unreachable")
    }))
}
