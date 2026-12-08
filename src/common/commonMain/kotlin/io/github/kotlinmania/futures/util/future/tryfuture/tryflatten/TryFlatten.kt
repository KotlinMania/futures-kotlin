// port-lint: source future/try_future/try_flatten.rs
package io.github.kotlinmania.futures.util.future.tryfuture.tryflatten

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.result.Result

public typealias Item<Fut> = Result<Ok, Fut.Error>

public fun <Fut1, Fut2> TryFlatten.Companion.new(future: Fut1): TryFlatten<Fut1, Fut2> = TryFlatten.First(f = future)

public fun <Fut> TryFlatten<Fut, Ok>.isTerminated(): Boolean where Fut : TryFuture =
    when (this) {
        is TryFlatten.Empty -> true
        else -> false
    }

public fun <Fut> TryFlatten<Fut, Ok>.poll(cx: Context): Poll<Result<Ok, Error>> where Fut : TryFuture {
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal = this.asMut().project()) {
                is TryFlattenProj.First -> {
                    val f = matchVal.f
                    run {
                        val matchVal1 = ready(f.tryPoll(cx))
                        when (matchVal1) { is Result.Ok -> {
                            val f1 = matchVal1.okValue()
                            this.set(TryFlatten.Second(f = f1))
                        }; is Result.Err -> {
                            val e = matchVal1.errValue()
                            this.set(TryFlatten.Empty())
                            return@loopBlock0 err(e)
                        } }
                    }
                }
                is TryFlattenProj.Second -> {
                    val f2 = matchVal.f
                    val output = ready(f2.tryPoll(cx))
                    this.set(TryFlatten.Empty())
                    return@loopBlock0 output
                }
                is TryFlattenProj.Empty -> error("TryFlatten polled after completion")
            }
        }
        error("unreachable")
    })
}

public fun <Fut> TryFlatten<Fut, Ok>.pollNext(cx: Context): Poll<Result<Ok, Error>?> where Fut : TryFuture {
    return Poll.Ready(run loopBlock1@{
        while (true) {
            when (val matchVal = this.asMut().project()) {
                is TryFlattenProj.First -> {
                    val f = matchVal.f
                    run {
                        val matchVal1 = ready(f.tryPoll(cx))
                        when (matchVal1) { is Result.Ok -> {
                            val f1 = matchVal1.okValue()
                            this.set(TryFlatten.Second(f = f1))
                        }; is Result.Err -> {
                            val e = matchVal1.errValue()
                            this.set(TryFlatten.Empty())
                            return@loopBlock1 err(e)
                        } }
                    }
                }
                is TryFlattenProj.Second -> {
                    val f2 = matchVal.f
                    val output = ready(f2.tryPollNext(cx))
                    if (output == null) {
                        this.set(TryFlatten.Empty())
                    }
                    return@loopBlock1 output
                }
                is TryFlattenProj.Empty -> { return@loopBlock1 null }
            }
        }
        error("unreachable")
    })
}
