// port-lint: source future/try_future/try_flatten_err.rs
package io.github.kotlinmania.futures.util.future.tryfuture.tryflattenerr

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.result.Result

public fun <Fut1, Fut2> TryFlattenErr.Companion.new(future: Fut1): TryFlattenErr<Fut1, Fut2> = TryFlattenErr.First(f = future)

public fun <Fut> TryFlattenErr<Fut, Error>.isTerminated(): Boolean where Fut : TryFuture =
    when (this) {
        is TryFlattenErr.Empty -> true
        else -> false
    }

public fun <Fut> TryFlattenErr<Fut, Error>.poll(cx: Context): Poll<Result<Ok, Error>> where Fut : TryFuture {
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal = this.asMut().project()) {
                is TryFlattenErrProj.First -> {
                    val f = matchVal.f
                    run {
                        val matchVal1 = ready(f.tryPoll(cx))
                        when (matchVal1) { is Result.Ok -> {
                            val e = matchVal1.okValue()
                            this.set(TryFlattenErr.Empty())
                            return@loopBlock0 ok(e)
                        }; is Result.Err -> {
                            val f1 = matchVal1.errValue()
                            this.set(TryFlattenErr.Second(f = f1))
                        } }
                    }
                }
                is TryFlattenErrProj.Second -> {
                    val f2 = matchVal.f
                    val output = ready(f2.tryPoll(cx))
                    this.set(TryFlattenErr.Empty())
                    return@loopBlock0 output
                }
                is TryFlattenErrProj.Empty -> error("TryFlattenErr polled after completion")
            }
        }
        error("unreachable")
    })
}
