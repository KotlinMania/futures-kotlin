// port-lint: source stream/try_stream/try_concat.rs
package io.github.kotlinmania.futures.util.stream.trystream.tryconcat

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.result.Result

public fun <St> TryConcat.Companion.new(stream: St): TryConcat<St> where St : TryStream = TryConcat(stream = stream, accum = null)

public fun <St> TryConcat<St>.poll(cx: Context, defaultOkFn: () -> Ok): Poll<Result<Ok, Error>> where St : TryStream {
    val thisRef = this.project()
    return Poll.Ready(ok(run loopBlock0@{
        while (true) {
            when (val matchVal = ready(when (val tryResult = thisRef.stream.asMut().tryPollNext(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) })) {
                null -> {
                    return@loopBlock0 (thisRef.accum.take() ?: Poll.default())
                }
                else -> {
                    val x = matchVal
                    when (val matchVal1 = thisRef.accum) {
                        null -> {
                            thisRef.accum = x
                        }
                        else -> {
                            val a = matchVal1
                            a.extend(x, defaultOkFn)
                        }
                    }
                }
            }
        }
        error("unreachable")
    }))
}
