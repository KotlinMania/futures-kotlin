// port-lint: source stream/stream/count.rs
package io.github.kotlinmania.futures.util.stream.stream.count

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

public fun <St> Count<St>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Count").field("stream", this.stream).field("count", this.count).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St : Stream> Count.Companion.new(stream: St): Count<St> = Count(stream = stream, count = 0)

public fun <St : FusedStream> Count<St>.isTerminated(): Boolean = this.stream.isTerminated()

public fun <St : Stream> Count<St>.poll(cx: Context): Poll<Int> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (ready(thisRef.stream.asMut().pollNext(cx))) {
                null -> { return@loopBlock0 thisRef.count }
                else -> thisRef.count += 1
            }
        }
        error("unreachable")
    })
}
