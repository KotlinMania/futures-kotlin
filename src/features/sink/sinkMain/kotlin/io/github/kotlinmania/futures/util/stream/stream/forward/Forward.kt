// port-lint: source stream/stream/forward.rs
package io.github.kotlinmania.futures.util.stream.stream.forward

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.stream.stream.fuse.Fuse
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.result.Result

public fun <St, Si, Item> Forward.Companion.new(stream: St, sink: Si): Forward<St, Si, Item> = Forward(sink = sink, stream = Fuse.new(stream), bufferedItem = null)

public fun <St, Si, Item, E> Forward<St, Si, Item>.isTerminated(): Boolean where Si : Sink<Item, E>, St : Stream<Result<Item, E>> = this.sink == null

public fun <St, Si, Item, E> Forward<St, Si, Item>.poll(cx: Context): Poll<Result<Unit, E>> where Si : Sink<Item, E>, St : Stream<Result<Item, E>> {
    val structVal = this.project()
    var sink = structVal.sink
    var stream = structVal.stream
    val bufferedItem = structVal.bufferedItem
    val si = sink.asMut().asPinMut().expect("polled `Forward` after completion")
    while (true) {
        // If we've got an item buffered already, we need to write it to the
        // sink before we can do anything else
        if (bufferedItem != null) {
            when (val tryResult = ready(si.asMut().pollReady(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
            when (val tryResult = si.asMut().startSend(bufferedItem.take()!!)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        }
        run {
            val matchVal = when (val tryResult = stream.asMut().pollNext(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
            when {
                matchVal is Poll.Ready && matchVal.value != null -> {
                    val item = matchVal.value!!
                    bufferedItem = item
                }
                matchVal is Poll.Ready && matchVal.value == null -> {
                    when (val tryResult = ready(si.pollClose(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                    sink.set(null)
                    return Poll.Ready(ok(Unit))
                }
                else -> {
                    when (val tryResult = ready(si.pollFlush(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                    return Poll.Pending
                }
            }
        }
    }
}
