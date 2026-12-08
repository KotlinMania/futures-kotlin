// port-lint: source stream/stream/concat.rs
package io.github.kotlinmania.futures.util.stream.stream.concat

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.syn.Item

public fun <St> Concat.Companion.new(stream: St): Concat<St> where St : Stream = Concat(stream = stream, accum = null)

public fun <St> Concat<St>.poll(cx: Context, defaultItemFn: () -> Item): Poll<Item> where St : Stream {
    val thisRef = this.project()
    while (true) {
        when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
            null -> { return Poll.Ready((thisRef.accum.take() ?: Poll.default())) }
            else -> {
                val e = matchVal
                when (val matchVal1 = thisRef.accum) {
                    null -> {
                        thisRef.accum = e
                    }
                    else -> {
                        val a = matchVal1
                        a.extend(e, defaultItemFn)
                    }
                }
            }
        }
    }
}

public fun <St> Concat<St>.isTerminated(): Boolean where St : FusedStream = this.accum == null && this.stream.isTerminated()
