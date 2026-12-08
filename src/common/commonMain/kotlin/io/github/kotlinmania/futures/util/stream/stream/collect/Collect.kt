// port-lint: source stream/stream/collect.rs
package io.github.kotlinmania.futures.util.stream.stream.collect

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.iter.traits.collect.Extend
import io.github.kotlinmania.rustlang.core.mem.take

public fun <St : Stream, C> Collect<St, C>.finish(defaultCFn: () -> C): C = take(this.project().collection)

public fun <St : Stream, C> Collect.Companion.new(stream: St, defaultCFn: () -> C): Collect<St, C> = Collect(stream = stream, collection = defaultCFn())

public fun <St, C> Collect<St, C>.isTerminated(): Boolean where St : FusedStream, C : Extend<Item> = this.stream.isTerminated()

public fun <St, C> Collect<St, C>.poll(cx: Context, defaultCFn: () -> C): Poll<C> where St : Stream, C : Extend<Item> {
    val thisRef = this.asMut().project()
    while (true) {
        when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
            null -> { return Poll.Ready(this.finish(defaultCFn)) }
            else -> {
                val e = matchVal
                thisRef.collection.extend(e, defaultCFn)
            }
        }
    }
}
