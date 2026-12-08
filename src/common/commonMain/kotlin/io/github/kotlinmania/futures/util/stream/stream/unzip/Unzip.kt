// port-lint: source stream/stream/unzip.rs
package io.github.kotlinmania.futures.util.stream.stream.unzip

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

public fun <St : Stream, FromA, FromB> Unzip<St, FromA, FromB>.finish(): Pair<FromA, FromB> {
    val thisRef = this.project()
    return Pair(take(thisRef.left), take(thisRef.right))
}

public fun <St : Stream, FromA, FromB> Unzip.Companion.new(stream: St): Unzip<St, FromA, FromB> = Unzip(stream = stream, left = Unzip.default(), right = Unzip.default())

public fun <St, A, B, FromA, FromB> Unzip<St, FromA, FromB>.isTerminated(): Boolean where St : FusedStream<Pair<A, B>>, FromA : Extend<A>, FromB : Extend<B> = this.stream.isTerminated()

public fun <St, A, B, FromA, FromB> Unzip<St, FromA, FromB>.poll(cx: Context, defaultFromAFn: () -> FromA, defaultFromBFn: () -> FromB): Poll<Pair<FromA, FromB>> where St : Stream<Pair<A, B>>, FromA : Extend<A>, FromB : Extend<B> {
    val thisRef = this.asMut().project()
    while (true) {
        when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
            null -> { return Poll.Ready(this.finish()) }
            else -> {
                val e = matchVal
                thisRef.left.extend(e.first)
                thisRef.right.extend(e.second)
            }
        }
    }
}
