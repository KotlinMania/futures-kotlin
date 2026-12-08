// port-lint: source stream/stream/chain.rs
package io.github.kotlinmania.futures.util.stream.stream.chain

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.saturatingAdd

// All interactions with `Pin<Chain<.. >>` happen through these methods
public fun <St1, St2> Chain.Companion.new(stream1: St1, stream2: St2): Chain<St1, St2> where St1 : Stream, St2 : Stream<Item> = Chain(first = stream1, second = stream2)

public fun <St1, St2> Chain<St1, St2>.isTerminated(): Boolean where St1 : Stream, St2 : FusedStream<Item> = this.first == null && this.second.isTerminated()

public fun <St1, St2> Chain<St1, St2>.pollNext(cx: Context): Poll<Item?> where St1 : Stream, St2 : Stream<Item> {
    val thisRef = this.project()
    when (val matchVal = thisRef.first.asMut().asPinMut()) {
        null -> {}
        else -> {
            val first = matchVal
            when (val matchVal1 = ready(first.pollNext(cx))) {
                null -> {}
                else -> {
                    val item = matchVal1
                    return Poll.Ready(item)
                }
            }
            thisRef.first.set(null)
        }
    }
    return thisRef.second.pollNext(cx)
}

public fun <St1, St2> Chain<St1, St2>.sizeHint(): Pair<Int, Int?> where St1 : Stream, St2 : Stream<Item> =
    when (val matchVal = this.first) {
        null -> {
            this.second.sizeHint()
        }
        else -> {
            val first = matchVal
            val (firstLower, firstUpper) = first.sizeHint()
            val (secondLower, secondUpper) = this.second.sizeHint()
            val lower = firstLower.saturatingAdd(secondLower)
            val upper =
                run {
                    val matchVal1 = Pair(firstUpper, secondUpper)
                    when {
                        matchVal1.first != null && matchVal1.second != null -> {
                            val x = matchVal1.first!!
                            val y = matchVal1.second!!
                            x.checkedAdd(y)
                        }
                        else -> null
                    }
                }
            Pair(lower, upper)
        }
    }
