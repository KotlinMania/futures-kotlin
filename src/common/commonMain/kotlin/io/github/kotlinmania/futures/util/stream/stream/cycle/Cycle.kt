// port-lint: source stream/stream/cycle.rs
package io.github.kotlinmania.futures.util.stream.stream.cycle

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.clone.clone

public fun <St> Cycle.Companion.new(stream: St, cloneStFn: (St) -> St = { it }): Cycle<St> where St : Stream = Cycle(orig = cloneStFn(stream), stream = stream)

public fun <St> Cycle<St>.pollNext(cx: Context): Poll<Item?> where St : Stream {
    val thisRef = this.project()
    return when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
        null -> {
            thisRef.stream.set(thisRef.orig.clone())
            thisRef.stream.pollNext(cx)
        }
        else -> {
            val item = matchVal
            Poll.Ready(item)
        }
    }
}

public fun <St> Cycle<St>.sizeHint(): Pair<Int, Int?> where St : Stream {
    // the cycle stream is either empty or infinite
    return run {
        val matchVal = this.orig.sizeHint()
        when {
            matchVal.first == 0 && matchVal.second != null && matchVal.second == 0 -> {
                val size = matchVal
                size
            }
            matchVal.first == 0 -> Pair(0, null)
            else -> Pair(Int.MAX_VALUE, null)
        }
    }
}

public fun <St> Cycle<St>.isTerminated(): Boolean where St : Stream {
    // the cycle stream is either empty or infinite
    return run {
        val matchVal = this.sizeHint()
        if (matchVal.first == 0 && matchVal.second != null && matchVal.second == 0) {
            true
        } else {
            false
        }
    }
}
