// port-lint: source stream/once.rs
package io.github.kotlinmania.futures.util.stream.once

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.pinprojectlite.pinProject

/**
 * Creates a stream of a single element.
 *
 * ```kotlin
 * import futures.stream
 * import futures.stream.StreamExt
 *
 * val stream = listOf(17)
 * val collected = Vec.from(stream.toList())
 * check(collected == Vec.from(listOf(17)))
 * ```
 */
public fun <Output, Fut : Future<Output>> once(future: Fut): Once<Fut> = assertStream<Any?>(Once.new(future))

public fun <Fut> Once.Companion.new(future: Fut): Once<Fut> = Once(future = future)

public fun <Output, Fut : Future<Output>> Once<Fut>.pollNext(cx: Context): Poll<Output?> {
    val thisRef = this.project()
    val v =
        when (val matchVal = thisRef.future.asMut().asPinMut()) {
            null -> { return Poll.Ready(null) }
            else -> {
                val fut = matchVal
                ready(fut.poll(cx))
            }
        }
    thisRef.future.set(null)
    return Poll.Ready(v)
}

public fun <Output, Fut : Future<Output>> Once<Fut>.sizeHint(): Pair<Int, Int?> =
    if (this.future != null) {
        Pair(1, 1)
    } else {
        Pair(0, 0)
    }

public fun <Output, Fut : Future<Output>> Once<Fut>.isTerminated(): Boolean = this.future == null
