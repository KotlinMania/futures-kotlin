// port-lint: source stream/stream/next.rs
package io.github.kotlinmania.futures.util.stream.stream.next

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll

/**
 * Future for the [`next`](StreamExt.next) method.
 */
public open class Next<St>(
    public var stream: St,
) {
    public companion object {
        public fun <St : Stream> new(stream: St): Next<St> = Next(stream = stream)
    }
}

public fun <St : FusedStream> Next<St>.isTerminated(): Boolean = this.stream.isTerminated()

public fun <St : Stream> Next<St>.poll(cx: Context): Poll<Item?> = this.stream.pollNextUnpin(cx)
