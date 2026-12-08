// port-lint: source stream/stream/select_next_some.rs
package io.github.kotlinmania.futures.util.stream.stream.selectnextsome

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready

/**
 * Future for the [`selectNextSome`](StreamExt.selectNextSome)
 * method.
 */
public open class SelectNextSome<St>(
    public var stream: St,
) {
    public companion object {
        public fun <St> new(stream: St): SelectNextSome<St> = SelectNextSome(stream = stream)
    }
}

public fun <St : FusedStream> SelectNextSome<St>.isTerminated(): Boolean = this.stream.isTerminated()

public fun <St : FusedStream> SelectNextSome<St>.poll(cx: Context): Poll<Item> {
    check(!this.stream.isTerminated()) { "SelectNextSome polled after terminated" }
    return when (val matchVal = ready(this.stream.pollNextUnpin(cx))) {
        null -> {
            check(this.stream.isTerminated())
            cx.waker().wakeByRef()
            Poll.Pending
        }
        else -> {
            val item = matchVal
            Poll.Ready(item)
        }
    }
}
