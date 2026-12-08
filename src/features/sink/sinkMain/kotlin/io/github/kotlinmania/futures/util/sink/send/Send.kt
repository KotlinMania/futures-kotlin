// port-lint: source sink/send.rs
package io.github.kotlinmania.futures.util.sink.send

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.sink.feed.Feed
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`send`](SinkExt.send) method.
 */
public open class Send<Si, Item>(
    public var feed: Feed<Si, Item>,
) {
    // Pinning is never projected to children

    public companion object {
        public fun <Si : Sink<Item>, Item> new(sink: Si, item: Item): Send<Si, Item> = Send(feed = Feed.new(sink, item))
    }
}

public fun <Si : Sink<Item>, Item> Send<Si, Item>.poll(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this
    if (thisRef.feed.isItemPending()) {
        when (val tryResult = ready(Pin.new(thisRef.feed).poll(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        check(!thisRef.feed.isItemPending())
    }
    // we're done sending the item, but want to block on flushing the
    // sink
    when (val tryResult = ready(thisRef.feed.sinkPinMut().pollFlush(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return Poll.Ready(ok(Unit))
}
