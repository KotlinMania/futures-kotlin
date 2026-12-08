// port-lint: source sink/feed.rs
package io.github.kotlinmania.futures.util.sink.feed

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

/**
 * Future for the [`feed`](SinkExt.feed) method.
 */
public open class Feed<Si, Item>(
    public var sink: Si,
    public var item: Item?,
) {
    // Pinning is never projected to children

    public companion object {
        public fun <Si : Sink<Item>, Item> new(sink: Si, item: Item): Feed<Si, Item> = Feed(sink = sink, item = item)
    }
}

public fun <Si : Sink<Item>, Item> Feed<Si, Item>.sinkPinMut(): Pin<Si> = Pin.new(this.sink)

public fun <Si : Sink<Item>, Item> Feed<Si, Item>.isItemPending(): Boolean = this.item != null

public fun <Si : Sink<Item>, Item> Feed<Si, Item>.poll(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this.getMut()
    val sink = Pin.new(thisRef.sink)
    when (val tryResult = ready(sink.asMut().pollReady(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    val item = (thisRef.item.take() ?: error("polled Feed after completion"))
    when (val tryResult = sink.asMut().startSend(item)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return Poll.Ready(ok(Unit))
}
