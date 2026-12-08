// port-lint: source sink/flush.rs
package io.github.kotlinmania.futures.util.sink.flush

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`flush`](SinkExt.flush) method.
 */
public open class Flush<Si, Item> internal constructor(
    public var sink: Si,
    phantomCtorArg: PhantomData<(Item) -> Unit>,
) {
    public var phantom: PhantomData<(Item) -> Unit> = phantomCtorArg
        internal set

    // Pin is never projected to a field.

    public companion object {
        public operator fun <Si, Item> invoke(
            sink: Si,
            phantom: PhantomData<(Item) -> Unit>,
        ): Flush<Si, Item> = Flush<Si, Item>(
            sink = sink,
            phantomCtorArg = phantom,
        )

        /**
         * A future that completes when the sink has finished processing all
         * pending requests.
         *
         * The sink itself is returned after flushing is complete; this adapter is
         * intended to be used when you want to stop sending to the sink until
         * all current requests are processed.
         */
        public fun <Si : Sink<Item>, Item> new(sink: Si): Flush<Si, Item> = Flush<Si, Item>(sink = sink, phantom = PhantomData())
    }
}

public fun <Si : Sink<Item>, Item> Flush<Si, Item>.poll(cx: Context): Poll<Result<Unit, Error>> = Pin.new(this.sink).pollFlush(cx)
