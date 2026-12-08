// port-lint: source sink/close.rs
package io.github.kotlinmania.futures.util.sink.close

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`close`](SinkExt.close) method.
 */
public open class Close<Si, Item> internal constructor(
    public var sink: Si,
    phantomCtorArg: PhantomData<(Item) -> Unit>,
) {
    public var phantom: PhantomData<(Item) -> Unit> = phantomCtorArg
        internal set

    public companion object {
        public operator fun <Si, Item> invoke(
            sink: Si,
            phantom: PhantomData<(Item) -> Unit>,
        ): Close<Si, Item> = Close<Si, Item>(
            sink = sink,
            phantomCtorArg = phantom,
        )

        /**
         * A future that completes when the sink has finished closing.
         *
         * The sink itself is returned after closing is complete.
         */
        public fun <Si : Sink<Item>, Item> new(sink: Si): Close<Si, Item> = Close<Si, Item>(sink = sink, phantom = PhantomData())
    }
}

public fun <Si : Sink<Item>, Item> Close<Si, Item>.poll(cx: Context): Poll<Result<Unit, Error>> = Pin.new(this.sink).pollClose(cx)
