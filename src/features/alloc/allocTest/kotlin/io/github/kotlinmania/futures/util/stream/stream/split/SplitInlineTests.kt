// port-lint: tests stream/stream/split.rs
package io.github.kotlinmania.futures.util.stream.stream.split

import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.result.Result

public typealias Error = Unit

public open class NopStream<Item>(
    public var phantom: PhantomData<Item>,
) : Stream, Sink<Item> {
    public open fun pollNext(cx: Context): Poll<Item?> {
        error("unsupported")
    }

    public open fun pollReady(cx: Context): Poll<Result<Unit, Unit>> {
        error("unsupported")
    }

    public open fun startSend(item: Item): Result<Unit, Unit> {
        error("unsupported")
    }

    public open fun pollFlush(cx: Context): Poll<Result<Unit, Unit>> {
        error("unsupported")
    }

    public open fun pollClose(cx: Context): Poll<Result<Unit, Unit>> {
        error("unsupported")
    }

    public companion object
}

public class SplitInlineTests {
    @kotlin.test.Test
    public fun testPairing() {
        val s1 = NopStream<Unit>(phantom = PhantomData())
        val (sink1, stream1) = s1.split()
        check(sink1.isPairOf(stream1))
        check(stream1.isPairOf(sink1))
        val s2 = NopStream<Unit>(phantom = PhantomData())
        val (sink2, stream2) = s2.split()
        check(sink2.isPairOf(stream2))
        check(stream2.isPairOf(sink2))
        check(!sink1.isPairOf(stream2))
        check(!stream1.isPairOf(sink2))
        check(!sink2.isPairOf(stream1))
        check(!stream2.isPairOf(sink1))
    }
}
