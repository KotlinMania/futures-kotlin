// port-lint: source assert_unmoved.rs
package io.github.kotlinmania.futures.test.assertunmoved

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.AsyncSeek
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.io.IoSlice
import io.github.kotlinmania.futures.io.IoSliceMut
import io.github.kotlinmania.futures.io.SeekFrom
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.pinproject.pinProject
import io.github.kotlinmania.pinproject.pinnedDrop
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.TypeLayout
import io.github.kotlinmania.rustlang.core.mem.alignUpBytes
import io.github.kotlinmania.rustlang.core.mem.constPtrFromRustCast
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.std.thread.functions.panicking

/**
 * Combinator that asserts that the underlying type is not moved after being polled.
 *
 * See the `assertUnmoved` methods on:
 * * [`FutureTestExt`](future.FutureTestExt.assertUnmoved)
 * * [`StreamTestExt`](stream.StreamTestExt.assertUnmoved)
 * * [`SinkTestExt`](sink.SinkTestExt.assertUnmovedSink)
 * * [`AsyncReadTestExt`](io.AsyncReadTestExt.assertUnmoved)
 * * [`AsyncWriteTestExt`](io.AsyncWriteTestExt.assertUnmovedWrite)
 */
public open class AssertUnmoved<T>(
    public var inner: T,
    public var thisAddr: Int,
) : PinnedDrop {
    public open fun clone(): AssertUnmoved<T> = AssertUnmoved(inner, thisAddr)

    public open fun <U> pollWith(f: (Pin<T>) -> U): U {
        val curThis = (constPtrFromRustCast(this)).rawAddress.toInt()
        if (this.thisAddr == 0) {
            // First time being polled
            this.asMut().project().thisAddr = curThis
        } else {
            check(this.thisAddr == curThis)
        }
        return f(this.project().inner)
    }

    public open fun drop() {
        // If the thread is panicking then we can't panic again as that will
        // cause the process to be aborted.
        if (!panicking() && this.thisAddr != 0) {
            val curThis = (constPtrFromRustCast(this)).rawAddress.toInt()
            check(this.thisAddr == curThis)
        }
    }

    public companion object {
        public fun <T> typeLayout(typeLayoutT: TypeLayout<T>): TypeLayout<AssertUnmoved<T>> =
            object : TypeLayout<AssertUnmoved<T>> {
                override val alignBytes: Long = listOf(4L, typeLayoutT.alignBytes).max()
                private val off1: Long = alignUpBytes(typeLayoutT.sizeBytes, 4L)
                override val sizeBytes: Long = alignUpBytes((off1 + 4L), alignBytes)
                override fun readNative(addr: Long): AssertUnmoved<T> =
                    AssertUnmoved(
                        (typeLayoutT).readNative(addr),
                        (PrimitiveLayouts.USIZE32).readNative(addr + off1),
                    )
                override fun writeNative(addr: Long, value: AssertUnmoved<T>) {
                    (typeLayoutT).writeNative(addr, value.inner)
                    (PrimitiveLayouts.USIZE32).writeNative(addr + off1, value.thisAddr)
                }
                override fun readBytes(buf: ByteArray, offset: Int): AssertUnmoved<T> =
                    AssertUnmoved(
                        (typeLayoutT).readBytes(buf, offset),
                        (PrimitiveLayouts.USIZE32).readBytes(buf, offset + off1.toInt()),
                    )
                override fun writeBytes(buf: ByteArray, offset: Int, value: AssertUnmoved<T>) {
                    (typeLayoutT).writeBytes(buf, offset, value.inner)
                    (PrimitiveLayouts.USIZE32).writeBytes(buf, offset + off1.toInt(), value.thisAddr)
                }
            }

        public fun <T> new(inner: T): AssertUnmoved<T> = AssertUnmoved(inner = inner, thisAddr = 0)
    }
}

public fun <Output, Fut : Future<Output>> AssertUnmoved<Fut>.poll(cx: Context): Poll<Output> = this.pollWith({ f -> f.poll(cx) })

public fun <Fut : FusedFuture> AssertUnmoved<Fut>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <St : Stream> AssertUnmoved<St>.pollNext(cx: Context): Poll<Item?> = this.pollWith({ s -> s.pollNext(cx) })

public fun <Si : Sink<Item>, Item> AssertUnmoved<Si>.pollReady(cx: Context): Poll<Result<Unit, Error>> = this.pollWith({ s -> s.pollReady(cx) })

public fun <Si : Sink<Item>, Item> AssertUnmoved<Si>.startSend(item: Item): Result<Unit, Error> = this.pollWith({ s -> s.startSend(item) })

public fun <Si : Sink<Item>, Item> AssertUnmoved<Si>.pollFlush(cx: Context): Poll<Result<Unit, Error>> = this.pollWith({ s -> s.pollFlush(cx) })

public fun <Si : Sink<Item>, Item> AssertUnmoved<Si>.pollClose(cx: Context): Poll<Result<Unit, Error>> = this.pollWith({ s -> s.pollClose(cx) })

public fun <R : AsyncRead> AssertUnmoved<R>.pollRead(cx: Context, buf: MutableList<UByte>): Poll<io.github.kotlinmania.futures.io.Result<Int>> = this.pollWith({ r -> r.pollRead(cx, buf) })

public fun <R : AsyncRead> AssertUnmoved<R>.pollReadVectored(cx: Context, bufs: MutableList<IoSliceMut>): Poll<io.github.kotlinmania.futures.io.Result<Int>> = this.pollWith({ r -> r.pollReadVectored(cx, bufs) })

public fun <W : AsyncWrite> AssertUnmoved<W>.pollWrite(cx: Context, buf: List<UByte>): Poll<io.github.kotlinmania.futures.io.Result<Int>> = this.pollWith({ w -> w.pollWrite(cx, buf) })

public fun <W : AsyncWrite> AssertUnmoved<W>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<io.github.kotlinmania.futures.io.Result<Int>> = this.pollWith({ w -> w.pollWriteVectored(cx, bufs) })

public fun <S : AsyncSeek> AssertUnmoved<S>.pollSeek(cx: Context, pos: SeekFrom): Poll<io.github.kotlinmania.futures.io.Result<ULong>> = this.pollWith({ s -> s.pollSeek(cx, pos) })

public fun <R : AsyncBufRead> AssertUnmoved<R>.pollFillBuf(cx: Context): Poll<io.github.kotlinmania.futures.io.Result<List<UByte>>> = this.pollWith({ r -> r.pollFillBuf(cx) })

public fun <R : AsyncBufRead> AssertUnmoved<R>.consume(amt: Int) {
    this.pollWith({ r -> r.consume(amt) })
}
