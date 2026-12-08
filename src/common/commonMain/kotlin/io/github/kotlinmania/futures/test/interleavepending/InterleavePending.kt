// port-lint: source interleave_pending.rs
package io.github.kotlinmania.futures.test.interleavepending

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.io.AsyncSeek
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.io.IoSlice
import io.github.kotlinmania.futures.io.IoSliceMut
import io.github.kotlinmania.futures.io.SeekFrom
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.pinproject.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

/**
 * Wrapper that interleaves [Poll.Pending] in calls to poll.
 *
 * See the `interleavePending` methods on:
 * * [`FutureTestExt`](future.FutureTestExt.interleavePending)
 * * [`StreamTestExt`](stream.StreamTestExt.interleavePending)
 * * [`SinkTestExt`](sink.SinkTestExt.interleavePendingSink)
 * * [`AsyncReadTestExt`](io.AsyncReadTestExt.interleavePending)
 * * [`AsyncWriteTestExt`](io.AsyncWriteTestExt.interleavePendingWrite)
 */
public open class InterleavePending<T>(
    public var inner: T,
    public var pended: Boolean,
) {
    /**
     * Acquires a reference to the underlying I/O object that this adaptor is
     * wrapping.
     */
    public open fun getRef(): T = this.inner

    /**
     * Acquires a mutable reference to the underlying I/O object that this
     * adaptor is wrapping.
     */
    public open fun getMut(): kotlin.reflect.KMutableProperty0<T> {
        return this::inner
    }

    /**
     * Acquires a pinned mutable reference to the underlying I/O object that
     * this adaptor is wrapping.
     */
    public open fun getPinMut(): Pin<T> = this.project().inner

    /**
     * Consumes this adaptor returning the underlying I/O object.
     */
    public open fun intoInner(): T = this.inner

    public open fun <U> pollWith(cx: Context, f: (Pin<T>, Context) -> Poll<U>): Poll<U> {
        val thisRef = this.project()
        return if (thisRef.pended) {
            val next = f(thisRef.inner, cx)
            if (next.isReady()) {
                thisRef.pended = false
            }
            next
        } else {
            cx.waker().wakeByRef()
            thisRef.pended = true
            Poll.Pending
        }
    }

    public companion object {
        public fun <T> new(inner: T): InterleavePending<T> = InterleavePending(inner = inner, pended = false)
    }
}

public fun <Output, Fut : Future<Output>> InterleavePending<Fut>.poll(cx: Context, pollFutFn: (Any?) -> Any?): Poll<Output> = this.pollWith(cx, pollFutFn)

public fun <Fut : FusedFuture> InterleavePending<Fut>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <St : Stream> InterleavePending<St>.pollNext(cx: Context, pollNextStFn: (Any?) -> Any?): Poll<Item?> = this.pollWith(cx, pollNextStFn)

public fun <St : Stream> InterleavePending<St>.sizeHint(): Pair<Int, Int?> = this.inner.sizeHint()

public fun <Si : Sink<Item>, Item> InterleavePending<Si>.pollReady(cx: Context, pollReadySiFn: (Any?) -> Any?): Poll<Result<Unit, Error>> = this.pollWith(cx, pollReadySiFn)

public fun <Si : Sink<Item>, Item> InterleavePending<Si>.startSend(item: Item): Result<Unit, Error> = this.project().inner.startSend(item)

public fun <Si : Sink<Item>, Item> InterleavePending<Si>.pollFlush(cx: Context, pollFlushSiFn: (Any?) -> Any?): Poll<Result<Unit, Error>> = this.pollWith(cx, pollFlushSiFn)

public fun <Si : Sink<Item>, Item> InterleavePending<Si>.pollClose(cx: Context, pollCloseSiFn: (Any?) -> Any?): Poll<Result<Unit, Error>> = this.pollWith(cx, pollCloseSiFn)

public fun <R : AsyncRead> InterleavePending<R>.pollRead(cx: Context, buf: MutableList<UByte>): Poll<io.github.kotlinmania.futures.io.Result<Int>> = this.pollWith(cx, { r, cx1 -> r.pollRead(cx1, buf) })

public fun <R : AsyncRead> InterleavePending<R>.pollReadVectored(cx: Context, bufs: MutableList<IoSliceMut>): Poll<io.github.kotlinmania.futures.io.Result<Int>> = this.pollWith(cx, { r, cx1 -> r.pollReadVectored(cx1, bufs) })

public fun <W : AsyncWrite> InterleavePending<W>.pollWrite(cx: Context, buf: List<UByte>): Poll<io.github.kotlinmania.futures.io.Result<Int>> = this.pollWith(cx, { w, cx1 -> w.pollWrite(cx1, buf) })

public fun <W : AsyncWrite> InterleavePending<W>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<io.github.kotlinmania.futures.io.Result<Int>> = this.pollWith(cx, { w, cx1 -> w.pollWriteVectored(cx1, bufs) })

public fun <S : AsyncSeek> InterleavePending<S>.pollSeek(cx: Context, pos: SeekFrom): Poll<io.github.kotlinmania.futures.io.Result<ULong>> = this.pollWith(cx, { s, cx1 -> s.pollSeek(cx1, pos) })

public fun <R : AsyncBufRead> InterleavePending<R>.pollFillBuf(cx: Context, pollFillBufRFn: (Any?) -> Any?): Poll<io.github.kotlinmania.futures.io.Result<List<UByte>>> = this.pollWith(cx, pollFillBufRFn)

public fun <R : AsyncBufRead> InterleavePending<R>.consume(amount: Int) {
    this.project().inner.consume(amount)
}
