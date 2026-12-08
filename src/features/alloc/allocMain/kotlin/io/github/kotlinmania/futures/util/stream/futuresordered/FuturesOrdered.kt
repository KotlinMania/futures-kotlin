// port-lint: source stream/futures_ordered.rs
package io.github.kotlinmania.futures.util.stream.futuresordered

import io.github.kotlinmania.futures.core.FusedStream
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.stream.futuresunordered.FuturesUnordered
import io.github.kotlinmania.futures.util.stream.futuresunordered.isTerminated
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.collections.binaryheap.BinaryHeap
import io.github.kotlinmania.rustlang.alloc.collections.binaryheap.PeekMut
import io.github.kotlinmania.rustlang.core.cmp.Ordering
import io.github.kotlinmania.rustlang.core.cmp.cmp
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public fun <T> OrderWrapper<T>.eq(other: OrderWrapper<T>): Boolean = this.index == other.index

public fun <T> OrderWrapper<T>.partialCmp(other: OrderWrapper<T>): Ordering? = this.cmp(other)

public fun <T> OrderWrapper<T>.cmp(other: OrderWrapper<T>): Ordering {
    // BinaryHeap is a max heap, so compare backwards here.
    return other.index.cmp(this.index)
}

public fun <Output, T> OrderWrapper<T>.poll(cx: Context): Poll<OrderWrapper<Output>> where T : Future<Output> {
    val index = this.index
    return this.project().data.poll(cx).map({ output -> OrderWrapper(data = output, index = index) })
}

/**
 * An unbounded queue of futures.
 *
 * This "combinator" is similar to [FuturesUnordered], but it imposes a FIFO
 * order on top of the set of futures. While futures in the set will race to
 * completion in parallel, results will only be returned in the order their
 * originating futures were added to the queue.
 *
 * Futures are pushed into this queue and their realized values are yielded in
 * order. This structure is optimized to manage a large number of futures.
 * Futures managed by [FuturesOrdered] will only be polled when they generate
 * notifications. This reduces the required amount of work needed to coordinate
 * large numbers of futures.
 *
 * When a [FuturesOrdered] is first created, it does not contain any futures.
 * Calling [`pollNext`](FuturesOrdered.pollNext) in this state will result
 * in [`Poll.Ready`](Poll.Ready) to be returned. Futures are submitted
 * to the queue using [`pushBack`](FuturesOrdered.pushBack) (or
 * [`pushFront`](FuturesOrdered.pushFront)); however, the future will
 * **not** be polled at this point. [FuturesOrdered] will only poll managed
 * futures when [FuturesOrdered.pollNext] is called. As such, it
 * is important to call [`pollNext`](FuturesOrdered.pollNext) after pushing
 * new futures.
 *
 * If [FuturesOrdered.pollNext] returns [`Poll.Ready`](Poll.Ready)
 * this means that the queue is currently not managing any futures. A future
 * may be submitted to the queue at a later time. At that point, a call to
 * [FuturesOrdered.pollNext] will either return the future's resolved value
 * **or** [Poll.Pending] if the future has not yet completed. When
 * multiple futures are submitted to the queue, [FuturesOrdered.pollNext]
 * will return [Poll.Pending] until the first future completes, even if
 * some of the later futures have already completed.
 *
 * Note that you can create a ready-made [FuturesOrdered] via the
 * [`collect`](Iterator.collect) method, or you can start with an empty queue
 * with the [FuturesOrdered.new] constructor.
 *
 * This type is only available when the `std` or `alloc` feature of this
 * library is activated, and it is activated by default.
 */
public open class FuturesOrdered<T : Future<Output>, Output> internal constructor(
    inProgressQueueCtorArg: FuturesUnordered<OrderWrapper<T>>,
    queuedOutputsCtorArg: BinaryHeap<OrderWrapper<Output>, Global>,
    public var nextIncomingIndex: Long,
    public var nextOutgoingIndex: Long,
) {
    public var inProgressQueue: FuturesUnordered<OrderWrapper<T>> = inProgressQueueCtorArg
        internal set

    public var queuedOutputs: BinaryHeap<OrderWrapper<Output>, Global> = queuedOutputsCtorArg
        internal set

    public companion object {
        public operator fun <T : Future<Output>, Output> invoke(
            inProgressQueue: FuturesUnordered<OrderWrapper<T>>,
            queuedOutputs: BinaryHeap<OrderWrapper<Output>, Global>,
            nextIncomingIndex: Long,
            nextOutgoingIndex: Long,
        ): FuturesOrdered<T, Output> = FuturesOrdered<T, Output>(
            inProgressQueueCtorArg = inProgressQueue,
            queuedOutputsCtorArg = queuedOutputs,
            nextIncomingIndex = nextIncomingIndex,
            nextOutgoingIndex = nextOutgoingIndex,
        )
    }
}

/**
 * Constructs a new, empty `FuturesOrdered`
 *
 * The returned [FuturesOrdered] does not contain any futures and, in
 * this state, [FuturesOrdered.pollNext] will return
 * [`Poll.Ready`](Poll.Ready).
 */
public fun <Output, Fut : Future<Output>> FuturesOrdered.Companion.new(): FuturesOrdered<Fut, Output> = FuturesOrdered(inProgressQueue = FuturesUnordered.new<Fut>(), queuedOutputs = BinaryHeap.new(), nextIncomingIndex = 0L, nextOutgoingIndex = 0L)

/**
 * Returns the number of futures contained in the queue.
 *
 * This represents the total number of in-flight futures, both
 * those currently processing and those that have completed but
 * which are waiting for earlier futures to complete.
 */
public fun <Output, Fut : Future<Output>> FuturesOrdered<Fut, Output>.len(): Int = this.inProgressQueue.len() + this.queuedOutputs.len()

/**
 * Returns `true` if the queue contains no futures
 */
public fun <Output, Fut : Future<Output>> FuturesOrdered<Fut, Output>.isEmpty(): Boolean = this.inProgressQueue.isEmpty() && this.queuedOutputs.isEmpty()

/**
 * Push a future into the queue.
 *
 * This function submits the given future to the internal set for managing.
 * This function will not call [`poll`](Future.poll) on the submitted
 * future. The caller must ensure that [FuturesOrdered.pollNext] is
 * called in order to receive task notifications.
 */
public fun <Output, Fut : Future<Output>> FuturesOrdered<Fut, Output>.push(future: Fut) {
    this.addLast(future)
}

/**
 * Pushes a future to the back of the queue.
 *
 * This function submits the given future to the internal set for managing.
 * This function will not call [`poll`](Future.poll) on the submitted
 * future. The caller must ensure that [FuturesOrdered.pollNext] is
 * called in order to receive task notifications.
 */
public fun <Output, Fut : Future<Output>> FuturesOrdered<Fut, Output>.pushBack(future: Fut) {
    val wrapped = OrderWrapper(data = future, index = this.nextIncomingIndex)
    this.nextIncomingIndex += 1L
    this.inProgressQueue.push(wrapped)
}

/**
 * Pushes a future to the front of the queue.
 *
 * This function submits the given future to the internal set for managing.
 * This function will not call [`poll`](Future.poll) on the submitted
 * future. The caller must ensure that [FuturesOrdered.pollNext] is
 * called in order to receive task notifications. This future will be
 * the next future to be returned complete.
 */
public fun <Output, Fut : Future<Output>> FuturesOrdered<Fut, Output>.pushFront(future: Fut) {
    val wrapped = OrderWrapper(data = future, index = this.nextOutgoingIndex - 1L)
    this.nextOutgoingIndex -= 1L
    this.inProgressQueue.push(wrapped)
}

public fun <Output, Fut : Future<Output>> defaultFuturesOrderedFut(): FuturesOrdered<Fut, Output> = FuturesOrdered.new<Fut>()

public fun <Output, Fut : Future<Output>> FuturesOrdered<Fut, Output>.pollNext(cx: Context): Poll<Output?> {
    val thisRef = this
    // Check to see if we've already received the next value
    when (val matchVal = thisRef.queuedOutputs.peekMut()) {
        null -> {}
        else -> {
            val nextOutput = matchVal
            if (nextOutput.index == thisRef.nextOutgoingIndex) {
                thisRef.nextOutgoingIndex += 1L
                return Poll.Ready(PeekMut.pop(nextOutput).data)
            }
        }
    }
    while (true) {
        when (val matchVal1 = ready(thisRef.inProgressQueue.pollNextUnpin(cx))) {
            null -> { return Poll.Ready(null) }
            else -> {
                val output = matchVal1
                if (output.index == thisRef.nextOutgoingIndex) {
                    thisRef.nextOutgoingIndex += 1L
                    return Poll.Ready(output.data)
                } else {
                    thisRef.queuedOutputs.push(output)
                }
            }
        }
    }
}

public fun <Output, Fut : Future<Output>> FuturesOrdered<Fut, Output>.sizeHint(): Pair<Int, Int?> {
    val len = this.len()
    return Pair(len, len)
}

public fun <Output, Fut : Future<Output>> FuturesOrdered<Fut, Output>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append("FuturesOrdered { ... }"); Result.Ok<Unit, Error>(Unit) }

public fun <Output, Fut : Future<Output>, T> fromIteratorFromIterFuturesOrderedFut(iter: T): FuturesOrdered<Fut, Output> where T : Iterable<Fut> {
    val acc = FuturesOrdered.new<Fut>()
    return iter.fold(acc, { acc1, item ->
        acc1.addLast(item)
        acc1
    })
}

public fun <Output, Fut : Future<Output>> FuturesOrdered<Fut, Output>.isTerminated(): Boolean = this.inProgressQueue.isTerminated() && this.queuedOutputs.isEmpty()

public fun <Output, Fut : Future<Output>, I> FuturesOrdered<Fut, Output>.extend(iter: I) where I : Iterable<Fut> {
    for (item in iter) {
        this.addLast(item)
    }
}
