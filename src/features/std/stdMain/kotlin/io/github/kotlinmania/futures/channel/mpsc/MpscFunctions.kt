package io.github.kotlinmania.futures.channel.mpsc

import io.github.kotlinmania.futures.channel.mpsc.queue.Queue
import io.github.kotlinmania.futures.core.task.internal.AtomicWaker
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex

/**
 * Creates a bounded mpsc channel for communicating between asynchronous tasks.
 *
 * Being bounded, this channel provides backpressure to ensure that the sender
 * outpaces the receiver by only a limited amount. The channel's capacity is
 * equal to `buffer + num - senders`. In other words, each sender gets a
 * guaranteed slot in the channel capacity, and on top of that there are
 * `buffer` "first come, first serve" slots available to all senders.
 *
 * The [Receiver] returned implements the [Stream] trait, while [Sender]
 * implements `Sink`.
 */
public fun <T> channel(buffer: Int): Pair<Sender<T>, Receiver<T>> {
    // Check that the requested buffer size does not exceed the maximum buffer
    // size permitted by the system.
    check(buffer < MAX_BUFFER) { "requested buffer size too large" }
    val inner = BoundedInner(buffer = buffer, state = AtomicUsize.new(INIT_STATE), messageQueue = Queue.new<T>(), parkedQueue = Queue.new<T>(), numSenders = AtomicUsize.new(1), recvTask = AtomicWaker.new())
    val tx = BoundedSenderInner(inner = inner.clone(), senderTask = Mutex.new(SenderTask.new()), maybeParked = false)
    val rx = Receiver(inner = inner)
    return Pair(Sender(tx), rx)
}

/**
 * Creates an unbounded mpsc channel for communicating between asynchronous
 * tasks.
 *
 * A `send` on this channel will always succeed as long as the receive half has
 * not been closed. If the receiver falls behind, messages will be arbitrarily
 * buffered.
 *
 * **Note** that the amount of available system memory is an implicit bound to
 * the channel. Using an `unbounded` channel has the ability of causing the
 * process to run out of memory. In this case, the process will be aborted.
 */
public fun <T> unbounded(): Pair<UnboundedSender<T>, UnboundedReceiver<T>> {
    val inner = UnboundedInner(state = AtomicUsize.new(INIT_STATE), messageQueue = Queue.new<T>(), numSenders = AtomicUsize.new(1), recvTask = AtomicWaker.new())
    val tx = UnboundedSenderInner(inner = inner.clone())
    val rx = UnboundedReceiver(inner = inner)
    return Pair(UnboundedSender(tx), rx)
}

//
//
// ===== Helpers =====
//
//
internal fun decodeState(num: Int): State = State(isOpen = num and OPEN_MASK == OPEN_MASK, numMessages = num and MAX_CAPACITY)

internal fun encodeState(state: State): Int {
    var num = state.numMessages
    if (state.isOpen) {
        num = num or OPEN_MASK
    }
    return num
}
