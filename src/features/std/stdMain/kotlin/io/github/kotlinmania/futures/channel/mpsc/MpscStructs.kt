package io.github.kotlinmania.futures.channel.mpsc

import io.github.kotlinmania.futures.channel.mpsc.queue.Queue
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.core.task.Waker
import io.github.kotlinmania.futures.core.task.internal.AtomicWaker
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.DebugTuple
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.hash.Hasher
import io.github.kotlinmania.rustlang.core.hash.hash
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.TypeLayout
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.len
import io.github.kotlinmania.rustlang.core.ptr.nonnull.NonNull
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.SeqCst
import io.github.kotlinmania.rustlang.core.sync.atomic.asPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.compareExchange
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchAnd
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchSub
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex

public open class UnboundedSenderInner<T>(
    // Channel state shared between the sender and receiver.
    public var inner: UnboundedInner<T>,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    // We never project Pin<SenderInner> to `Pin<T>`

    //
    //
    // ===== impl Sender =====
    //
    //
    public open fun pollReadyNb(): Poll<Result<Unit, SendError>> {
        val state = decodeState(this.inner.state.load(SeqCst))
        return if (state.isOpen) {
            Poll.Ready(Result.Ok(Unit))
        } else {
            Poll.Ready(Result.Err(SendError(kind = SendErrorKind.Disconnected)))
        }
    }

    // Push message to the queue and signal to the receiver
    public open fun queuePushAndSignal(msg: T) {
        // Push the message onto the message queue
        this.inner.messageQueue.push(msg)
        // Signal to the receiver that a message has been enqueued. If the
        // receiver is parked, this will unpark the task.
        this.inner.recvTask.wake()
    }

    // Increment the number of queued messages. Returns the resulting number.
    public open fun incNumMessages(): Int? {
        var curr = this.inner.state.load(SeqCst)
        while (true) {
            val state = decodeState(curr)
            // The receiver end closed the channel.
            if (!state.isOpen) {
                return null
            }
            // This probably is never hit? Odds are the process will run out of
            // memory first. It may be worth to return something else in this
            // case?
            check(state.numMessages < MAX_CAPACITY) { "buffer space exhausted; sending this messages would overflow the state" }
            state.numMessages += 1
            val next = encodeState(state)
            run {
                val matchVal = this.inner.state.compareExchange(curr, next, SeqCst, SeqCst)
                when (matchVal) { is Result.Ok -> {
                    return state.numMessages
                }; is Result.Err -> {
                    val actual = matchVal.errValue()
                    curr = actual
                } }
            }
        }
    }

    /**
     * Returns whether the senders send to the same receiver.
     */
    public open fun sameReceiver(other: UnboundedSenderInner<T>): Boolean = Arc.ptrEq(this.inner, other.inner)

    /**
     * Returns whether the sender send to this receiver.
     */
    public open fun isConnectedTo(inner: UnboundedInner<T>): Boolean = Arc.ptrEq(this.inner, inner)

    /**
     * Returns pointer to the Arc containing sender
     *
     * The returned pointer is not referenced and should be only used for hashing!
     */
    public open fun ptr(): ConstPtr = NonNull.from(this.inner).asPtr().asConstPtr()

    /**
     * Returns whether this channel is closed without needing a context.
     */
    public open fun isClosed(): Boolean = !decodeState(this.inner.state.load(SeqCst)).isOpen

    /**
     * Closes this channel from the sender side, preventing any new messages.
     */
    public open fun closeChannel() {
        // There's no need to park this sender, its dropping,
        // and we don't want to check for capacity, so skip
        // that stuff from `doSend`.
        this.inner.setClosed()
        this.inner.recvTask.wake()
    }

    public open fun clone(): UnboundedSenderInner<T> {
        // Since this atomic op isn't actually guarding any memory and we don't
        // care about any orderings besides the ordering on the single atomic
        // variable, a relaxed ordering is acceptable.
        var curr = this.inner.numSenders.load(SeqCst)
        while (true) {
            // If the maximum number of senders has been reached, then fail
            if (curr == MAX_BUFFER) {
                error("cannot clone `Sender` -- too many outstanding senders")
            }
            check(curr < MAX_BUFFER)
            val next = curr + 1
            run {
                val matchVal = this.inner.numSenders.compareExchange(curr, next, SeqCst, SeqCst)
                when (matchVal) { is Result.Ok -> {
                    // The ABA problem doesn't matter here. We only care that the
                    // number of senders never exceeds the maximum.
                    return UnboundedSenderInner(inner = this.inner.clone())
                }; is Result.Err -> {
                    val actual = matchVal.errValue()
                    curr = actual
                } }
            }
        }
    }

    public open fun drop() {
        // Ordering between variables don't matter here
        val prev = this.inner.numSenders.fetchSub(1, SeqCst)
        if (prev == 1) {
            this.closeChannel()
        }
    }

    public companion object
}

public open class BoundedSenderInner<T> internal constructor(
    // Channel state shared between the sender and receiver.
    public var inner: BoundedInner<T>,
    senderTaskCtorArg: Mutex<SenderTask>,
    // `true` if the sender might be blocked. This is an optimization to avoid
    // having to lock the mutex most of the time.
    public var maybeParked: Boolean,
) : AutoCloseable {
    // Handle to the task that is blocked on this sender. This handle is sent
    // to the receiver half in order to be notified when the sender becomes
    // unblocked.
    public var senderTask: Mutex<SenderTask> = senderTaskCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    /**
     * Attempts to send a message on this `Sender`, returning the message
     * if there was an error.
     */
    public open fun trySend(msg: T): Result<Unit, TrySendError<T>> {
        // If the sender is currently blocked, reject the message
        if (!this.pollUnparked(null).isReady()) {
            return Result.Err<Unit, TrySendError<T>>(TrySendError(err = SendError(kind = SendErrorKind.Full), value = msg))
        }
        // The channel has capacity to accept the message, so send it
        return this.doSendB(msg)
    }

    // Do the send without failing.
    // Can be called only by bounded sender.
    public open fun doSendB(msg: T): Result<Unit, TrySendError<T>> {
        // Anyone calling doSend *should* make sure there is room first,
        // but assert here for tests as a sanity check.
        check(this.pollUnparked(null).isReady())
        // First, increment the number of messages contained by the channel.
        // This operation will also atomically determine if the sender task
        // should be parked.
        //
        // `None` is returned in the case that the channel has been closed by the
        // receiver. This happens when `Receiver.close` is called or the
        // receiver is dropped.
        val parkSelf =
            when (val matchVal = this.incNumMessages()) {
                null -> {
                    return Result.Err<Unit, TrySendError<T>>(TrySendError(err = SendError(kind = SendErrorKind.Disconnected), value = msg))
                }
                else -> {
                    val numMessages = matchVal
                    // Block if the current number of pending messages has exceeded
                    // the configured buffer size
                    numMessages > this.inner.buffer
                }
            }
        // If the channel has reached capacity, then the sender task needs to
        // be parked. This will send the task handle on the parked task queue.
        //
        // However, when `doSend` is called while dropping the `Sender`,
        // `task.current()` can't be called safely. In this case, in order to
        // maintain internal consistency, a blank message is pushed onto the
        // parked task queue.
        if (parkSelf) {
            this.park()
        }
        this.queuePushAndSignal(msg)
        return Result.Ok<Unit, TrySendError<T>>(Unit)
    }

    // Push message to the queue and signal to the receiver
    public open fun queuePushAndSignal(msg: T) {
        // Push the message onto the message queue
        this.inner.messageQueue.push(msg)
        // Signal to the receiver that a message has been enqueued. If the
        // receiver is parked, this will unpark the task.
        this.inner.recvTask.wake()
    }

    // Increment the number of queued messages. Returns the resulting number.
    public open fun incNumMessages(): Int? {
        var curr = this.inner.state.load(SeqCst)
        while (true) {
            val state = decodeState(curr)
            // The receiver end closed the channel.
            if (!state.isOpen) {
                return null
            }
            // This probably is never hit? Odds are the process will run out of
            // memory first. It may be worth to return something else in this
            // case?
            check(state.numMessages < MAX_CAPACITY) { "buffer space exhausted; sending this messages would overflow the state" }
            state.numMessages += 1
            val next = encodeState(state)
            run {
                val matchVal = this.inner.state.compareExchange(curr, next, SeqCst, SeqCst)
                when (matchVal) { is Result.Ok -> {
                    return state.numMessages
                }; is Result.Err -> {
                    val actual = matchVal.errValue()
                    curr = actual
                } }
            }
        }
    }

    public open fun park() {
        run {
            val sender = this.senderTask.lock()
            (sender).deref().task = null
            (sender).deref().isParked = true
        }
        // Send handle over queue
        val t = this.senderTask.clone()
        this.inner.parkedQueue.push(t)
        // Check to make sure we weren't closed after we sent our task on the
        // queue
        val state = decodeState(this.inner.state.load(SeqCst))
        this.maybeParked = state.isOpen
    }

    /**
     * Polls the channel to determine if there is guaranteed capacity to send
     * at least one item without waiting.
     *
     * # Return value
     *
     * This method returns:
     *
     * - `Poll.Ready(Ok(_))` if there is sufficient capacity;
     * - `Poll.Pending` if the channel may not have
     *   capacity, in which case the current task is queued to be notified once
     *   capacity is available;
     * - `Poll.Ready(Err(SendError))` if the receiver has been dropped.
     */
    public open fun pollReady(cx: Context): Poll<Result<Unit, SendError>> {
        val state = decodeState(this.inner.state.load(SeqCst))
        if (!state.isOpen) {
            return Poll.Ready(Result.Err(SendError(kind = SendErrorKind.Disconnected)))
        }
        return this.pollUnparked(cx).map({ Result.Ok(it) })
    }

    /**
     * Returns whether the senders send to the same receiver.
     */
    public open fun sameReceiver(other: BoundedSenderInner<T>): Boolean = Arc.ptrEq(this.inner, other.inner)

    /**
     * Returns whether the sender send to this receiver.
     */
    public open fun isConnectedTo(receiver: BoundedInner<T>): Boolean = Arc.ptrEq(this.inner, receiver)

    /**
     * Returns pointer to the Arc containing sender
     *
     * The returned pointer is not referenced and should be only used for hashing!
     */
    public open fun ptr(): ConstPtr = NonNull.from(this.inner).asPtr().asConstPtr()

    /**
     * Returns whether this channel is closed without needing a context.
     */
    public open fun isClosed(): Boolean = !decodeState(this.inner.state.load(SeqCst)).isOpen

    /**
     * Closes this channel from the sender side, preventing any new messages.
     */
    public open fun closeChannel() {
        // There's no need to park this sender, its dropping,
        // and we don't want to check for capacity, so skip
        // that stuff from `doSend`.
        this.inner.setClosed()
        this.inner.recvTask.wake()
    }

    public open fun pollUnparked(cx: Context?): Poll<Unit> {
        // First check the `maybeParked` variable. This avoids acquiring the
        // lock in most cases
        return if (this.maybeParked) {
            // Get a lock on the task handle
            val task = this.senderTask.lock()
            if (!(task).deref().isParked) {
                this.maybeParked = false
                return Poll.Ready(Unit)
            }
            // At this point, an unpark request is pending, so there will be an
            // unpark sometime in the future. We just need to make sure that
            // the correct task will be notified.
            //
            // Update the task in case the `Sender` has been moved to another
            // task
            (task).deref().task = cx?.let({ cx1 -> cx1.waker().clone() })
            Poll.Pending
        } else {
            Poll.Ready(Unit)
        }
    }

    public open fun clone(): BoundedSenderInner<T> {
        // Since this atomic op isn't actually guarding any memory and we don't
        // care about any orderings besides the ordering on the single atomic
        // variable, a relaxed ordering is acceptable.
        var curr = this.inner.numSenders.load(SeqCst)
        while (true) {
            // If the maximum number of senders has been reached, then fail
            if (curr == this.inner.maxSenders()) {
                error("cannot clone `Sender` -- too many outstanding senders")
            }
            check(curr < this.inner.maxSenders())
            val next = curr + 1
            run {
                val matchVal = this.inner.numSenders.compareExchange(curr, next, SeqCst, SeqCst)
                when (matchVal) { is Result.Ok -> {
                    // The ABA problem doesn't matter here. We only care that the
                    // number of senders never exceeds the maximum.
                    return BoundedSenderInner(inner = this.inner.clone(), senderTask = Mutex.new(SenderTask.new()), maybeParked = false)
                }; is Result.Err -> {
                    val actual = matchVal.errValue()
                    curr = actual
                } }
            }
        }
    }

    public open fun drop() {
        // Ordering between variables don't matter here
        val prev = this.inner.numSenders.fetchSub(1, SeqCst)
        if (prev == 1) {
            this.closeChannel()
        }
    }

    public companion object {
        public operator fun <T> invoke(
            inner: BoundedInner<T>,
            senderTask: Mutex<SenderTask>,
            maybeParked: Boolean,
        ): BoundedSenderInner<T> = BoundedSenderInner<T>(
            inner = inner,
            senderTaskCtorArg = senderTask,
            maybeParked = maybeParked,
        )
    }
}

/**
 * The transmission end of a bounded mpsc channel.
 *
 * This value is created by the [channel] function.
 */
public open class Sender<T>(
    public var value: BoundedSenderInner<T>?,
) {
    public var field0: BoundedSenderInner<T>?
        get() = value
        set(v) {
            value = v
        }

    /**
     * Attempts to send a message on this `Sender`, returning the message
     * if there was an error.
     */
    public open fun trySend(msg: T): Result<Unit, TrySendError<T>> =
        when (val matchVal = this.value) {
            null -> {
                Result.Err<Unit, TrySendError<T>>(TrySendError(err = SendError(kind = SendErrorKind.Disconnected), value = msg))
            }
            else -> {
                val inner = matchVal
                inner.trySend(msg)
            }
        }

    /**
     * Send a message on the channel.
     *
     * This function should only be called after
     * [`pollReady`](Sender.pollReady) has reported that the channel is
     * ready to receive a message.
     */
    public open fun startSend(msg: T): Result<Unit, SendError> = this.trySend(msg).mapErr({ e -> e.err })

    /**
     * Polls the channel to determine if there is guaranteed capacity to send
     * at least one item without waiting.
     *
     * # Return value
     *
     * This method returns:
     *
     * - `Poll.Ready(Ok(_))` if there is sufficient capacity;
     * - `Poll.Pending` if the channel may not have
     *   capacity, in which case the current task is queued to be notified once
     *   capacity is available;
     * - `Poll.Ready(Err(SendError))` if the receiver has been dropped.
     */
    public open fun pollReady(cx: Context): Poll<Result<Unit, SendError>> {
        val inner = when (val tryResult = run { val optRecv0 = this.value; val optErr0 = SendError(kind = SendErrorKind.Disconnected); if (optRecv0 != null) Result.Ok<BoundedSenderInner<T>, SendError>(optRecv0) else Result.Err<BoundedSenderInner<T>, SendError>(optErr0) }) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        return inner.pollReady(cx)
    }

    /**
     * Returns whether this channel is closed without needing a context.
     */
    public open fun isClosed(): Boolean = (this.value?.let({ it.isClosed() }) ?: true)

    /**
     * Closes this channel from the sender side, preventing any new messages.
     */
    public open fun closeChannel() {
        when (val matchVal = this.value) {
            null -> {}
            else -> {
                val inner = matchVal
                inner.closeChannel()
            }
        }
    }

    /**
     * Disconnects this sender from the channel, closing it if there are no more senders left.
     */
    public open fun disconnect() {
        this.value = null
    }

    /**
     * Returns whether the senders send to the same receiver.
     */
    public open fun sameReceiver(other: Sender<T>): Boolean =
        run {
            val matchVal = Pair(this.value, other.value)
            when {
                matchVal.first != null && matchVal.second != null -> {
                    val inner = matchVal.first!!
                    val other1 = matchVal.second!!
                    inner.sameReceiver(other1)
                }
                else -> false
            }
        }

    /**
     * Returns whether the sender send to this receiver.
     */
    public open fun isConnectedTo(receiver: Receiver<T>): Boolean =
        run {
            val matchVal = Pair(this.value, receiver.inner)
            when {
                matchVal.first != null && matchVal.second != null -> {
                    val inner = matchVal.first!!
                    val receiver1 = matchVal.second!!
                    inner.isConnectedTo(receiver1)
                }
                else -> false
            }
        }

    /**
     * Hashes the receiver into the provided hasher
     */
    public open fun <H> hashReceiver(hasher: H) where H : Hasher {
        val ptr = this.value?.let({ inner -> inner.ptr() })
        ptr.hash(hasher)
    }

    public open fun clone(): Sender<T> = Sender(this.value)

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Sender").field("closed", this.isClosed()).finish(); Result.Ok<Unit, Error>(Unit) }

    public companion object
}

/**
 * The transmission end of an unbounded mpsc channel.
 *
 * This value is created by the [unbounded] function.
 */
public open class UnboundedSender<T>(
    public var value: UnboundedSenderInner<T>?,
) {
    public var field0: UnboundedSenderInner<T>?
        get() = value
        set(v) {
            value = v
        }

    /**
     * Check if the channel is ready to receive a message.
     */
    public open fun pollReady(arg0: Context): Poll<Result<Unit, SendError>> {
        val inner = when (val tryResult = run { val optRecv1 = this.value; val optErr1 = SendError(kind = SendErrorKind.Disconnected); if (optRecv1 != null) Result.Ok<UnboundedSenderInner<T>, SendError>(optRecv1) else Result.Err<UnboundedSenderInner<T>, SendError>(optErr1) }) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        return inner.pollReadyNb()
    }

    /**
     * Returns whether this channel is closed without needing a context.
     */
    public open fun isClosed(): Boolean = (this.value?.let({ it.isClosed() }) ?: true)

    /**
     * Closes this channel from the sender side, preventing any new messages.
     */
    public open fun closeChannel() {
        when (val matchVal = this.value) {
            null -> {}
            else -> {
                val inner = matchVal
                inner.closeChannel()
            }
        }
    }

    /**
     * Disconnects this sender from the channel, closing it if there are no more senders left.
     */
    public open fun disconnect() {
        this.value = null
    }

    // Do the send without parking current task.
    public open fun doSendNb(msg: T): Result<Unit, TrySendError<T>> {
        when (val matchVal = this.value) {
            null -> {}
            else -> {
                val inner = matchVal
                if (inner.incNumMessages() != null) {
                    inner.queuePushAndSignal(msg)
                    return Result.Ok<Unit, TrySendError<T>>(Unit)
                }
            }
        }
        return Result.Err<Unit, TrySendError<T>>(TrySendError(err = SendError(kind = SendErrorKind.Disconnected), value = msg))
    }

    /**
     * Send a message on the channel.
     *
     * This method should only be called after `pollReady` has been used to
     * verify that the channel is ready to receive a message.
     */
    public open fun startSend(msg: T): Result<Unit, SendError> = this.doSendNb(msg).mapErr({ e -> e.err })

    /**
     * Sends a message along this channel.
     *
     * This is an unbounded sender, so this function differs from `Sink.send`
     * by ensuring the return type reflects that the channel is always ready to
     * receive messages.
     */
    public open fun unboundedSend(msg: T): Result<Unit, TrySendError<T>> = this.doSendNb(msg)

    /**
     * Returns whether the senders send to the same receiver.
     */
    public open fun sameReceiver(other: UnboundedSender<T>): Boolean =
        run {
            val matchVal = Pair(this.value, other.value)
            when {
                matchVal.first != null && matchVal.second != null -> {
                    val inner = matchVal.first!!
                    val other1 = matchVal.second!!
                    inner.sameReceiver(other1)
                }
                else -> false
            }
        }

    /**
     * Returns whether the sender send to this receiver.
     */
    public open fun isConnectedTo(receiver: UnboundedReceiver<T>): Boolean =
        run {
            val matchVal = Pair(this.value, receiver.inner)
            when {
                matchVal.first != null && matchVal.second != null -> {
                    val inner = matchVal.first!!
                    val receiver1 = matchVal.second!!
                    inner.isConnectedTo(receiver1)
                }
                else -> false
            }
        }

    /**
     * Hashes the receiver into the provided hasher
     */
    public open fun <H> hashReceiver(hasher: H) where H : Hasher {
        val ptr = this.value?.let({ inner -> inner.ptr() })
        ptr.hash(hasher)
    }

    /**
     * Return the number of messages in the queue or 0 if channel is disconnected.
     */
    public open fun len(): Int =
        when (val matchVal = this.value) {
            null -> {
                0
            }
            else -> {
                val sender = matchVal
                decodeState(sender.inner.state.load(SeqCst)).numMessages
            }
        }

    /**
     * Return false is channel has no queued messages, true otherwise.
     */
    public open fun isEmpty(): Boolean = this.len() == 0

    public open fun clone(): UnboundedSender<T> = UnboundedSender(this.value)

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "UnboundedSender").field("closed", this.isClosed()).finish(); Result.Ok<Unit, Error>(Unit) }

    public companion object
}

/**
 * The receiving end of a bounded mpsc channel.
 *
 * This value is created by the [channel] function.
 */
public open class Receiver<T>(
    public var inner: BoundedInner<T>?,
) : FusedStream, Stream {
    //
    //
    // ===== impl Receiver =====
    //
    //

    /**
     * Closes the receiving half of a channel, without dropping it.
     *
     * This prevents any further messages from being sent on the channel while
     * still enabling the receiver to drain messages that are buffered.
     */
    public open fun close() {
        when (val matchVal = this.inner) {
            null -> {}
            else -> {
                val inner = matchVal
                inner.setClosed()
                // Wake up any threads waiting as they'll see that we've closed the
                // channel and will continue on their merry way.
                while (true) {
                    val matchVal1 = inner.parkedQueue.popSpin()
                    if (matchVal1 == null) break
                    val task = matchVal1
                    task.lock().deref().notify()
                }
            }
        }
    }

    /**
     * Tries to receive the next message without notifying a context if empty.
     *
     * It is not recommended to call this function from inside of a future,
     * only when you've otherwise arranged to be notified when the channel is
     * no longer empty.
     *
     * This function returns:
     * * `Ok(Some(t))` when message is fetched
     * * `Ok(None)` when channel is closed and no messages left in the queue
     * * `Err(e)` when there are no messages available, but channel is not yet closed
     */
    public open fun tryNext(): Result<T?, TryRecvError> =
        when (val matchVal = this.nextMessage()) {
            is Poll.Ready -> {
                val (msg) = matchVal
                Result.Ok<T?, TryRecvError>(msg)
            }
            Poll.Pending -> Result.Err<T?, TryRecvError>(TryRecvError(priv = Unit))
        }

    public open fun nextMessage(): Poll<T?> {
        val inner1 =
            when (val matchVal = this.inner) {
                null -> { return Poll.Ready(null) }
                else -> {
                    val inner = matchVal
                    inner
                }
            }
        // Pop off a message
        return when (val matchVal1 = inner1.messageQueue.popSpin()) {
            null -> {
                val state = decodeState(inner1.state.load(SeqCst))
                if (state.isClosed()) {
                    // If closed flag is set AND there are no pending messages
                    // it means end of stream
                    this.inner = null
                    Poll.Ready(null)
                } else {
                    // If queue is open, we need to return Pending
                    // to be woken up when new messages arrive.
                    // If queue is closed but numMessages is non-zero,
                    // it means that senders updated the state,
                    // but didn't put message to queue yet,
                    // so we need to park until sender unparks the task
                    // after queueing the message.
                    Poll.Pending
                }
            }
            else -> {
                val msg = matchVal1
                // If there are any parked task handles in the parked queue,
                // pop one and unpark it.
                this.unparkOne()
                // Decrement number of messages
                this.decNumMessages()
                Poll.Ready(msg)
            }
        }
    }

    // Unpark a single task handle if there is one pending in the parked queue
    public open fun unparkOne() {
        when (val matchVal = this.inner) {
            null -> {}
            else -> {
                val inner = matchVal
                when (val matchVal1 = inner.parkedQueue.popSpin()) {
                    null -> {}
                    else -> {
                        val task = matchVal1
                        task.lock().deref().notify()
                    }
                }
            }
        }
    }

    public open fun decNumMessages() {
        when (val matchVal = this.inner) {
            null -> {}
            else -> {
                val inner = matchVal
                // OPEN_MASK is highest bit, so it's unaffected by subtraction
                // unless there's underflow, and we know there's no underflow
                // because number of messages at this point is always > 0.
                inner.state.fetchSub(1, SeqCst)
            }
        }
    }

    // The receiver does not ever take a Pin to the inner T

    public open fun isTerminated(): Boolean = this.inner == null

    public open fun pollNext(cx: Context): Poll<T?> {
        // Try to read a message off of the message queue.
        return when (val matchVal = this.nextMessage()) {
            is Poll.Ready -> {
                val (msg) = matchVal
                if (msg == null) {
                    this.inner = null
                }
                Poll.Ready(msg)
            }
            Poll.Pending -> {
                // There are no messages to read, in this case, park.
                this.inner!!.recvTask.register(cx.waker())
                // Check queue again after parking to prevent race condition:
                // a message could be added to the queue after previous `nextMessage`
                // before `register` call.
                this.nextMessage()
            }
        }
    }

    public open fun sizeHint(): Pair<Int, Int?> =
        when (val matchVal = this.inner) {
            null -> {
                Pair(0, 0)
            }
            else -> {
                val inner = matchVal
                decodeState(inner.state.load(SeqCst)).sizeHint()
            }
        }

    public open fun drop() {
        // Drain the channel of all pending messages
        this.close()
        if (this.inner != null) {
            while (true) {
                run {
                    val matchVal = this.nextMessage()
                    when {
                        matchVal is Poll.Ready && matchVal.value != null -> {}
                        matchVal is Poll.Ready && matchVal.value == null -> { break }
                        else -> {
                            val state = decodeState(this.inner!!.state.load(SeqCst))
                            // If the channel is closed, then there is no need to park.
                            if (state.isClosed()) {
                                break
                            }
                            // Note: Spinning isn't ideal, it might be worth
                            // investigating using a condvar or some other strategy
                            // here. That said, if this case is hit, then another thread
                            // is about to push the value into the queue and this isn't
                            // the only spinlock in the impl right now.
                            Thread.yieldNow()
                        }
                    }
                }
            }
        }
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> {
        val closed =
            when (val matchVal = this.inner) {
                null -> {
                    false
                }
                else -> {
                    val inner = matchVal
                    decodeState(inner.state.load(SeqCst)).isClosed()
                }
            }
        return run { DebugStruct(f, "Receiver").field("closed", closed).finish(); Result.Ok<Unit, Error>(Unit) }
    }

    public companion object
}

/**
 * The receiving end of an unbounded mpsc channel.
 *
 * This value is created by the [unbounded] function.
 */
public open class UnboundedReceiver<T>(
    public var inner: UnboundedInner<T>?,
) : FusedStream, Stream {
    // `Pin<UnboundedReceiver<T >>` is never projected to `Pin<T>`

    /**
     * Closes the receiving half of a channel, without dropping it.
     *
     * This prevents any further messages from being sent on the channel while
     * still enabling the receiver to drain messages that are buffered.
     */
    public open fun close() {
        when (val matchVal = this.inner) {
            null -> {}
            else -> {
                val inner = matchVal
                inner.setClosed()
            }
        }
    }

    /**
     * Tries to receive the next message without notifying a context if empty.
     *
     * It is not recommended to call this function from inside of a future,
     * only when you've otherwise arranged to be notified when the channel is
     * no longer empty.
     *
     * This function returns:
     * * `Ok(Some(t))` when message is fetched
     * * `Ok(None)` when channel is closed and no messages left in the queue
     * * `Err(e)` when there are no messages available, but channel is not yet closed
     */
    public open fun tryNext(): Result<T?, TryRecvError> =
        when (val matchVal = this.nextMessage()) {
            is Poll.Ready -> {
                val (msg) = matchVal
                Result.Ok<T?, TryRecvError>(msg)
            }
            Poll.Pending -> Result.Err<T?, TryRecvError>(TryRecvError(priv = Unit))
        }

    public open fun nextMessage(): Poll<T?> {
        val inner1 =
            when (val matchVal = this.inner) {
                null -> { return Poll.Ready(null) }
                else -> {
                    val inner = matchVal
                    inner
                }
            }
        // Pop off a message
        return when (val matchVal1 = inner1.messageQueue.popSpin()) {
            null -> {
                val state = decodeState(inner1.state.load(SeqCst))
                if (state.isClosed()) {
                    // If closed flag is set AND there are no pending messages
                    // it means end of stream
                    this.inner = null
                    Poll.Ready(null)
                } else {
                    // If queue is open, we need to return Pending
                    // to be woken up when new messages arrive.
                    // If queue is closed but numMessages is non-zero,
                    // it means that senders updated the state,
                    // but didn't put message to queue yet,
                    // so we need to park until sender unparks the task
                    // after queueing the message.
                    Poll.Pending
                }
            }
            else -> {
                val msg = matchVal1
                // Decrement number of messages
                this.decNumMessages()
                Poll.Ready(msg)
            }
        }
    }

    public open fun decNumMessages() {
        when (val matchVal = this.inner) {
            null -> {}
            else -> {
                val inner = matchVal
                // OPEN_MASK is highest bit, so it's unaffected by subtraction
                // unless there's underflow, and we know there's no underflow
                // because number of messages at this point is always > 0.
                inner.state.fetchSub(1, SeqCst)
            }
        }
    }

    public open fun isTerminated(): Boolean = this.inner == null

    public open fun pollNext(cx: Context): Poll<T?> {
        // Try to read a message off of the message queue.
        return when (val matchVal = this.nextMessage()) {
            is Poll.Ready -> {
                val (msg) = matchVal
                if (msg == null) {
                    this.inner = null
                }
                Poll.Ready(msg)
            }
            Poll.Pending -> {
                // There are no messages to read, in this case, park.
                this.inner!!.recvTask.register(cx.waker())
                // Check queue again after parking to prevent race condition:
                // a message could be added to the queue after previous `nextMessage`
                // before `register` call.
                this.nextMessage()
            }
        }
    }

    public open fun sizeHint(): Pair<Int, Int?> =
        when (val matchVal = this.inner) {
            null -> {
                Pair(0, 0)
            }
            else -> {
                val inner = matchVal
                decodeState(inner.state.load(SeqCst)).sizeHint()
            }
        }

    public open fun drop() {
        // Drain the channel of all pending messages
        this.close()
        if (this.inner != null) {
            while (true) {
                run {
                    val matchVal = this.nextMessage()
                    when {
                        matchVal is Poll.Ready && matchVal.value != null -> {}
                        matchVal is Poll.Ready && matchVal.value == null -> { break }
                        else -> {
                            val state = decodeState(this.inner!!.state.load(SeqCst))
                            // If the channel is closed, then there is no need to park.
                            if (state.isClosed()) {
                                break
                            }
                            // Note: Spinning isn't ideal, it might be worth
                            // investigating using a condvar or some other strategy
                            // here. That said, if this case is hit, then another thread
                            // is about to push the value into the queue and this isn't
                            // the only spinlock in the impl right now.
                            Thread.yieldNow()
                        }
                    }
                }
            }
        }
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> {
        val closed =
            when (val matchVal = this.inner) {
                null -> {
                    false
                }
                else -> {
                    val inner = matchVal
                    decodeState(inner.state.load(SeqCst)).isClosed()
                }
            }
        return run { DebugStruct(f, "Receiver").field("closed", closed).finish(); Result.Ok<Unit, Error>(Unit) }
    }

    public companion object
}

/**
 * The error type for [`Sender`s](Sender) used as `Sink`s.
 */
public open class SendError(
    public var kind: SendErrorKind,
) : io.github.kotlinmania.rustlang.core.error.Error {
    public open fun clone(): SendError = SendError(kind)

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        if (this.isFull()) {
            run { f.append("send failed because channel is full"); Result.Ok<Unit, Error>(Unit) }
        } else {
            run { f.append("send failed because receiver is gone"); Result.Ok<Unit, Error>(Unit) }
        }

    /**
     * Returns `true` if this error is a result of the channel being full.
     */
    public open fun isFull(): Boolean =
        when (this.kind) {
            SendErrorKind.Full -> true
            else -> false
        }

    /**
     * Returns `true` if this error is a result of the receiver being dropped.
     */
    public open fun isDisconnected(): Boolean =
        when (this.kind) {
            SendErrorKind.Disconnected -> true
            else -> false
        }

    public companion object
}

/**
 * The error type returned from [`trySend`](Sender.trySend).
 */
public open class TrySendError<T>(
    public var err: SendError,
    public var value: T,
) {
    public open fun clone(): TrySendError<T> = TrySendError(err, value)

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "TrySendError").field("kind", this.err.kind).finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun fmtDisplay(f: StringBuilder): Result<Unit, Error> =
        if (this.isFull()) {
            run { f.append("send failed because channel is full"); Result.Ok<Unit, Error>(Unit) }
        } else {
            run { f.append("send failed because receiver is gone"); Result.Ok<Unit, Error>(Unit) }
        }

    /**
     * Returns `true` if this error is a result of the channel being full.
     */
    public open fun isFull(): Boolean = this.err.isFull()

    /**
     * Returns `true` if this error is a result of the receiver being dropped.
     */
    public open fun isDisconnected(): Boolean = this.err.isDisconnected()

    /**
     * Returns the message that was attempted to be sent but failed.
     */
    public open fun intoInner(): T = this.value

    /**
     * Drops the message and converts into a `SendError`.
     */
    public open fun intoSendError(): SendError = this.err

    public companion object
}

/**
 * The error type returned from [`tryNext`](Receiver.tryNext).
 */
public open class TryRecvError(
    public var priv: Unit,
) : io.github.kotlinmania.rustlang.core.error.Error {
    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugTuple(f, "TryRecvError").finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun fmtDisplay(f: StringBuilder): Result<Unit, Error> = run { f.append("receiver channel is empty"); Result.Ok<Unit, Error>(Unit) }

    public companion object {
        public fun typeLayout(): TypeLayout<TryRecvError> =
            object : TypeLayout<TryRecvError> {
                override val alignBytes: Long = 1L
                override val sizeBytes: Long = 0L
                override fun readNative(addr: Long): TryRecvError =
                    TryRecvError(
                        (PrimitiveLayouts.UNIT).readNative(addr),
                    )
                override fun writeNative(addr: Long, value: TryRecvError) {
                    (PrimitiveLayouts.UNIT).writeNative(addr, value.priv)
                }
                override fun readBytes(buf: ByteArray, offset: Int): TryRecvError =
                    TryRecvError(
                        (PrimitiveLayouts.UNIT).readBytes(buf, offset),
                    )
                override fun writeBytes(buf: ByteArray, offset: Int, value: TryRecvError) {
                    (PrimitiveLayouts.UNIT).writeBytes(buf, offset, value.priv)
                }
            }
    }
}

public open class UnboundedInner<T>(
    // Internal channel state. Consists of the number of messages stored in the
    // channel as well as a flag signalling that the channel is closed.
    public var state: AtomicUsize,
    // Atomic, FIFO queue used to send messages to the receiver
    public var messageQueue: Queue<T>,
    // Number of senders in existence
    public var numSenders: AtomicUsize,
    // Handle to the receiver's task.
    public var recvTask: AtomicWaker,
) {
    //
    //
    // ===== impl Inner =====
    //
    //
    // Clear `open` flag in the state, keep `numMessages` intact.
    public open fun setClosed() {
        val curr = this.state.load(SeqCst)
        if (!decodeState(curr).isOpen) {
            return
        }
        this.state.fetchAnd(OPEN_MASK.inv(), SeqCst)
    }

    public companion object
}

public open class BoundedInner<T> internal constructor(
    // Max buffer size of the channel. If `None` then the channel is unbounded.
    public var buffer: Int,
    // Internal channel state. Consists of the number of messages stored in the
    // channel as well as a flag signalling that the channel is closed.
    public var state: AtomicUsize,
    // Atomic, FIFO queue used to send messages to the receiver
    public var messageQueue: Queue<T>,
    parkedQueueCtorArg: Queue<Mutex<SenderTask>>,
    // Number of senders in existence
    public var numSenders: AtomicUsize,
    // Handle to the receiver's task.
    public var recvTask: AtomicWaker,
) {
    // Atomic, FIFO queue used to send parked task handles to the receiver.
    public var parkedQueue: Queue<Mutex<SenderTask>> = parkedQueueCtorArg
        internal set

    // The return value is such that the total number of messages that can be
    // enqueued into the channel will never exceed MAX_CAPACITY
    public open fun maxSenders(): Int = MAX_CAPACITY - this.buffer

    // Clear `open` flag in the state, keep `numMessages` intact.
    public open fun setClosed() {
        val curr = this.state.load(SeqCst)
        if (!decodeState(curr).isOpen) {
            return
        }
        this.state.fetchAnd(OPEN_MASK.inv(), SeqCst)
    }

    public companion object {
        public operator fun <T> invoke(
            buffer: Int,
            state: AtomicUsize,
            messageQueue: Queue<T>,
            parkedQueue: Queue<Mutex<SenderTask>>,
            numSenders: AtomicUsize,
            recvTask: AtomicWaker,
        ): BoundedInner<T> = BoundedInner<T>(
            buffer = buffer,
            state = state,
            messageQueue = messageQueue,
            parkedQueueCtorArg = parkedQueue,
            numSenders = numSenders,
            recvTask = recvTask,
        )
    }
}

// Struct representation of `Inner.state`.
public open class State(
    // `true` when the channel is open
    public var isOpen: Boolean,
    // Number of messages in the channel
    public var numMessages: Int,
) {
    public open fun clone(): State = State(isOpen, numMessages)

    public open fun isClosed(): Boolean = !this.isOpen && this.numMessages == 0

    public open fun sizeHint(): Pair<Int, Int?> =
        if (this.isOpen) {
            Pair(this.numMessages, null)
        } else {
            Pair(this.numMessages, this.numMessages)
        }

    public companion object {
        public fun typeLayout(): TypeLayout<State> =
            object : TypeLayout<State> {
                override val alignBytes: Long = 4L
                override val sizeBytes: Long = 8L
                override fun readNative(addr: Long): State =
                    State(
                        (PrimitiveLayouts.BOOL).readNative(addr),
                        (PrimitiveLayouts.USIZE32).readNative(addr + 4L),
                    )
                override fun writeNative(addr: Long, value: State) {
                    (PrimitiveLayouts.BOOL).writeNative(addr, value.isOpen)
                    (PrimitiveLayouts.USIZE32).writeNative(addr + 4L, value.numMessages)
                }
                override fun readBytes(buf: ByteArray, offset: Int): State =
                    State(
                        (PrimitiveLayouts.BOOL).readBytes(buf, offset),
                        (PrimitiveLayouts.USIZE32).readBytes(buf, offset + 4),
                    )
                override fun writeBytes(buf: ByteArray, offset: Int, value: State) {
                    (PrimitiveLayouts.BOOL).writeBytes(buf, offset, value.isOpen)
                    (PrimitiveLayouts.USIZE32).writeBytes(buf, offset + 4, value.numMessages)
                }
            }
    }
}

// Sent to the consumer to wake up blocked producers
public open class SenderTask(
    public var task: Waker?,
    public var isParked: Boolean,
) {
    public open fun notify() {
        this.isParked = false
        when (val matchVal = this.task.also { this.task = null }) {
            null -> {}
            else -> {
                val task = matchVal
                task.wake()
            }
        }
    }

    public companion object {
        public fun new(): SenderTask = SenderTask(task = null, isParked = false)
    }
}
