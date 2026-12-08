// port-lint: source oneshot.rs
package io.github.kotlinmania.futures.channel.oneshot

import io.github.kotlinmania.futures.channel.lock.Lock
import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.core.task.Waker
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.SeqCst
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store

// A channel for sending a single message between asynchronous tasks.
//
// This is a single-producer, single-consumer channel.

/**
 * A future for a value that will be provided by another asynchronous task.
 *
 * This is created by the [channel] function.
 */
public open class Receiver<T>(
    public var inner: Inner<T>,
) : Future<Result<T, Canceled>>, FusedFuture {
    // The channels do not ever project Pin to the inner T

    /**
     * Gracefully close this receiver, preventing any subsequent attempts to
     * send to it.
     *
     * Any `send` operation which happens after this method returns is
     * guaranteed to fail. After calling this method, you can use
     * [`Receiver.poll`](core.future.Future.poll) to determine whether a
     * message had previously been sent.
     */
    public open fun close() {
        this.inner.closeRx()
    }

    /**
     * Attempts to receive a message outside of the context of a task.
     *
     * Does not schedule a task wakeup or have any other side effects.
     *
     * A return value of `None` must be considered immediately stale (out of
     * date) unless [`close`](Receiver.close) has been called first.
     *
     * Returns an error if the sender was dropped.
     */
    public open fun tryRecv(): Result<T?, Canceled> = this.inner.tryRecv()

    public open fun poll(cx: Context): Poll<Result<T, Canceled>> = this.inner.recv(cx)

    public open fun isTerminated(): Boolean {
        return if (this.inner.complete.load(SeqCst)) {
            when (val matchVal = this.inner.data.tryLock()) {
                null -> {}
                else -> {
                    val slot = matchVal
                    if (slot.isSome()) {
                        return false
                    }
                }
            }
            true
        } else {
            false
        }
    }

    public open fun drop() {
        this.inner.dropRx()
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Receiver").field("complete", this.inner.complete).finish(); Result.Ok<Unit, Error>(Unit) }

    public companion object
}

/**
 * A means of transmitting a single value to another task.
 *
 * This is created by the [channel] function.
 */
public open class Sender<T>(
    public var inner: Inner<T>,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    /**
     * Completes this oneshot with a successful result.
     *
     * This function will consume `self` and indicate to the other end, the
     * [Receiver], that the value provided is the result of the computation
     * this represents.
     *
     * If the value is successfully enqueued for the remote end to receive,
     * then `Ok(())` is returned. If the receiving end was dropped before
     * this function was called, however, then `Err(t)` is returned.
     */
    public open fun send(t: T): Result<Unit, T> = this.inner.send(t)

    /**
     * Polls this `Sender` half to detect whether its associated
     * [Receiver] has been dropped.
     *
     * # Return values
     *
     * If `Ready(())` is returned then the associated `Receiver` has been
     * dropped, which means any work required for sending should be canceled.
     *
     * If `Pending` is returned then the associated `Receiver` is still
     * alive and may be able to receive a message if sent. The current task,
     * however, is scheduled to receive a notification if the corresponding
     * `Receiver` goes away.
     */
    public open fun pollCanceled(cx: Context): Poll<Unit> = this.inner.pollCanceled(cx)

    /**
     * Creates a future that resolves when this `Sender`s corresponding
     * [Receiver] half has hung up.
     *
     * This is a utility wrapping [`pollCanceled`](Sender.pollCanceled)
     * to expose a [Future].
     */
    public open fun cancellation(): Cancellation<T> = Cancellation(inner = this)

    /**
     * Tests to see whether this `Sender`s corresponding `Receiver`
     * has been dropped.
     *
     * Unlike [`pollCanceled`](Sender.pollCanceled), this function does not
     * enqueue a task for wakeup upon cancellation, but merely reports the
     * current state, which may be subject to concurrent modification.
     */
    public open fun isCanceled(): Boolean = this.inner.isCanceled()

    /**
     * Tests to see whether this `Sender` is connected to the given `Receiver`. That is, whether
     * they were created by the same call to `channel`.
     */
    public open fun isConnectedTo(receiver: Receiver<T>): Boolean = Arc.ptrEq(this.inner, receiver.inner)

    public open fun drop() {
        this.inner.dropTx()
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "Sender").field("complete", this.inner.complete).finish(); Result.Ok<Unit, Error>(Unit) }

    public companion object
}

/**
 * Internal state of the `Receiver`/`Sender` pair above. This is all used as
 * the internal synchronization between the two for send/recv operations.
 */
public open class Inner<T> internal constructor(
    /**
     * Indicates whether this oneshot is complete yet. This is filled in both
     * by `Sender.drop` and by `Receiver.drop`, and both sides interpret it
     * appropriately.
     *
     * For `Receiver`, if this is `true`, then it's guaranteed that `data` is
     * unlocked and ready to be inspected.
     *
     * For `Sender` if this is `true` then the oneshot has gone away and it
     * can return ready from `pollCanceled`.
     */
    public var complete: AtomicBool,
    /**
     * The actual data being transferred as part of this `Receiver`. This is
     * filled in by `Sender.complete` and read by `Receiver.poll`.
     *
     * Note that this is protected by `Lock`, but it is in theory safe to
     * replace with an `UnsafeCell` as it's actually protected by `complete`
     * above. I wouldn't recommend doing this, however, unless someone is
     * supremely confident in the various atomic orderings here and there.
     */
    public var data: Lock<T?>,
    rxTaskCtorArg: Lock<Waker?>,
    txTaskCtorArg: Lock<Waker?>,
) {
    /**
     * Field to store the task which is blocked in `Receiver.poll`.
     *
     * This is filled in when a oneshot is polled but not ready yet. Note that
     * the `Lock` here, unlike in `data` above, is important to resolve races.
     * Both the `Receiver` and the `Sender` halves understand that if they
     * can't acquire the lock then some important interference is happening.
     */
    public var rxTask: Lock<Waker?> = rxTaskCtorArg
        internal set

    /**
     * Like `rxTask` above, except for the task blocked in
     * `Sender.pollCanceled`. Additionally, `Lock` cannot be `UnsafeCell`.
     */
    public var txTask: Lock<Waker?> = txTaskCtorArg
        internal set

    public open fun send(t: T): Result<Unit, T> {
        if (this.complete.load(SeqCst)) {
            return Result.Err<Unit, T>(t)
        }
        // Note that this lock acquisition may fail if the receiver
        // is closed and sets the `complete` flag to `true`, whereupon
        // the receiver may call `poll()`.
        return when (val matchVal = this.data.tryLock()) {
            null -> {
                // Must have been closed
                Result.Err<Unit, T>(t)
            }
            else -> {
                var slot = matchVal
                check(slot.isNone())
                slot = t
                drop(slot)
                // If the receiver called `close()` between the check at the
                // start of the function, and the lock being released, then
                // the receiver may not be around to receive it, so try to
                // pull it back out.
                if (this.complete.load(SeqCst)) {
                    // If lock acquisition fails, then receiver is actually
                    // receiving it, so we're good.
                    when (val matchVal1 = this.data.tryLock()) {
                        null -> {}
                        else -> {
                            val slot1 = matchVal1
                            when (val matchVal2 = slot1.take()) {
                                null -> {}
                                else -> {
                                    val t1 = matchVal2
                                    return Result.Err<Unit, T>(t1)
                                }
                            }
                        }
                    }
                }
                Result.Ok<Unit, T>(Unit)
            }
        }
    }

    public open fun pollCanceled(cx: Context): Poll<Unit> {
        // Fast path up first, just read the flag and see if our other half is
        // gone. This flag is set both in our destructor and the oneshot
        // destructor, but our destructor hasn't run yet so if it's set then the
        // oneshot is gone.
        if (this.complete.load(SeqCst)) {
            return Poll.Ready(Unit)
        }
        // If our other half is not gone then we need to park our current task
        // and move it into the `txTask` slot to get notified when it's
        // actually gone.
        //
        // If `tryLock` fails, then the `Receiver` is in the process of using
        // it, so we can deduce that it's now in the process of going away and
        // hence we're canceled. If it succeeds then we just store our handle.
        //
        // Crucially we then check `complete` *again* before we return.
        // While we were storing our handle inside `txTask` the
        // `Receiver` may have been dropped. The first thing it does is set the
        // flag, and if it fails to acquire the lock it assumes that we'll see
        // the flag later on. So... we then try to see the flag later on!
        val handle = cx.waker().clone()
        when (val matchVal = this.txTask.tryLock()) {
            null -> { return Poll.Ready(Unit) }
            else -> {
                var p = matchVal
                p = handle
            }
        }
        return if (this.complete.load(SeqCst)) {
            Poll.Ready(Unit)
        } else {
            Poll.Pending
        }
    }

    public open fun isCanceled(): Boolean = this.complete.load(SeqCst)

    public open fun dropTx() {
        // Flag that we're a completed `Sender` and try to wake up a receiver.
        // Whether or not we actually stored any data will get picked up and
        // translated to either an item or cancellation.
        //
        // Note that if we fail to acquire the `rxTask` lock then that means
        // we're in one of two situations:
        //
        // 1. The receiver is trying to block in `poll`
        // 2. The receiver is being dropped
        //
        // In the first case it'll check the `complete` flag after it's done
        // blocking to see if it succeeded. In the latter case we don't need to
        // wake up anyone anyway. So in both cases it's ok to ignore the `None`
        // case of `tryLock` and bail out.
        //
        // The first case crucially depends on `Lock` using `SeqCst` ordering
        // under the hood. If it instead used `Release` / `Acquire` ordering,
        // then it would not necessarily synchronize with `inner.complete`
        // and deadlock might be possible, as was observed in
        // https://github.com/rust-lang/futures-rs/pull/219.
        this.complete.store(true, SeqCst)
        when (val matchVal = this.rxTask.tryLock()) {
            null -> {}
            else -> {
                val slot = matchVal
                when (val matchVal1 = slot.take()) {
                    null -> {}
                    else -> {
                        val task = matchVal1
                        drop(slot)
                        task.wake()
                    }
                }
            }
        }
        // If we registered a task for cancel notification drop it to reduce
        // spurious wakeups
        when (val matchVal2 = this.txTask.tryLock()) {
            null -> {}
            else -> {
                val slot1 = matchVal2
                drop(slot1.take())
            }
        }
    }

    public open fun closeRx() {
        // Flag our completion and then attempt to wake up the sender if it's
        // blocked. See comments in `drop` below for more info
        this.complete.store(true, SeqCst)
        when (val matchVal = this.txTask.tryLock()) {
            null -> {}
            else -> {
                val handle = matchVal
                when (val matchVal1 = handle.take()) {
                    null -> {}
                    else -> {
                        val task = matchVal1
                        drop(handle)
                        task.wake()
                    }
                }
            }
        }
    }

    public open fun tryRecv(): Result<T?, Canceled> {
        // If we're complete, either `.closeRx` or `.dropTx` was called.
        // We can assume a successful send if data is present.
        return if (this.complete.load(SeqCst)) {
            when (val matchVal = this.data.tryLock()) {
                null -> {}
                else -> {
                    val slot = matchVal
                    when (val matchVal1 = slot.take()) {
                        null -> {}
                        else -> {
                            val data = matchVal1
                            return Result.Ok<T?, Canceled>(data)
                        }
                    }
                }
            }
            Result.Err<T?, Canceled>(Canceled())
        } else {
            Result.Ok<T?, Canceled>(null)
        }
    }

    public open fun recv(cx: Context): Poll<Result<T, Canceled>> {
        // Check to see if some data has arrived. If it hasn't then we need to
        // block our task.
        //
        // Note that the acquisition of the `rxTask` lock might fail below, but
        // the only situation where this can happen is during `Sender.drop`
        // when we are indeed completed already. If that's happening then we
        // know we're completed so keep going.
        val done =
            if (this.complete.load(SeqCst)) {
                true
            } else {
                val task = cx.waker().clone()
                when (val matchVal = this.rxTask.tryLock()) {
                    null -> true
                    else -> {
                        var slot = matchVal
                        slot = task
                        false
                    }
                }
            }
        // If we're `done` via one of the paths above, then look at the data and
        // figure out what the answer is. If, however, we stored `rxTask`
        // successfully above we need to check again if we're completed in case
        // a message was sent while `rxTask` was locked and couldn't notify us
        // otherwise.
        //
        // If we're not done, and we're not complete, though, then we've
        // successfully blocked our task and we return `Pending`.
        return if (done || this.complete.load(SeqCst)) {
            // If taking the lock fails, the sender will realise that the we're
            // `done` when it checks the `complete` flag on the way out, and
            // will treat the send as a failure.
            when (val matchVal1 = this.data.tryLock()) {
                null -> {}
                else -> {
                    val slot1 = matchVal1
                    when (val matchVal2 = slot1.take()) {
                        null -> {}
                        else -> {
                            val data = matchVal2
                            return Poll.Ready(Result.Ok(data))
                        }
                    }
                }
            }
            Poll.Ready(Result.Err(Canceled()))
        } else {
            Poll.Pending
        }
    }

    public open fun dropRx() {
        // Indicate to the `Sender` that we're done, so any future calls to
        // `pollCanceled` are weeded out.
        this.complete.store(true, SeqCst)
        // If we've blocked a task then there's no need for it to stick around,
        // so we need to drop it. If this lock acquisition fails, though, then
        // it's just because our `Sender` is trying to take the task, so we
        // let them take care of that.
        when (val matchVal = this.rxTask.tryLock()) {
            null -> {}
            else -> {
                val slot = matchVal
                val task = slot.take()
                drop(slot)
                drop(task)
            }
        }
        // Finally, if our `Sender` wants to get notified of us going away, it
        // would have stored something in `txTask`. Here we try to peel that
        // out and unpark it.
        //
        // Note that the `tryLock` here may fail, but only if the `Sender` is
        // in the process of filling in the task. If that happens then we
        // already flagged `complete` and they'll pick that up above.
        when (val matchVal1 = this.txTask.tryLock()) {
            null -> {}
            else -> {
                val handle = matchVal1
                when (val matchVal2 = handle.take()) {
                    null -> {}
                    else -> {
                        val task1 = matchVal2
                        drop(handle)
                        task1.wake()
                    }
                }
            }
        }
    }

    public companion object {
        public operator fun <T> invoke(
            complete: AtomicBool,
            data: Lock<T?>,
            rxTask: Lock<Waker?>,
            txTask: Lock<Waker?>,
        ): Inner<T> = Inner<T>(
            complete = complete,
            data = data,
            rxTaskCtorArg = rxTask,
            txTaskCtorArg = txTask,
        )

        public fun <T> new(): Inner<T> = Inner(complete = AtomicBool.new(false), data = Lock.new(null), rxTask = Lock.new(null), txTask = Lock.new(null))
    }
}

/**
 * Creates a new one-shot channel for sending a single value across asynchronous tasks.
 *
 * The channel works for a spsc (single-producer, single-consumer) scheme.
 *
 * This function is similar to Rust's channel constructor found in the standard
 * library. Two halves are returned, the first of which is a `Sender` handle,
 * used to signal the end of a computation and provide its value. The second
 * half is a `Receiver` which implements the `Future` trait, resolving to the
 * value that was given to the `Sender` handle.
 *
 * Each half can be separately owned and sent across tasks.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.channel.oneshot
 * import futures.channel.oneshot.channel
 * import futures.executor.blockOn
 * import io.github.kotlinmania.rustlang.core.time.Duration
 * import io.github.kotlinmania.rustlang.std.thread.sleep
 * import io.github.kotlinmania.rustlang.std.thread.spawn
 *
 * val (sender, receiver) = channel<Int>()
 * spawn({
 *     println("THREAD: sleeping zzz...")
 *     sleep(Duration.fromMillis(1000))
 *     println("THREAD: i'm awake! sending.")
 *     sender.send(3).unwrap()
 * })
 * println("MAIN: doing some useful stuff")
 * blockOn(run {
 *     println("MAIN: waiting for msg...")
 *     println("MAIN: got: $receiver")
 * })
 * ```
 */
public fun <T> channel(): Pair<Sender<T>, Receiver<T>> {
    val inner = Inner.new<T>()
    val receiver = Receiver(inner = inner.clone())
    val sender = Sender(inner = inner)
    return Pair(sender, receiver)
}

/**
 * A future that resolves when the receiving end of a channel has hung up.
 *
 * This is an `.await`-friendly interface around [`pollCanceled`](Sender.pollCanceled).
 */
public open class Cancellation<T>(
    public var inner: Sender<T>,
) : Future<Unit> {
    public open fun poll(cx: Context): Poll<Unit> = this.inner.pollCanceled(cx)

    public companion object
}

/**
 * Error returned from a [Receiver] when the corresponding [Sender] is
 * dropped.
 */
public open class Canceled {
    public open fun clone(): Canceled = Canceled()

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { f.append("oneshot canceled"); Result.Ok<Unit, Error>(Unit) }

    public companion object
}
