// port-lint: source future/future/remote_handle.rs
package io.github.kotlinmania.futures.util.future.future.remotehandle

import io.github.kotlinmania.futures.channel.oneshot
import io.github.kotlinmania.futures.channel.oneshot.Receiver
import io.github.kotlinmania.futures.channel.oneshot.Sender
import io.github.kotlinmania.futures.channel.oneshot.channel
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.RustAny
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.DebugTuple
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.panic.resumeUnwind
import io.github.kotlinmania.rustlang.core.panic.unwindsafe.AssertUnwindSafe
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store

/**
 * The handle to a remote future returned by
 * [`remoteHandle`](future.FutureExt.remoteHandle). When you drop this,
 * the remote future will be woken up to be dropped by the executor.
 *
 * ## Unwind safety
 *
 * When the remote future panics, [Remote] will catch the unwind and transfer it to
 * the thread where `RemoteHandle` is being awaited. This is good for the common
 * case where [Remote] is spawned on a threadpool. It is unlikely that other code
 * in the executor working thread shares mutable data with the spawned future and we
 * preserve the executor from losing its working threads.
 *
 * If you run the future locally and send the handle of to be awaited elsewhere, you
 * must be careful with regard to unwind safety because the thread in which the future
 * is polled will keep running after the panic and the thread running the [RemoteHandle]
 * will unwind.
 */
public open class RemoteHandle<T> internal constructor(
    rxCtorArg: Receiver<Result<T>>,
    public var keepRunning: AtomicBool,
) : Future<T> {
    public var rx: Receiver<Result<T>> = rxCtorArg
        internal set

    /**
     * Drops this handle *without* canceling the underlying future.
     *
     * This method can be used if you want to drop the handle, but let the
     * execution continue.
     */
    public open fun forget() {
        this.keepRunning.store(true, Ordering.SeqCst)
    }

    public open fun poll(cx: Context): Poll<T> =
        run {
            val matchVal = ready(this.rx.pollUnpin(cx))
            when {
                matchVal is Result.Ok && matchVal.okValue() is Result.Ok -> {
                    val okValueVal = matchVal.okValue()
                    val output = okValueVal.okValue()
                    Poll.Ready(output)
                }
                // the remote future panicked.
                matchVal is Result.Ok && matchVal.okValue() is Result.Err -> {
                    val okValueVal1 = matchVal.okValue()
                    val e = okValueVal1.errValue()
                    resumeUnwind(e)
                }
                // The oneshot sender was dropped.
                matchVal is Result.Err -> {
                    val e1 = matchVal.errValue()
                    resumeUnwind(e1)
                }
                else -> error("unreachable")
            }
        }

    public companion object {
        public operator fun <T> invoke(
            rx: Receiver<Result<T>>,
            keepRunning: AtomicBool,
        ): RemoteHandle<T> = RemoteHandle<T>(
            rxCtorArg = rx,
            keepRunning = keepRunning,
        )
    }
}

public typealias SendMsg<Fut> = Result<Output, RustAny>

public fun <Output, Fut : Future<Output>> Remote<Fut>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugTuple(f, "Remote").field(this.future).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <Output, Fut : Future<Output>> Remote<Fut>.poll(cx: Context): Poll<Unit> {
    val thisRef = this.project()
    if (thisRef.tx.asMut().unwrap().pollCanceled(cx).isReady() && !thisRef.keepRunning.load(Ordering.SeqCst)) {
        // Cancelled, bail out
        return Poll.Ready(Unit)
    }
    val output = ready(thisRef.future.poll(cx))
    // if the receiving end has gone away then that's ok, we just ignore the
    // send error here.
    drop(thisRef.tx.take()!!.send(output))
    return Poll.Ready(Unit)
}

public fun <Output, Fut : Future<Output>> remoteHandle(future: Fut): Pair<Remote<Fut>, RemoteHandle<Output>> {
    val (tx, rx) = channel()
    val keepRunning = AtomicBool.new(false)
    // Unwind Safety: See the docs for RemoteHandle.
    val wrapped = Remote(future = AssertUnwindSafe(future).catchUnwind(), tx = tx, keepRunning = keepRunning.clone())
    return Pair(wrapped, RemoteHandle(rx = rx, keepRunning = keepRunning))
}
