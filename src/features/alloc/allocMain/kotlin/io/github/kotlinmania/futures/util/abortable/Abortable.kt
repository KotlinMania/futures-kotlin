// port-lint: source abortable.rs
package io.github.kotlinmania.futures.util.abortable

import io.github.kotlinmania.futures.core.Stream
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.core.task.internal.AtomicWaker
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store

/**
 * Creates a new `Abortable` future/stream using an existing `AbortRegistration`.
 * `AbortRegistration`s can be acquired through `AbortHandle.new`.
 *
 * When `abort` is called on the handle tied to `reg` or if `abort` has
 * already been called, the future/stream will complete immediately without making
 * any further progress.
 *
 * # Examples:
 *
 * Usage with futures:
 *
 * ```kotlin
 * import futures.future.AbortHandle
 * import futures.future.Abortable
 * import futures.future.Aborted
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val (abortHandle, abortRegistration) = AbortHandle.newPair()
 * val future = Abortable.new(2, abortRegistration)
 * abortHandle.abort()
 * check((future).rustEquals(Result.Err(Aborted)))
 * ```
 *
 * Usage with streams:
 *
 * ```kotlin
 * import stream.iter
 *
 * val (abortHandle, abortRegistration) = AbortHandle.newPair()
 * var stream = Abortable.new(iter(Vec.from(listOf(1, 2, 3))), abortRegistration)
 * abortHandle.abort()
 * check(stream.next() == null)
 * ```
 */
public fun <T> Abortable.Companion.new(task: T, reg: AbortRegistration): Abortable<T> = Abortable(task = task, inner = reg.inner)

/**
 * Checks whether the task has been aborted. Note that all this
 * method indicates is whether [AbortHandle.abort] was *called*.
 * This means that it will return `true` even if:
 * * `abort` was called after the task had completed.
 * * `abort` was called while the task was being polled - the task may still be running and
 *   will not be stopped until `poll` returns.
 */
public fun <T> Abortable<T>.isAborted(): Boolean = this.inner.aborted.load(Ordering.Relaxed)

/**
 * A registration handle for an `Abortable` task.
 * Values of this type can be acquired from `AbortHandle.new` and are used
 * in calls to `Abortable.new`.
 */
public open class AbortRegistration(
    public var inner: AbortInner,
) {
    /**
     * Create an [AbortHandle] from the given [AbortRegistration].
     *
     * The created [AbortHandle] is functionally the same as any other
     * [AbortHandle]s that are associated with the same [AbortRegistration],
     * such as the one created by [AbortHandle.newPair].
     */
    public open fun handle(): AbortHandle = AbortHandle(inner = this.inner.clone())

    public companion object
}

/**
 * A handle to an `Abortable` task.
 */
public open class AbortHandle(
    public var inner: AbortInner,
) {
    public open fun clone(): AbortHandle = AbortHandle(inner)

    /**
     * Abort the `Abortable` stream/future associated with this handle.
     *
     * Notifies the Abortable task associated with this handle that it
     * should abort. Note that if the task is currently being polled on
     * another thread, it will not immediately stop running. Instead, it will
     * continue to run until its poll method returns.
     */
    public open fun abort() {
        this.inner.aborted.store(true, Ordering.Relaxed)
        this.inner.waker.wake()
    }

    /**
     * Checks whether [AbortHandle.abort] was *called* on any associated
     * [AbortHandle]s, which includes all the [AbortHandle]s linked with
     * the same [AbortRegistration]. This means that it will return `true`
     * even if:
     * * `abort` was called after the task had completed.
     * * `abort` was called while the task was being polled - the task may still be running and
     *   will not be stopped until `poll` returns.
     *
     * This operation has a Relaxed ordering.
     */
    public open fun isAborted(): Boolean = this.inner.aborted.load(Ordering.Relaxed)

    public companion object {
        /**
         * Creates an (`AbortHandle`, `AbortRegistration`) pair which can be used
         * to abort a running future or stream.
         *
         * This function is usually paired with a call to [Abortable.new].
         */
        public fun newPair(): Pair<AbortHandle, AbortRegistration> {
            val inner = AbortInner(waker = AtomicWaker.new(), aborted = AtomicBool.new(false))
            return Pair(AbortHandle(inner = inner.clone()), AbortRegistration(inner = inner))
        }
    }
}

// Inner type storing the waker to awaken and a bool indicating that it
// should be aborted.
public open class AbortInner(
    public var waker: AtomicWaker,
    public var aborted: AtomicBool,
) {
    public companion object
}

/**
 * Indicator that the `Abortable` task was aborted.
 */
public open class Aborted {
    public open fun clone(): Aborted = Aborted()

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { f.append("`Abortable` future has been aborted"); Result.Ok<Unit, Error>(Unit) }

    public companion object
}

public fun <T, I> Abortable<T>.tryPoll(cx: Context, poll: (Pin<T>, Context) -> Poll<I>): Poll<Result<I, Aborted>> {
    // Check if the task has been aborted
    if (this.isAborted()) {
        return Poll.Ready(err(Aborted()))
    }
    // attempt to complete the task
    when (val matchVal = poll(this.asMut().project().task, cx)) {
        is Poll.Ready -> {
            val (x) = matchVal
            return Poll.Ready(ok(x))
        }
        else -> {}
    }
    // Register to receive a wakeup if the task is aborted in the future
    this.inner.waker.register(cx.waker())
    // Check to see if the task was aborted between the first check and
    // registration.
    // Checking with `isAborted` which uses `Relaxed` is sufficient because
    // `register` introduces an `AcqRel` barrier.
    if (this.isAborted()) {
        return Poll.Ready(err(Aborted()))
    }
    return Poll.Pending()
}

public fun <Output, Fut> Abortable<Fut>.poll(cx: Context): Poll<Result<Output, Aborted>> where Fut : Future<Output> = this.tryPoll(cx, { fut, cx1 -> fut.poll(cx1) })

public fun <St> Abortable<St>.pollNext(cx: Context): Poll<Item?> where St : Stream = this.tryPoll(cx, { stream, cx1 -> stream.pollNext(cx1) }).map(Result.Ok).map(Option::flatten)
