// port-lint: source unpark_mutex.rs
package io.github.kotlinmania.futures.executor.unparkmutex

import io.github.kotlinmania.rustlang.core.cell.UnsafeCell
import io.github.kotlinmania.rustlang.core.mem.UnresolvedTypeLayout
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.SeqCst
import io.github.kotlinmania.rustlang.core.sync.atomic.compareExchange
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store

/**
 * A "lock" around data `D`, which employs a *helping* strategy.
 *
 * Used to ensure that concurrent `unpark` invocations lead to (1) `poll` being
 * invoked on only a single thread at a time (2) `poll` being invoked at least
 * once after each `unpark` (unless the future has completed).
 */
public open class UnparkMutex<D>(
    // The state of task execution (state machine described below)
    public var status: AtomicUsize,
    // The actual task data, accessible only in the POLLING state
    public var inner: UnsafeCell<D?>,
) {
    // `UnparkMutex<D>` functions in many ways like a `Mutex<D>`, except that on
    // acquisition failure, the current lock holder performs the desired work --
    // re-polling.
    //
    // As such, these impls mirror those for `Mutex<D>`. In particular, a reference
    // to `UnparkMutex` can be used to gain  access to the inner data, which
    // must therefore be `Send`.

    // No transitions out

    /**
     * Attempt to "notify" the mutex that a poll should occur.
     *
     * An `Ok` result indicates that the `POLLING` state has been entered, and
     * the caller can proceed to poll the future. An `Err` result indicates
     * that polling is not necessary (because the task is finished or the
     * polling has been delegated).
     */
    public open fun notify(): Result<D, Unit> {
        var status = this.status.load(SeqCst)
        while (true) {
            when (status) {
                // The task is idle, so try to run it immediately.
                WAITING -> {
                    run {
                        val matchVal = this.status.compareExchange(WAITING, POLLING, SeqCst, SeqCst)
                        when (matchVal) { is Result.Ok -> {
                            val data = rustDerefPtr<D?>(this.inner.get()).take()!!
                            return Result.Ok<D, Unit>(data)
                        }; is Result.Err -> {
                            val cur = matchVal.errValue()
                            status = cur
                        } }
                    }
                }
                // The task is being polled, so we need to record that it should
                // be *repolled* when complete.
                POLLING -> run {
                    val matchVal1 = this.status.compareExchange(POLLING, REPOLL, SeqCst, SeqCst)
                    when (matchVal1) { is Result.Ok -> {
                        return Result.Err<D, Unit>(Unit)
                    }; is Result.Err -> {
                        val cur1 = matchVal1.errValue()
                        status = cur1
                    } }
                }
                // The task is already scheduled for polling, or is complete, so
                // we've got nothing to do.
                else -> { return Result.Err<D, Unit>(Unit) }
            }
        }
    }

    /**
     * Alert the mutex that polling is about to begin, clearing any accumulated
     * re-poll requests.
     *
     * # Safety
     *
     * Callable only from the `POLLING`/`REPOLL` states, i.e. between
     * successful calls to `notify` and `wait`/`complete`.
     */
    public open fun startPoll() {
        this.status.store(POLLING, SeqCst)
    }

    /**
     * Alert the mutex that polling completed with `Pending`.
     *
     * # Safety
     *
     * Callable only from the `POLLING`/`REPOLL` states, i.e. between
     * successful calls to `notify` and `wait`/`complete`.
     */
    public open fun wait(data: D): Result<Unit, D> {
        (UnresolvedTypeLayout<D?>()).writeNative((this.inner.get()).rawAddress, data)
        return run {
            val matchVal = this.status.compareExchange(POLLING, WAITING, SeqCst, SeqCst)
            when (matchVal) { is Result.Ok -> {
                Result.Ok<Unit, D>(Unit)
            }; is Result.Err -> {
                val status = matchVal.errValue()
                check(status == REPOLL)
                this.status.store(POLLING, SeqCst)
                Result.Err<Unit, D>(rustDerefPtr<D?>(this.inner.get()).take()!!)
            } }
        }
    }

    /**
     * Alert the mutex that the task has completed execution and should not be
     * notified again.
     *
     * # Safety
     *
     * Callable only from the `POLLING`/`REPOLL` states, i.e. between
     * successful calls to `notify` and `wait`/`complete`.
     */
    public open fun complete() {
        this.status.store(COMPLETE, SeqCst)
    }

    public companion object {
        public fun <D> new(): UnparkMutex<D> = UnparkMutex(status = AtomicUsize.new(WAITING), inner = UnsafeCell.new(null))
    }
}

// There are four possible task states, listed below with their possible
// transitions:
// The task is blocked, waiting on an event
public val WAITING: Int = 0

// --> POLLING
// The task is actively being polled by a thread; arrival of additional events
// of interest should move it to the REPOLL state
public val POLLING: Int = 1

// --> WAITING, REPOLL, or COMPLETE
// The task is actively being polled, but will need to be re-polled upon
// completion to ensure that all events were observed.
public val REPOLL: Int = 2

// --> POLLING
// The task has finished executing (either successfully or with an error/panic)
public val COMPLETE: Int = 3
