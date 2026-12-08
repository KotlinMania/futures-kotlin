// port-lint: source arc_wake.rs
package io.github.kotlinmania.futures.task.arcwake

// Note: ThreadSafe required because `Arc<T>` doesn't automatically imply
// those bounds, but `Waker` implements them.

/**
 * A way of waking up a specific task.
 *
 * By implementing this trait, types that are expected to be wrapped in an `Arc`
 * can be converted into [Waker] objects.
 * Those Wakers can be used to signal executors that a task it owns
 * is ready to be `poll`ed again.
 *
 * Currently, there are two ways to convert `ArcWake` into [Waker]:
 *
 * * [`waker`](waker()) converts `Arc<implementation ArcWake>` into [Waker].
 * * [`wakerRef`](wakerRef()) converts `Arc<implementation ArcWake>` into [WakerRef] that
 *   provides access to a [`Waker`][Waker].
 */
public interface ArcWake<T> {
    /**
     * Indicates that the associated task is ready to make progress and should
     * be `poll`ed.
     *
     * This function can be called from an arbitrary thread, including threads which
     * did not create the `ArcWake` based [Waker].
     *
     * Executors generally maintain a queue of "ready" tasks; `wake` should place
     * the associated task onto this queue.
     */
    public fun wake() {
        this.wakeByRef(this)
    }

    /**
     * Indicates that the associated task is ready to make progress and should
     * be `poll`ed.
     *
     * This function can be called from an arbitrary thread, including threads which
     * did not create the `ArcWake` based [Waker].
     *
     * Executors generally maintain a queue of "ready" tasks; `wakeByRef` should place
     * the associated task onto this queue.
     *
     * This function is similar to [`wake`](ArcWake.wake), but must not consume the provided data
     * pointer.
     */
    public fun wakeByRef(arcSelf: T)
}
