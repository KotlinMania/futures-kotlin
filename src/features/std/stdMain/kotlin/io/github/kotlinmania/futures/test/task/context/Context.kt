// port-lint: source task/context.rs
package io.github.kotlinmania.futures.test.task.context

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.test.task.panicwaker.panicWakerRef

/**
 * Create a new [`Context`](core.task.Context) where the
 * [waker](core.task.Context.waker) will panic if used.
 *
 * # Examples
 *
 * ```kotlin
 * import futurestest.task.panicContext
 *
 * val cx = panicContext()
 * cx.waker().wakeByRef()
 * // Will panic
 * ```
 */
public fun panicContext(): Context = Context.fromWaker(panicWakerRef())

/**
 * Create a new [`Context`](core.task.Context) where the
 * [waker](core.task.Context.waker) will ignore any uses.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.future.Future
 * import futures.pinMut
 * import futures.task.Poll
 * import futurestest.task.noopContext
 *
 * val future = 5
 * pinMut(future)
 * check(future.poll(noopContext()) == Poll.Ready(5))
 * ```
 */
public fun noopContext(): Context = Context.fromWaker(noopWakerRef())
