// port-lint: source future/future/fuse.rs
package io.github.kotlinmania.futures.util.future.future.fuse

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.pinprojectlite.pinProject

public fun <Fut> Fuse.Companion.new(f: Fut): Fuse<Fut> = Fuse(inner = f)

/**
 * Creates a new `Fuse`-wrapped future which is already terminated.
 *
 * This can be useful in combination with looping and the `select`
 * macro, which bypasses terminated futures.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.channel.mpsc
 * import futures.channel.mpsc.unbounded
 * import futures.future.Fuse
 * import futures.future.FusedFuture
 * import futures.future.FutureExt
 * import futures.pinMut
 * import futures.select
 * import futures.stream.StreamExt
 *
 * var (sender, stream) = unbounded()
 * // Send a few messages into the stream
 * sender.unboundedSend(Unit).unwrap()
 * sender.unboundedSend(Unit).unwrap()
 * drop(sender)
 * // Use `Fuse.terminated()` to create an already-terminated future
 * // which may be instantiated later.
 * val fooPrinter = Fuse.terminated()
 * pinMut(fooPrinter)
 * while (true) {
 *     select(fooPrinter, stream, selectNextSome, fooPrinter, isTerminated, println, "Foo is already being printed!", fooPrinter, set, println, "Printing foo from `fooPrinter` future", fuse, complete)
 * }
 * ```
 */
public fun <Output, Fut : Future<Output>> Fuse.Companion.terminated(): Fuse<Fut> = Fuse(inner = null)

public fun <Output, Fut : Future<Output>> Fuse<Fut>.isTerminated(): Boolean = this.inner == null

public fun <Output, Fut : Future<Output>> Fuse<Fut>.poll(cx: Context): Poll<Output> =
    when (val matchVal = this.asMut().project().inner.asPinMut()) {
        null -> Poll.Pending
        else -> {
            val fut = matchVal
            fut.poll(cx).map({ output ->
                this.project().inner.set(null)
                output
            })
        }
    }
