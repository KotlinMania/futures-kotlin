// port-lint: source stream/abortable.rs
package io.github.kotlinmania.futures.util.stream.abortable

import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.util.abortable.AbortHandle
import io.github.kotlinmania.futures.util.abortable.Abortable
import io.github.kotlinmania.futures.util.abortable.new
import io.github.kotlinmania.futures.util.stream.assertStream

/**
 * Creates a new `Abortable` stream and an `AbortHandle` which can be used to stop it.
 *
 * This function is a convenient (but less flexible) alternative to calling
 * `AbortHandle.new` and `Abortable.new` manually.
 *
 * This function is only available when the `std` or `alloc` feature of this
 * library is activated, and it is activated by default.
 */
public fun <St> abortable(stream: St): Pair<Abortable<St>, AbortHandle> where St : Stream {
    val (handle, reg) = AbortHandle.newPair()
    val abortable = assertStream<Any?>(Abortable.new(stream, reg))
    return Pair(abortable, handle)
}
