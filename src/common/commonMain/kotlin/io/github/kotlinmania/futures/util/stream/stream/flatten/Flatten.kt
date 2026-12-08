// port-lint: source stream/stream/flatten.rs
package io.github.kotlinmania.futures.util.stream.stream.flatten

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <St, U> Flatten.Companion.new(stream: St): Flatten<St, U> = Flatten(stream = stream, next = null)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, U> Flatten<St, U>.getRef(): St = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, U> Flatten<St, U>.getMut(): St {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, U> Flatten<St, U>.getPinMut(): Pin<St> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, U> Flatten<St, U>.intoInner(): St = this.stream

public fun <St> Flatten<St, Item>.isTerminated(): Boolean where St : FusedStream = this.next == null && this.stream.isTerminated()

public fun <St> Flatten<St, Item>.pollNext(cx: Context): Poll<Item?> where St : Stream {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.next.asMut().asPinMut()) {
                null -> {
                    when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
                        null -> {
                            return@loopBlock0 null
                        }
                        else -> {
                            val s = matchVal
                            thisRef.next.set(s)
                        }
                    }
                }
                else -> {
                    val s1 = matchVal1
                    when (val matchVal2 = ready(s1.pollNext(cx))) {
                        null -> {
                            thisRef.next.set(null)
                        }
                        else -> {
                            val item = matchVal2
                            return@loopBlock0 item
                        }
                    }
                }
            }
        }
        error("unreachable")
    })
}
