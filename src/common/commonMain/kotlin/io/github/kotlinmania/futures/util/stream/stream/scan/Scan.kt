// port-lint: source stream/stream/scan.rs
package io.github.kotlinmania.futures.util.stream.stream.scan

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public open class StateFn<S, F>(
    public var state: S,
    public var f: F,
) {
    public companion object
}

public fun <St, S, Fut, F> Scan<St, S, Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> where St : Stream = run { DebugStruct(f, "Scan").field("stream", this.stream).field("state", this.stateF?.let({ s -> s.state })).field("future", this.future).field("done_taking", this.isDoneTaking()).finish(); Result.Ok<Unit, Error>(Unit) }

/**
 * Checks if internal state is `None`.
 */
public fun <St : Stream, S, Fut, F> Scan<St, S, Fut, F>.isDoneTaking(): Boolean = this.stateF == null

public fun <B, St, S, Fut> Scan.Companion.new(stream: St, initialState: S, f: (S, Item) -> Fut): Scan<St, S, Fut, (S, Item) -> Fut> where St : Stream, Fut : Future<B?> = Scan(stream = stream, stateF = StateFn(state = initialState, f = f), future = null)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <B, St, S, Fut> (Scan<St, S, Fut, (S, Item) -> Fut>).getRef(): St where St : Stream, Fut : Future<B?> = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <B, St, S, Fut> (Scan<St, S, Fut, (S, Item) -> Fut>).getMut(): kotlin.reflect.KMutableProperty0<St> where St : Stream, Fut : Future<B?> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <B, St, S, Fut> (Scan<St, S, Fut, (S, Item) -> Fut>).getPinMut(): Pin<St> where St : Stream, Fut : Future<B?> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <B, St, S, Fut> (Scan<St, S, Fut, (S, Item) -> Fut>).intoInner(): St where St : Stream, Fut : Future<B?> = this.stream

public fun <B, St, S, Fut> (Scan<St, S, Fut, (S, Item) -> Fut>).pollNext(cx: Context): Poll<B?> where St : Stream, Fut : Future<B?> {
    if (this.isDoneTaking()) {
        return Poll.Ready(null)
    }
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            when (val matchVal1 = thisRef.future.asMut().asPinMut()) {
                null -> {
                    when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
                        null -> {
                            return@loopBlock0 null
                        }
                        else -> {
                            val item = matchVal
                            val stateF = thisRef.stateF.asMut().unwrap()
                            thisRef.future.set((stateF.f)(stateF.state, item))
                        }
                    }
                }
                else -> {
                    val fut = matchVal1
                    val item1 = ready(fut.poll(cx))
                    thisRef.future.set(null)
                    if (item1 == null) {
                        thisRef.stateF = null
                    }
                    return@loopBlock0 item1
                }
            }
        }
        error("unreachable")
    })
}

public fun <B, St, S, Fut> (Scan<St, S, Fut, (S, Item) -> Fut>).sizeHint(): Pair<Int, Int?> where St : Stream, Fut : Future<B?> =
    if (this.isDoneTaking()) {
        Pair(0, 0)
    } else {
        this.stream.sizeHint()
        // can't know a lower bound, due to the predicate
    }

public fun <B, St, S, Fut> (Scan<St, S, Fut, (S, Item) -> Fut>).isTerminated(): Boolean where St : FusedStream, Fut : Future<B?> = this.isDoneTaking() || this.future == null && this.stream.isTerminated()
