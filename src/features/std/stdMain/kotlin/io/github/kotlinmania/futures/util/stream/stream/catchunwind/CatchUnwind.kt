// port-lint: source stream/stream/catch_unwind.rs
package io.github.kotlinmania.futures.util.stream.stream.catchunwind

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.RustAny
import io.github.kotlinmania.rustlang.core.panic.unwindsafe.AssertUnwindSafe
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public typealias Item<St> = Result<St.Item, RustAny>

public fun <St : Stream> CatchUnwind.Companion.new(stream: St): CatchUnwind<St> = CatchUnwind(stream = stream, caughtUnwind = false)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St : Stream> CatchUnwind<St>.getRef(): St = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> CatchUnwind<St>.getMut(): kotlin.reflect.KMutableProperty0<St> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> CatchUnwind<St>.getPinMut(): Pin<St> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St : Stream> CatchUnwind<St>.intoInner(): St = this.stream

public fun <St : Stream> CatchUnwind<St>.pollNext(cx: Context): Poll<Result<Item, RustAny>?> {
    val thisRef = this.project()
    return if (thisRef.caughtUnwind) {
        Poll.Ready(null)
    } else {
        val res = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({ thisRef.stream.asMut().pollNext(cx) }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (res) { is Result.Ok -> {
            val poll = res.okValue()
            poll.map({ opt -> opt.map({ Result.Ok(it) }) })
        }; is Result.Err -> {
            val e = res.errValue()
            thisRef.caughtUnwind = true
            Poll.Ready(err(e))
        } }
    }
}

public fun <St : Stream> CatchUnwind<St>.sizeHint(): Pair<Int, Int?> =
    if (this.caughtUnwind) {
        Pair(0, 0)
    } else {
        this.stream.sizeHint()
    }

public fun <St : FusedStream> CatchUnwind<St>.isTerminated(): Boolean = this.caughtUnwind || this.stream.isTerminated()
