// port-lint: source stream/stream/peek.rs
package io.github.kotlinmania.futures.util.stream.stream.peek

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.fns.FnOnce1
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.convert.num.from
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.saturatingAdd
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <St : Stream> Peekable.Companion.new(stream: St): Peekable<St> = Peekable(stream = stream.fuse(), peeked = null)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St : Stream> Peekable<St>.getRef(): St = (this.stream).getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> Peekable<St>.getMut(): St = (this.stream).getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St : Stream> Peekable<St>.getPinMut(): Pin<St> = this.project().stream.getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St : Stream> Peekable<St>.intoInner(): St = this.stream.intoInner()

/**
 * Produces a future which retrieves a reference to the next item
 * in the stream, or `None` if the underlying stream terminates.
 */
public fun <St : Stream> Peekable<St>.peek(): Peek<St> = Peek(inner = this)

/**
 * Peek retrieves a reference to the next item in the stream.
 *
 * This method polls the underlying stream and return either a reference
 * to the next item if the stream is ready or passes through any errors.
 */
public fun <St : Stream> Peekable<St>.pollPeek(cx: Context): Poll<Item?> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock0@{
        while (true) {
            if (thisRef.peeked != null) {
                return@loopBlock0 thisRef.peeked.asRef()
            } else when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
                null -> {
                    return@loopBlock0 null
                }
                else -> {
                    val item = matchVal
                    thisRef.peeked = item
                }
            }
        }
        error("unreachable")
    })
}

/**
 * Produces a future which retrieves a mutable reference to the next item
 * in the stream, or `None` if the underlying stream terminates.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.pinMut
 * import futures.stream
 * import futures.stream.StreamExt
 * import futures.stream.iter
 *
 * val stream = iter(Vec.from(listOf(1, 2, 3))).peekable()
 * pinMut(stream)
 * check(stream.asMut().peekMut() == RustMutableReference(allocateNativeCell(1, PrimitiveLayouts.I32), PrimitiveLayouts.I32))
 * check(stream.asMut().next() == 1)
 * // Peek into the stream and modify the value which will be returned next
 * when (val matchVal = stream.asMut().peekMut()) {
 *     null -> {}
 *     else -> {
 *         val p = matchVal
 *         if (p == 2) {
 *             p = 5
 *         }
 *     }
 * }
 * check(Vec.from(stream.toList()) == Vec.from(listOf(5, 3)))
 * ```
 */
public fun <St : Stream> Peekable<St>.peekMut(): PeekMut<St> = PeekMut(inner = this)

/**
 * Peek retrieves a mutable reference to the next item in the stream.
 */
public fun <St : Stream> Peekable<St>.pollPeekMut(cx: Context): Poll<Item?> {
    val thisRef = this.project()
    return Poll.Ready(run loopBlock1@{
        while (true) {
            if (thisRef.peeked != null) {
                return@loopBlock1 thisRef.peeked.asMut()
            } else when (val matchVal = ready(thisRef.stream.asMut().pollNext(cx))) {
                null -> {
                    return@loopBlock1 null
                }
                else -> {
                    val item = matchVal
                    thisRef.peeked = item
                }
            }
        }
        error("unreachable")
    })
}

/**
 * Creates a future which will consume and return the next value of this
 * stream if a condition is true.
 *
 * If `func` returns `true` for the next value of this stream, consume and
 * return it. Otherwise, return `None`.
 *
 * # Examples
 *
 * Consume a number if it's equal to 0.
 *
 * ```kotlin
 * import futures.pinMut
 * import futures.stream
 * import futures.stream.StreamExt
 * import futures.stream.iter
 *
 * val stream = iter(0 until 5).peekable()
 * pinMut(stream)
 * // The first item of the stream is 0; consume it.
 * check(stream.asMut().nextIf({ x -> x == 0 }) == 0)
 * // The next item returned is now 1, so `consume` will return `false`.
 * check(stream.asMut().nextIf({ x -> x == 0 }) == null)
 * // `nextIf` saves the value of the next item if it was not equal to `expected`.
 * check(stream.next() == 1)
 * ```
 *
 * Consume any number less than 10.
 *
 * ```kotlin
 * import futures.pinMut
 * import futures.stream
 * import futures.stream.StreamExt
 * import futures.stream.iter
 *
 * val stream = iter(1 until 20).peekable()
 * pinMut(stream)
 * // Consume all numbers less than 10
 * while (stream.asMut().nextIf({ x -> x < 10 }) != null) {}
 * // The next value returned will be 10
 * check(stream.next() == 10)
 * ```
 */
public fun <St : Stream> Peekable<St>.nextIf(func: (Item) -> Boolean): NextIf<St, (Item) -> Boolean> = NextIf(inner = Pair(this, func))

/**
 * Creates a future which will consume and return the next item if it is
 * equal to `expected`.
 *
 * # Example
 *
 * Consume a number if it's equal to 0.
 *
 * ```kotlin
 * import futures.pinMut
 * import futures.stream
 * import futures.stream.StreamExt
 * import futures.stream.iter
 *
 * val stream = iter(0 until 5).peekable()
 * pinMut(stream)
 * // The first item of the stream is 0; consume it.
 * check(stream.asMut().nextIfEq(0) == 0)
 * // The next item returned is now 1, so `consume` will return `false`.
 * check(stream.asMut().nextIfEq(0) == null)
 * // `nextIfEq` saves the value of the next item if it was not equal to `expected`.
 * check(stream.next() == 1)
 * ```
 */
public fun <St : Stream, T> Peekable<St>.nextIfEq(expected: T): NextIfEq<St, T> = NextIfEq(inner = NextIf(inner = Pair(this, NextIfEqFn(expected = expected, next = PhantomData()))))

public fun <St : Stream> Peekable<St>.isTerminated(): Boolean = this.peeked == null && this.stream.isTerminated()

public fun <S : Stream> Peekable<S>.pollNext(cx: Context): Poll<Item?> {
    val thisRef = this.project()
    when (val matchVal = thisRef.peeked.take()) {
        null -> {}
        else -> {
            val item = matchVal
            return Poll.Ready(item)
        }
    }
    return thisRef.stream.pollNext(cx)
}

public fun <S : Stream> Peekable<S>.sizeHint(): Pair<Int, Int?> {
    val peekLen = Int.from(this.peeked != null)
    val (lower, upper) = this.stream.sizeHint()
    val lower1 = lower.saturatingAdd(peekLen)
    val upper1 =
        when (upper) {
            null -> null
            else -> {
                val x = upper
                x.checkedAdd(peekLen)
            }
        }
    return Pair(lower1, upper1)
}

public fun <St> Peek<St>.fmt(f: StringBuilder): Result<Unit, Error> where St : Stream = run { DebugStruct(f, "Peek").field("inner", this.inner).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St : Stream> Peek<St>.isTerminated(): Boolean = this.inner == null

public fun <St> Peek<St>.poll(cx: Context): Poll<Item?> where St : Stream {
    val inner = this.project().inner
    return if (inner != null) {
        val peekable = inner
        ready(peekable.asMut().pollPeek(cx))
        inner.take()!!.pollPeek(cx)
    } else {
        error("Peek polled after completion")
    }
}

public fun <St> PeekMut<St>.fmt(f: StringBuilder): Result<Unit, Error> where St : Stream = run { DebugStruct(f, "PeekMut").field("inner", this.inner).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St : Stream> PeekMut<St>.isTerminated(): Boolean = this.inner == null

public fun <St> PeekMut<St>.poll(cx: Context): Poll<Item?> where St : Stream {
    val inner = this.project().inner
    return if (inner != null) {
        val peekable = inner
        ready(peekable.asMut().pollPeekMut(cx))
        inner.take()!!.pollPeekMut(cx)
    } else {
        error("PeekMut polled after completion")
    }
}

public fun <St, F> NextIf<St, F>.fmt(f: StringBuilder): Result<Unit, Error> where St : Stream = run { DebugStruct(f, "NextIf").field("inner", this.inner?.let({ (s, f1) -> s })).finish(); Result.Ok<Unit, Error>(Unit) }

// https://github.com/rust-lang/rust/issues/55058
public fun <St, F> NextIf<St, F>.isTerminated(): Boolean where St : Stream, F : FnOnce1<Item, Boolean> = this.inner == null

// https://github.com/rust-lang/rust/issues/55058
public fun <St, F> NextIf<St, F>.poll(cx: Context): Poll<Item?> where St : Stream, F : FnOnce1<Item, Boolean> {
    val inner = this.project().inner
    return if (inner != null) {
        val peekable = inner.first
        val res = ready(peekable.asMut().pollNext(cx))
        val (peekable1, func) = inner.take()!!
        when {
            res != null && func.callOnce(res) -> Poll.Ready(res)
            else -> {
                val other = res
                val peekable2 = peekable1.project()
                // Since we called `self.next()`, we consumed `self.peeked`.
                check(peekable2.peeked == null)
                peekable2.peeked = other
                Poll.Ready(null)
            }
        }
    } else {
        error("NextIf polled after completion")
    }
}

public fun <St, T> NextIfEq<St, T>.fmt(f: StringBuilder): Result<Unit, Error> where St : Stream = run { DebugStruct(f, "NextIfEq").field("inner", this.inner.inner.asRef().map({ (s, f1) -> s })).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, T> NextIfEq<St, T>.isTerminated(): Boolean where St : Stream = this.inner.isTerminated()

public fun <St, T> NextIfEq<St, T>.poll(cx: Context): Poll<Item?> where St : Stream = this.project().inner.poll(cx)

public open class NextIfEqFn<T, Item>(
    public var expected: T,
    public var next: PhantomData<Item>,
) : FnOnce1<Item> {
    public override fun callOnce(arg: Item): Boolean = arg == this.expected

    public companion object
}
