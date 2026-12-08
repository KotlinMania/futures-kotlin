// port-lint: source stream/select_with_strategy.rs
package io.github.kotlinmania.futures.util.stream.selectwithstrategy

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

/**
 * Type to tell [SelectWithStrategy] which stream to poll next.
 */
public sealed class PollNext {
    /**
     * Poll the first stream.
     */
    public data object Left : PollNext()
    /**
     * Poll the second stream.
     */
    public data object Right : PollNext()

    public fun rustEquals(other: PollNext): Boolean = this == other

    private fun kmDiscriminant(): Int =
        when (this) {
        Left -> 0
        Right -> 1
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    /**
     * Toggle the value and return the old one.
     */
    public open fun toggle(): PollNext {
        var selfMut = this
        val old = selfMut
        selfMut = selfMut.other()
        return old
    }

    public open fun other(): PollNext =
        when (this) {
            PollNext.Left -> PollNext.Right
            PollNext.Right -> PollNext.Left
        }

    public companion object {
        public fun default(): PollNext = PollNext.Left
    }
}

public sealed class InternalState {
    public data object Start : InternalState()
    public data object LeftFinished : InternalState()
    public data object RightFinished : InternalState()
    public data object BothFinished : InternalState()

    private fun kmDiscriminant(): Int =
        when (this) {
        Start -> 0
        LeftFinished -> 1
        RightFinished -> 2
        BothFinished -> 3
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    public open fun finish(ps: PollNext) {
        var selfMut = this
        run {
            val matchVal = Pair(selfMut, ps)
            when {
                matchVal.first == InternalState.Start && matchVal.second == PollNext.Left -> {
                    selfMut = InternalState.LeftFinished
                }
                matchVal.first == InternalState.Start && matchVal.second == PollNext.Right -> {
                    selfMut = InternalState.RightFinished
                }
                matchVal.first == InternalState.LeftFinished && matchVal.second == PollNext.Right -> {
                    selfMut = InternalState.BothFinished
                }
                matchVal.first == InternalState.RightFinished && matchVal.second == PollNext.Left -> {
                    selfMut = InternalState.BothFinished
                }
                else -> {}
            }
        }
    }
}

/**
 * This function will attempt to pull items from both streams. You provide a
 * closure to tell [SelectWithStrategy] which stream to poll. The closure can
 * store state on `SelectWithStrategy` to which it will receive a  on every
 * invocation. This allows basing the strategy on prior choices.
 *
 * After one of the two input streams completes, the remaining one will be
 * polled exclusively. The returned stream completes when both input
 * streams have completed.
 *
 * Note that this function consumes both streams and returns a wrapped
 * version of them.
 *
 * ## Examples
 *
 * ### Priority
 * This example shows how to always prioritize the left stream.
 *
 * ```kotlin
 * import futures.stream.PollNext
 * import futures.stream.StreamExt
 * import futures.stream.repeat
 * import futures.stream.selectWithStrategy
 *
 * // We don't need any state, so let's make it an empty tuple.
 * // We must provide some type here, as there is no way for the compiler
 * // to infer it. As we don't need to capture variables, we can just
 * // use a function pointer instead of a closure.
 * fun prioLeft(arg0: Unit): PollNext {
 *     return PollNext.Left
 * }
 * val left = repeat(1)
 * val right = repeat(2)
 * var out = selectWithStrategy(left, right, ::prioLeft)
 * for (unused in 0 until 100) {
 *     // Whenever we poll out, we will alwas get `1`.
 *     check(1 == out.selectNextSome())
 * }
 * ```
 *
 * ### Round Robin
 * This example shows how to select from both streams round robin.
 * Note: this special case is provided by [futures.util.stream.select].
 *
 * ```kotlin
 * import futures.stream.PollNext
 * import futures.stream.StreamExt
 * import futures.stream.repeat
 * import futures.stream.selectWithStrategy
 *
 * val left = repeat(1)
 * val right = repeat(2)
 * val rrobin = { last: PollNext -> last.toggle() }
 * var out = selectWithStrategy(left, right, rrobin)
 * for (unused in 0 until 100) {
 *     // We should be alternating now.
 *     check(1 == out.selectNextSome())
 *     check(2 == out.selectNextSome())
 * }
 * ```
 */
public fun <St1, St2, State> selectWithStrategy(stream1: St1, stream2: St2, which: (State) -> PollNext, defaultStateFn: () -> State): SelectWithStrategy<St1, St2, (State) -> PollNext, State> where St1 : Stream, St2 : Stream<Item> = assertStream<Any?>(SelectWithStrategy(stream1 = stream1, stream2 = stream2, state = defaultStateFn(), internalState = InternalState.Start, clos = which))

/**
 * Acquires a reference to the underlying streams that this combinator is
 * pulling from.
 */
public fun <St1, St2, Clos, State> SelectWithStrategy<St1, St2, Clos, State>.getRef(): Pair<St1, St2> = Pair(this.stream1, this.stream2)

/**
 * Acquires a mutable reference to the underlying streams that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * stream which may otherwise confuse this combinator.
 */
public fun <St1, St2, Clos, State> SelectWithStrategy<St1, St2, Clos, State>.getMut(): Pair<St1, St2> = Pair(this.stream1, this.stream2)

/**
 * Acquires a pinned mutable reference to the underlying streams that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * stream which may otherwise confuse this combinator.
 */
public fun <St1, St2, Clos, State> SelectWithStrategy<St1, St2, Clos, State>.getPinMut(): Pair<Pin<St1>, Pin<St2>> {
    val thisRef = this.project()
    return Pair(thisRef.stream1, thisRef.stream2)
}

/**
 * Consumes this combinator, returning the underlying streams.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St1, St2, Clos, State> SelectWithStrategy<St1, St2, Clos, State>.intoInner(): Pair<St1, St2> = Pair(this.stream1, this.stream2)

public fun <St1, St2, State> (SelectWithStrategy<St1, St2, (State) -> PollNext, State>).isTerminated(): Boolean where St1 : Stream, St2 : Stream<Item> =
    when (this.internalState) {
        InternalState.BothFinished -> true
        else -> false
    }

internal fun <St1, St2, Clos, State> pollSide(select: SelectWithStrategyProj<St1, St2, Clos, State>, side: PollNext, cx: Context): Poll<Item?> where St1 : Stream, St2 : Stream<Item> =
    when (side) {
        PollNext.Left -> select.stream1.asMut().pollNext(cx)
        PollNext.Right -> select.stream2.asMut().pollNext(cx)
    }

internal fun <St1, St2, Clos, State> pollInner(select: SelectWithStrategyProj<St1, St2, Clos, State>, side: PollNext, cx: Context): Poll<Item?> where St1 : Stream, St2 : Stream<Item> {
    val firstDone =
        run {
            val matchVal = pollSide(select, side, cx)
            when {
                matchVal is Poll.Ready && matchVal.value != null -> {
                    val item = matchVal.value!!
                    return Poll.Ready(item)
                }
                matchVal is Poll.Ready && matchVal.value == null -> {
                    select.internalState.finish(side)
                    true
                }
                else -> false
            }
        }
    val other = side.other()
    return run {
        val matchVal1 = pollSide(select, other, cx)
        when {
            matchVal1 is Poll.Ready && matchVal1.value == null -> {
                select.internalState.finish(other)
                if (firstDone) {
                    Poll.Ready(null)
                } else {
                    Poll.Pending
                }
            }
            else -> {
                val a = matchVal1
                a
            }
        }
    }
}

public fun <St1, St2, State> (SelectWithStrategy<St1, St2, (State) -> PollNext, State>).pollNext(cx: Context): Poll<Item?> where St1 : Stream, St2 : Stream<Item> {
    val thisRef = this.project()
    return when (thisRef.internalState) {
        InternalState.Start -> {
            val nextSide = (thisRef.clos)(thisRef.state)
            pollInner(thisRef, nextSide, cx)
        }
        InternalState.LeftFinished -> run {
            val matchVal = thisRef.stream2.pollNext(cx)
            when {
                matchVal is Poll.Ready && matchVal.value == null -> {
                    thisRef.internalState = InternalState.BothFinished
                    Poll.Ready(null)
                }
                else -> {
                    val a = matchVal
                    a
                }
            }
        }
        InternalState.RightFinished -> run {
            val matchVal1 = thisRef.stream1.pollNext(cx)
            when {
                matchVal1 is Poll.Ready && matchVal1.value == null -> {
                    thisRef.internalState = InternalState.BothFinished
                    Poll.Ready(null)
                }
                else -> {
                    val a1 = matchVal1
                    a1
                }
            }
        }
        InternalState.BothFinished -> Poll.Ready(null)
    }
}

public fun <St1, St2, Clos, State> SelectWithStrategy<St1, St2, Clos, State>.fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "SelectWithStrategy").field("stream1", this.stream1).field("stream2", this.stream2).field("state", this.state).finish(); Result.Ok<Unit, Error>(Unit) }
