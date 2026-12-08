// port-lint: source stream/stream/split.rs
package io.github.kotlinmania.futures.util.stream.stream.split

import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.lock.bilock.BiLock
import io.github.kotlinmania.rustlang.core.fmt.DebugTuple
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * A `Stream` part of the split pair
 */
public open class SplitStream<S>(
    public var value: BiLock<S>,
) {
    public var field0: BiLock<S>
        get() = value
        set(v) {
            value = v
        }

    /**
     * Returns `true` if the `SplitStream<S>` and `SplitSink<S>` originate from the same call to `StreamExt.split`.
     */
    public open fun <Item> isPairOf(other: SplitSink<S, Item>): Boolean = other.isPairOf(this)

    public companion object
}

/**
 * Attempts to put the two "halves" of a split `Stream + Sink` back
 * together. Succeeds only if the `SplitStream<S>` and `SplitSink<S>` are
 * a matching pair originating from the same call to `StreamExt.split`.
 */
public fun <S, Item> SplitStream<S>.reunite(other: SplitSink<S, Item>): Result<S, ReuniteError<S, Item>> where S : Sink<Item> = other.reunite(this)

public fun <S : Stream> SplitStream<S>.pollNext(cx: Context): Poll<Item?> = ready(this.value.pollLock(cx)).asPinMut().pollNext(cx)

internal fun <S : Sink<Item>, Item> splitSink(lock: BiLock<S>): SplitSink<S, Item> = SplitSink(lock = lock, slot = null)

/**
 * A `Sink` part of the split pair
 */
public open class SplitSink<S, Item>(
    public var lock: BiLock<S>,
    public var slot: Item?,
) {
    /**
     * Returns `true` if the `SplitStream<S>` and `SplitSink<S>` originate from the same call to `StreamExt.split`.
     */
    public open fun isPairOf(other: SplitStream<S>): Boolean = this.lock.isPairOf(other.value)

    public companion object {
        public fun <S : Sink<Item>, Item> pollFlushSlot(inner: Pin<S>, slot: Item?, cx: Context): Poll<Result<Unit, Error>> {
            var slot1 = slot
            return if (slot1 != null) {
                when (val tryResult = ready(inner.asMut().pollReady(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                Poll.Ready(inner.startSend((slot1.also { slot1 = null })!!))
            } else {
                Poll.Ready(ok(Unit))
            }
        }
    }
}

/**
 * Attempts to put the two "halves" of a split `Stream + Sink` back
 * together. Succeeds only if the `SplitStream<S>` and `SplitSink<S>` are
 * a matching pair originating from the same call to `StreamExt.split`.
 */
public fun <S : Sink<Item>, Item> SplitSink<S, Item>.reunite(other: SplitStream<S>): Result<S, ReuniteError<S, Item>> = this.lock.reunite(other.value).mapErr({ err -> ReuniteError(splitSink(err.field0), SplitStream(err.field1)) })

public fun <S : Sink<Item>, Item> SplitSink<S, Item>.pollLockAndFlushSlot(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this
    val inner = ready(thisRef.lock.pollLock(cx))
    return SplitSink.pollFlushSlot(inner.asPinMut(), thisRef.slot, cx)
}

public fun <S : Sink<Item>, Item> SplitSink<S, Item>.pollReady(cx: Context): Poll<Result<Unit, Error>> {
    while (true) {
        if (this.slot == null) {
            return Poll.Ready(ok(Unit))
        }
        when (val tryResult = ready(this.asMut().pollLockAndFlushSlot(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    }
}

public fun <S : Sink<Item>, Item> SplitSink<S, Item>.startSend(item: Item): Result<Unit, Error> {
    this.slot = item
    return ok(Unit)
}

public fun <S : Sink<Item>, Item> SplitSink<S, Item>.pollFlush(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this
    val inner = ready(thisRef.lock.pollLock(cx))
    when (val tryResult = ready(SplitSink.pollFlushSlot(inner.asPinMut(), thisRef.slot, cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return inner.asPinMut().pollFlush(cx)
}

public fun <S : Sink<Item>, Item> SplitSink<S, Item>.pollClose(cx: Context): Poll<Result<Unit, Error>> {
    val thisRef = this
    val inner = ready(thisRef.lock.pollLock(cx))
    when (val tryResult = ready(SplitSink.pollFlushSlot(inner.asPinMut(), thisRef.slot, cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    return inner.asPinMut().pollClose(cx)
}

public fun <S, Item> split(s: S): Pair<SplitSink<S, Item>, SplitStream<S>> where S : Stream, S : Sink<Item> {
    val (a, b) = BiLock.new(s)
    val read = SplitStream(a)
    val write = splitSink(b)
    return Pair(write, read)
}

/**
 * Error indicating a `SplitSink<S>` and `SplitStream<S>` were not two halves
 * of a `Stream + Split`, and thus could not be `reunite`d.
 */
public open class ReuniteError<T, Item>(
    public var field0: SplitSink<T, Item>,
    public var field1: SplitStream<T>,
) {
    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugTuple(f, "ReuniteError").field("...").finish(); Result.Ok<Unit, Error>(Unit) }

    public open fun fmtDisplay(f: StringBuilder): Result<Unit, Error> = run { f.append("tried to reunite a SplitStream and SplitSink that don't form a pair"); Result.Ok<Unit, Error>(Unit) }

    public companion object
}
