// port-lint: source sink/fanout.rs
package io.github.kotlinmania.futures.util.sink.fanout

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.result.Result as FmtResult

public fun <Si1, Si2> Fanout.Companion.new(sink1: Si1, sink2: Si2): Fanout<Si1, Si2> = Fanout(sink1 = sink1, sink2 = sink2)

/**
 * Get a shared reference to the inner sinks.
 */
public fun <Si1, Si2> Fanout<Si1, Si2>.getRef(): Pair<Si1, Si2> = Pair(this.sink1, this.sink2)

/**
 * Get a mutable reference to the inner sinks.
 */
public fun <Si1, Si2> Fanout<Si1, Si2>.getMut(): Pair<Si1, Si2> = Pair(this.sink1, this.sink2)

/**
 * Get a pinned mutable reference to the inner sinks.
 */
public fun <Si1, Si2> Fanout<Si1, Si2>.getPinMut(): Pair<Pin<Si1>, Pin<Si2>> {
    val thisRef = this.project()
    return Pair(thisRef.sink1, thisRef.sink2)
}

/**
 * Consumes this combinator, returning the underlying sinks.
 *
 * Note that this may discard intermediate state of this combinator,
 * so care should be taken to avoid losing resources when this is called.
 */
public fun <Si1, Si2> Fanout<Si1, Si2>.intoInner(): Pair<Si1, Si2> = Pair(this.sink1, this.sink2)

public fun <Si1, Si2> Fanout<Si1, Si2>.fmt(f: StringBuilder): FmtResult = DebugStruct(f, "Fanout").field("sink1", this.sink1).field("sink2", this.sink2).finish()

public fun <Si1, Si2, Item> Fanout<Si1, Si2>.pollReady(cx: Context): Poll<Result<Unit, Error>> where Si1 : Sink<Item>, Si2 : Sink<Item, Error> {
    val thisRef = this.project()
    val sink1Ready = when (val tryResult = thisRef.sink1.pollReady(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    val sink2Ready = when (val tryResult = thisRef.sink2.pollReady(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    val ready = sink1Ready && sink2Ready
    return if (ready) {
        Poll.Ready(ok(Unit))
    } else {
        Poll.Pending
    }
}

public fun <Si1, Si2, Item> Fanout<Si1, Si2>.startSend(item: Item, cloneItemFn: (Item) -> Item = { it }): Result<Unit, Error> where Si1 : Sink<Item>, Si2 : Sink<Item, Error> {
    val thisRef = this.project()
    when (val tryResult = thisRef.sink1.startSend(cloneItemFn(item), cloneItemFn)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err<Unit, Error>(tryResult.errValue()) }
    when (val tryResult = thisRef.sink2.startSend(item, cloneItemFn)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err<Unit, Error>(tryResult.errValue()) }
    return ok(Unit)
}

public fun <Si1, Si2, Item> Fanout<Si1, Si2>.pollFlush(cx: Context): Poll<Result<Unit, Error>> where Si1 : Sink<Item>, Si2 : Sink<Item, Error> {
    val thisRef = this.project()
    val sink1Ready = when (val tryResult = thisRef.sink1.pollFlush(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    val sink2Ready = when (val tryResult = thisRef.sink2.pollFlush(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    val ready = sink1Ready && sink2Ready
    return if (ready) {
        Poll.Ready(ok(Unit))
    } else {
        Poll.Pending
    }
}

public fun <Si1, Si2, Item> Fanout<Si1, Si2>.pollClose(cx: Context): Poll<Result<Unit, Error>> where Si1 : Sink<Item>, Si2 : Sink<Item, Error> {
    val thisRef = this.project()
    val sink1Ready = when (val tryResult = thisRef.sink1.pollClose(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    val sink2Ready = when (val tryResult = thisRef.sink2.pollClose(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.isReady()
    val ready = sink1Ready && sink2Ready
    return if (ready) {
        Poll.Ready(ok(Unit))
    } else {
        Poll.Pending
    }
}
