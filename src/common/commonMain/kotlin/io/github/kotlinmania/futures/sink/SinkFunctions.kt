package io.github.kotlinmania.futures.sink

import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

public fun <Error, P, Item> Pin<P>.pollReady(cx: Context): Poll<Result<Unit, Error>> = this.getMut().pollReady(cx)

public fun <Error, P, Item> Pin<P>.startSend(item: Item): Result<Unit, Error> = this.getMut().startSend(item)

public fun <Error, P, Item> Pin<P>.pollFlush(cx: Context): Poll<Result<Unit, Error>> = this.getMut().pollFlush(cx)

public fun <Error, P, Item> Pin<P>.pollClose(cx: Context): Poll<Result<Unit, Error>> = this.getMut().pollClose(cx)
