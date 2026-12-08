// port-lint: source sink/send_all.rs
package io.github.kotlinmania.futures.util.sink.sendall

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.stream.stream.fuse.Fuse
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

// https://github.com/rust-lang/rust/issues/60993

/**
 * Future for the [`sendAll`](SinkExt.sendAll) method.
 */
public open class SendAll<Si, St> internal constructor(
    public var sink: Si,
    streamCtorArg: Fuse<St>,
    public var buffered: Ok?,
) where St : TryStream {
    public var stream: Fuse<St> = streamCtorArg
        internal set

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { DebugStruct(f, "SendAll").field("sink", this.sink).field("stream", this.stream).field("buffered", this.buffered).finish(); Result.Ok<Unit, Error>(Unit) }

    // Pinning is never projected to any fields

    public companion object {
        public operator fun <Si, St> invoke(
            sink: Si,
            stream: Fuse<St>,
            buffered: Ok?,
        ): SendAll<Si, St> where St : TryStream = SendAll<Si, St>(
            sink = sink,
            streamCtorArg = stream,
            buffered = buffered,
        )
    }
}

public fun <Si, St, Ok, Error> SendAll.Companion.new(sink: Si, stream: St): SendAll<Si, St> where Si : Sink<Ok, Error>, St : TryStream<Ok, Error>, St : Stream = SendAll(sink = sink, stream = stream.fuse(), buffered = null)

public fun <Si, St, Ok, Error> SendAll<Si, St>.tryStartSend(cx: Context, item: Ok): Poll<Result<Unit, Error>> where Si : Sink<Ok, Error>, St : TryStream<Ok, Error>, St : Stream {
    check(this.buffered == null)
    return when (when (val tryResult = Pin.new(this.sink).pollReady(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }) {
        is Poll.Ready -> Poll.Ready(Pin.new(this.sink).startSend(item))
        Poll.Pending -> {
            this.buffered = item
            Poll.Pending
        }
    }
}

public fun <Si, St, Ok, Error> SendAll<Si, St>.poll(cx: Context): Poll<Result<Unit, Error>> where Si : Sink<Ok, Error>, St : Stream<Result<Ok, Error>> {
    val thisRef = this
    // If we've got an item buffered already, we need to write it to the
    // sink before we can do anything else
    when (val matchVal = thisRef.buffered.also { thisRef.buffered = null }) {
        null -> {}
        else -> {
            val item = matchVal
            when (val tryResult = ready(thisRef.tryStartSend(cx, item))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
        }
    }
    while (true) {
        run {
            val matchVal1 = when (val tryResult = thisRef.stream.tryPollNextUnpin(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
            when {
                matchVal1 is Poll.Ready && matchVal1.value != null -> {
                    val item1 = matchVal1.value!!
                    when (val tryResult = ready(thisRef.tryStartSend(cx, item1))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                }
                matchVal1 is Poll.Ready && matchVal1.value == null -> {
                    when (val tryResult = ready(Pin.new(thisRef.sink).pollFlush(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                    return Poll.Ready(ok(Unit))
                }
                else -> {
                    when (val tryResult = ready(Pin.new(thisRef.sink).pollFlush(cx))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
                    return Poll.Pending
                }
            }
        }
    }
}
