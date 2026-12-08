// port-lint: source mpsc/sink_impl.rs
package io.github.kotlinmania.futures.channel.mpsc.sinkimpl

import io.github.kotlinmania.futures.channel.mpsc.SendError
import io.github.kotlinmania.futures.channel.mpsc.Sender
import io.github.kotlinmania.futures.channel.mpsc.UnboundedSender
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.sink.Sink
import io.github.kotlinmania.rustlang.core.result.Result

public fun <T> Sender<T>.pollReady(cx: Context): Poll<Result<Unit, SendError>> = this.pollReady(cx)

public fun <T> Sender<T>.startSend(msg: T): Result<Unit, SendError> = this.startSend(msg)

public fun <T> Sender<T>.pollFlush(cx: Context): Poll<Result<Unit, SendError>> =
    run {
        val matchVal = this.pollReady(cx)
        when {
            matchVal is Poll.Ready && matchVal.value is Result.Err && matchVal.value.errValue().isDisconnected() -> {
                // If the receiver disconnected, we consider the sink to be flushed.
                Poll.Ready(Result.Ok(Unit))
            }
            else -> {
                val x = matchVal
                x
            }
        }
    }

public fun <T> Sender<T>.pollClose(arg0: Context): Poll<Result<Unit, SendError>> {
    this.disconnect()
    return Poll.Ready(Result.Ok(Unit))
}

public fun <T> UnboundedSender<T>.pollReady(cx: Context): Poll<Result<Unit, SendError>> = this.pollReady(cx)

public fun <T> UnboundedSender<T>.startSend(msg: T): Result<Unit, SendError> = this.startSend(msg)

public fun <T> UnboundedSender<T>.pollFlush(arg0: Context): Poll<Result<Unit, SendError>> = Poll.Ready(Result.Ok(Unit))

public fun <T> UnboundedSender<T>.pollClose(arg0: Context): Poll<Result<Unit, SendError>> {
    this.disconnect()
    return Poll.Ready(Result.Ok(Unit))
}

public fun <T> UnboundedSender<T>.pollReadyT(cx: Context): Poll<Result<Unit, SendError>> = this.pollReady(cx)

public fun <T> UnboundedSender<T>.startSendT(msg: T): Result<Unit, SendError> = this.unboundedSend(msg).mapErr({ it.intoSendError() })

public fun <T> UnboundedSender<T>.pollFlushT(arg0: Context): Poll<Result<Unit, SendError>> = Poll.Ready(Result.Ok(Unit))

public fun <T> UnboundedSender<T>.pollCloseT(arg0: Context): Poll<Result<Unit, SendError>> {
    this.closeChannel()
    return Poll.Ready(Result.Ok(Unit))
}
