// port-lint: source stream/try_stream/try_next.rs
package io.github.kotlinmania.futures.util.stream.trystream.trynext

import io.github.kotlinmania.futures.core.future.FusedFuture
import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`tryNext`](TryStreamExt.tryNext) method.
 */
public open class TryNext<St>(
    public var stream: St,
) {
    public companion object {
        public fun <St : TryStream> new(stream: St): TryNext<St> = TryNext(stream = stream)
    }
}

public fun <St> TryNext<St>.isTerminated(): Boolean where St : TryStream, St : FusedStream = this.stream.isTerminated()

public fun <St : TryStream> TryNext<St>.poll(cx: Context): Poll<Result<Ok?, Error>> {
    return when (val tryResult = this.stream.tryPollNextUnpin(cx)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }.map({ Result.Ok(it) })
}
