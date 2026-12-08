// port-lint: source io/sink.rs
package io.github.kotlinmania.futures.util.io.sink

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.io.IoSlice
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Writer for the [sink] function.
 */
public open class Sink(
    public var priv: Unit,
) : AsyncWrite {
    public open fun pollWrite(arg0: Context, buf: List<UByte>): Poll<Result<Int, Error>> = Poll.Ready(ok(buf.size))

    public open fun pollWriteVectored(arg0: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> = Poll.Ready(ok(bufs.map({ b -> b.deref().size }).sum()))

    public open fun pollFlush(arg0: Context): Poll<Result<Unit, Error>> = Poll.Ready(ok(Unit))

    public open fun pollClose(arg0: Context): Poll<Result<Unit, Error>> = Poll.Ready(ok(Unit))

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = run { f.append("Sink { .. }"); Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit) }

    public companion object
}

/**
 * Creates an instance of a writer which will successfully consume all data.
 *
 * All calls to `pollWrite` on the returned instance will return `Poll.Ready(Ok(buf.len()))`
 * and the contents of the buffer will not be inspected.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.io
 * import futures.io.AsyncWriteExt
 * import futures.io.sink
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val buffer = Vec.from(listOf(1, 2, 3, 5, 8))
 * var writer = sink()
 * val numBytes = when (val tryResult = writer.write(buffer)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * check(numBytes == 5)
 * return Result.Ok(Unit)
 * ```
 */
public fun sink(): Sink = Sink(priv = Unit)
