// port-lint: source io/empty.rs
package io.github.kotlinmania.futures.util.io.empty

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Reader for the [empty] function.
 */
public open class Empty(
    public var priv: Unit,
) : AsyncRead, AsyncBufRead {
    public open fun pollRead(arg0: Context, arg1: MutableList<UByte>): Poll<Result<Int, Error>> = Poll.Ready(ok(0))

    public open fun pollFillBuf(arg0: Context): Poll<Result<List<UByte>, Error>> = Poll.Ready(ok(listOf()))

    public open fun consume(arg0: Int) {}

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = run { f.append("Empty { .. }"); Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit) }

    public companion object
}

/**
 * Constructs a new handle to an empty reader.
 *
 * All reads from the returned reader will return `Poll.Ready(Ok(0))`.
 *
 * # Examples
 *
 * A slightly sad example of not reading anything into a buffer:
 *
 * ```kotlin
 * import futures.io
 * import futures.io.AsyncReadExt
 * import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * var buffer = RustAllocString.new()
 * var reader = ArrayDeque()
 * when (val tryResult = reader.readToString(buffer)) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
 * check(buffer.isEmpty())
 * return Result.Ok(Unit)
 * ```
 */
public fun empty(): Empty = Empty(priv = Unit)
