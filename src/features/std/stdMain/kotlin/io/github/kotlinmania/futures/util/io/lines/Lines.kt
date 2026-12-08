// port-lint: source io/lines.rs
package io.github.kotlinmania.futures.util.io.lines

import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncBufRead
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.io.readline.readLineInternal
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.mem.take
import io.github.kotlinmania.rustlang.core.result.Result

public typealias Item = Result<RustAllocString, Error>

public fun <R : AsyncBufRead> Lines.Companion.new(reader: R): Lines<R> = Lines(reader = reader, buf = RustAllocString.new().asStr(), bytes = Vec.new(), read = 0)

public fun <R : AsyncBufRead> Lines<R>.pollNext(cx: Context): Poll<Result<RustAllocString, Error>?> {
    val thisRef = this.project()
    val n = when (val tryResult = ready(readLineInternal(thisRef.reader, cx, thisRef.buf, thisRef.bytes, thisRef.read))) { is Result.Ok -> tryResult.okValue(); is Result.Err -> return Result.Err(tryResult.errValue()) }
    thisRef.read = 0
    if (n == 0 && thisRef.buf.isEmpty()) {
        return Poll.Ready(null)
    }
    if (thisRef.buf.endsWith('\n')) {
        thisRef.buf.pop()
        if (thisRef.buf.endsWith('\r')) {
            thisRef.buf.pop()
        }
    }
    return Poll.Ready(ok(take(thisRef.buf)))
}
