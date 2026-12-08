// port-lint: source io/read.rs
package io.github.kotlinmania.futures.util.io.read

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`read`](AsyncReadExt.read) method.
 */
public open class Read<R>(
    public var reader: R,
    public var buf: MutableList<UByte>,
) {
    public companion object {
        public fun <R : AsyncRead> new(reader: R, buf: MutableList<UByte>): Read<R> = Read(reader = reader, buf = buf)
    }
}

public fun <R : AsyncRead> Read<R>.poll(cx: Context): Poll<Result<Int, Error>> {
    val thisRef = this
    return Pin.new(thisRef.reader).pollRead(cx, thisRef.buf)
}
