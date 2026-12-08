// port-lint: source io/seek.rs
package io.github.kotlinmania.futures.util.io.seek

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncSeek
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.seek.SeekFrom
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Future for the [`seek`](io.AsyncSeekExt.seek) method.
 */
public open class Seek<S>(
    public var seek: S,
    public var pos: SeekFrom,
) {
    public companion object {
        public fun <S : AsyncSeek> new(seek: S, pos: SeekFrom): Seek<S> = Seek(seek = seek, pos = pos)
    }
}

public fun <S : AsyncSeek> Seek<S>.poll(cx: Context): Poll<Result<ULong, Error>> {
    val thisRef = this
    return Pin.new(thisRef.seek).pollSeek(cx, thisRef.pos)
}
