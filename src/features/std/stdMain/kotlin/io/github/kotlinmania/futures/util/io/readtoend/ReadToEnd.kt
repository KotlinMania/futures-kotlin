// port-lint: source io/read_to_end.rs
package io.github.kotlinmania.futures.util.io.readtoend

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncRead
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.err
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.io.initialize
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

/**
 * Future for the [`readToEnd`](AsyncReadExt.readToEnd) method.
 */
public open class ReadToEnd<R> internal constructor(
    public var reader: R,
    bufCtorArg: Vec<UByte, Global>,
    public var startLen: Int,
) {
    public var buf: Vec<UByte, Global> = bufCtorArg
        internal set

    public companion object {
        public operator fun <R> invoke(
            reader: R,
            buf: Vec<UByte, Global>,
            startLen: Int,
        ): ReadToEnd<R> = ReadToEnd<R>(
            reader = reader,
            bufCtorArg = buf,
            startLen = startLen,
        )

        public fun <R : AsyncRead> new(reader: R, buf: Vec<UByte, Global>): ReadToEnd<R> {
            val startLen = buf.len()
            return ReadToEnd(reader = reader, buf = buf, startLen = startLen)
        }
    }
}

public open class Guard internal constructor(
    bufCtorArg: Vec<UByte, Global>,
    public var len: Int,
) : AutoCloseable {
    public var buf: Vec<UByte, Global> = bufCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    public open fun drop() {
        run {
            this.buf.setLen(this.len)
        }
    }

    public companion object {
        public operator fun invoke(
            buf: Vec<UByte, Global>,
            len: Int,
        ): Guard = Guard(
            bufCtorArg = buf,
            len = len,
        )
    }
}

// This uses an adaptive system to extend the vector when it fills. We want to
// avoid paying to allocate and zero a huge chunk of memory if the reader only
// has 4 bytes while still making large reads if the reader does have a ton
// of data to return. Simply tacking on an extra DEFAULT_BUF_SIZE space every
// time is 4,500 times (!) slower than this if the reader has a very small
// amount of data to return.
//
// Because we're extending the buffer with uninitialized data for trusted
// readers, we need to make sure to truncate that if any of this panics.
public fun <R : AsyncRead> readToEndInternal(rd: Pin<R>, cx: Context, buf: Vec<UByte, Global>, startLen: Int): Poll<Result<Int, Error>> {
    val g = Guard(len = buf.len(), buf = buf)
    while (true) {
        if (g.len == g.buf.len()) {
            run {
                g.buf.reserve(32)
                val capacity = g.buf.capacity()
                g.buf.setLen(capacity)
                run { val subSlice1 = g.buf.asSlice().subList(g.len, g.buf.len()).toMutableList(); try { initialize(rd, subSlice1) } finally { for (subIdx1 in subSlice1.indices) g.buf.set((g.len) + subIdx1, subSlice1[subIdx1]) } }
            }
        }
        val buf1 = g.buf.asSlice().subList(g.len, g.buf.len())
        run {
            val matchVal = ready(rd.asMut().pollRead(cx, buf1))
            when {
                matchVal is Result.Ok && matchVal.okValue() == 0 -> { return Poll.Ready(ok(g.len - startLen)) }
                matchVal is Result.Ok -> {
                    val n = matchVal.okValue()
                    // We can't allow bogus values from read. If it is too large, the returned vec could have its length
                    // set past its capacity, or if it overflows the vec could be shortened which could create an invalid
                    // string if this is called via readToString.
                    check(n <= buf1.size)
                    g.len += n
                }
                matchVal is Result.Err -> {
                    val e = matchVal.errValue()
                    return Poll.Ready(err(e))
                }
                else -> error("unreachable")
            }
        }
    }
}

public fun <A> ReadToEnd<A>.poll(cx: Context): Poll<Result<Int, Error>> where A : AsyncRead {
    val thisRef = this
    return readToEndInternal(Pin.new(thisRef.reader), cx, thisRef.buf, thisRef.startLen)
}
