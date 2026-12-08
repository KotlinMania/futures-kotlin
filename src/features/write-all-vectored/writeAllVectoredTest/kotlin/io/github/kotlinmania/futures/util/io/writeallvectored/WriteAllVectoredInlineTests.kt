// port-lint: tests io/write_all_vectored.rs
package io.github.kotlinmania.futures.util.io.writeallvectored

import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.io.AsyncWrite
import io.github.kotlinmania.futures.io.IoSlice
import io.github.kotlinmania.futures.util.future.ready.Ready
import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.cmp.min
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Create a new writer that reads from at most `nBufs` and reads
 * `perCall` bytes (in total) per call to write.
 */
internal fun testWriter(nBufs: Int, perCall: Int): TestWriter = TestWriter(nBufs = nBufs, perCall = perCall, written = Vec.new())

// Note: maybe move this the future-test crate?
public open class TestWriter internal constructor(
    public var nBufs: Int,
    public var perCall: Int,
    writtenCtorArg: Vec<UByte, Global>,
) : AsyncWrite {
    public var written: Vec<UByte, Global> = writtenCtorArg
        internal set

    public open fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> = this.pollWriteVectored(cx, listOf(IoSlice.new(buf)))

    public open fun pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> {
        var left = this.perCall
        var written = 0
        for (buf in ArrayDeque(bufs).take(this.nBufs)) {
            val n = min(left, buf.deref().size)
            this.written.extendFromSlice(buf[0 until n].deref())
            left -= n
            written += n
        }
        return Poll.Ready(ok(written))
    }

    public open fun pollFlush(cx: Context): Poll<Result<Unit, Error>> = Poll.Ready(ok(Unit))

    public open fun pollClose(cx: Context): Poll<Result<Unit, Error>> = Poll.Ready(ok(Unit))

    public companion object {
        public operator fun invoke(
            nBufs: Int,
            perCall: Int,
            written: Vec<UByte, Global>,
        ): TestWriter = TestWriter(
            nBufs = nBufs,
            perCall = perCall,
            writtenCtorArg = written,
        )
    }
}

public class WriteAllVectoredInlineTests {
    @kotlin.test.Test
    public fun testWriterReadFromOneBuf() {
        val waker = noopWaker()
        val cx = Context.fromWaker(waker)
        val dst = testWriter(1, 2)
        val dst1 = Pin.new(dst)
        val expected = 0
        run {
            val matchVal = dst1.asMut().pollWrite(cx, listOf())
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok && matchVal.value.okValue() == expected -> {}
                else -> {
                    val got = matchVal
                    error("unexpected result, got: $got, wanted: Ready(Ok($expected))")
                }
            }
        }
        val expected1 = 0
        run {
            val matchVal1 = dst1.asMut().pollWriteVectored(cx, listOf())
            when {
                matchVal1 is Poll.Ready && matchVal1.value is Result.Ok && matchVal1.value.okValue() == expected1 -> {}
                else -> {
                    val got1 = matchVal1
                    error("unexpected result, got: $got1, wanted: Ready(Ok($expected1))")
                }
            }
        }
        val expected2 = 2
        run {
            val matchVal2 = dst1.asMut().pollWrite(cx, listOf(1, 1, 1))
            when {
                matchVal2 is Poll.Ready && matchVal2.value is Result.Ok && matchVal2.value.okValue() == expected2 -> {}
                else -> {
                    val got2 = matchVal2
                    error("unexpected result, got: $got2, wanted: Ready(Ok($expected2))")
                }
            }
        }
        val bufs = listOf(IoSlice.new(listOf(2u.toUByte(), 2u.toUByte(), 2u.toUByte())))
        val expected3 = 2
        run {
            val matchVal3 = dst1.asMut().pollWriteVectored(cx, bufs)
            when {
                matchVal3 is Poll.Ready && matchVal3.value is Result.Ok && matchVal3.value.okValue() == expected3 -> {}
                else -> {
                    val got3 = matchVal3
                    error("unexpected result, got: $got3, wanted: Ready(Ok($expected3))")
                }
            }
        }
        // Only read from first buf.
        val bufs1 = listOf(IoSlice.new(listOf(3u.toUByte())), IoSlice.new(listOf(4u.toUByte(), 4u.toUByte())))
        val expected4 = 1
        run {
            val matchVal4 = dst1.asMut().pollWriteVectored(cx, bufs1)
            when {
                matchVal4 is Poll.Ready && matchVal4.value is Result.Ok && matchVal4.value.okValue() == expected4 -> {}
                else -> {
                    val got4 = matchVal4
                    error("unexpected result, got: $got4, wanted: Ready(Ok($expected4))")
                }
            }
        }
        check(dst1.written == listOf(1, 1, 2, 2, 3))
    }

    @kotlin.test.Test
    public fun testWriterReadFromMultipleBufs() {
        val waker = noopWaker()
        val cx = Context.fromWaker(waker)
        val dst = testWriter(3, 3)
        val dst1 = Pin.new(dst)
        // Read at most 3 bytes from two buffers.
        val bufs = listOf(IoSlice.new(listOf(1u.toUByte())), IoSlice.new(listOf(2u.toUByte(), 2u.toUByte(), 2u.toUByte())))
        val expected = 3
        run {
            val matchVal = dst1.asMut().pollWriteVectored(cx, bufs)
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok && matchVal.value.okValue() == expected -> {}
                else -> {
                    val got = matchVal
                    error("unexpected result, got: $got, wanted: Ready(Ok($expected))")
                }
            }
        }
        // Read at most 3 bytes from three buffers.
        val bufs1 = listOf(IoSlice.new(listOf(3u.toUByte())), IoSlice.new(listOf(4u.toUByte())), IoSlice.new(listOf(5u.toUByte(), 5u.toUByte())))
        val expected1 = 3
        run {
            val matchVal1 = dst1.asMut().pollWriteVectored(cx, bufs1)
            when {
                matchVal1 is Poll.Ready && matchVal1.value is Result.Ok && matchVal1.value.okValue() == expected1 -> {}
                else -> {
                    val got1 = matchVal1
                    error("unexpected result, got: $got1, wanted: Ready(Ok($expected1))")
                }
            }
        }
        check(dst1.written == listOf(1, 2, 2, 3, 4, 5))
    }

    @kotlin.test.Test
    public fun testWriteAllVectored() {
        val waker = noopWaker()
        val cx = Context.fromWaker(waker)
        val tests = Vec.from(listOf(Pair(Vec.new(), listOf()), Pair(Vec.from(listOf(IoSlice.new(listOf()), IoSlice.new(listOf()))), listOf()), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte())))), listOf(1u.toUByte())), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte(), 2u.toUByte())))), listOf(1u.toUByte(), 2u.toUByte())), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte(), 2u.toUByte(), 3u.toUByte())))), listOf(1u.toUByte(), 2u.toUByte(), 3u.toUByte())), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte(), 2u.toUByte(), 3u.toUByte(), 4u.toUByte())))), listOf(1u.toUByte(), 2u.toUByte(), 3u.toUByte(), 4u.toUByte())), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte(), 2u.toUByte(), 3u.toUByte(), 4u.toUByte(), 5u.toUByte())))), listOf(1u.toUByte(), 2u.toUByte(), 3u.toUByte(), 4u.toUByte(), 5u.toUByte())), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte())), IoSlice.new(listOf(2u.toUByte())))), listOf(1u.toUByte(), 2u.toUByte())), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte(), 1u.toUByte())), IoSlice.new(listOf(2u.toUByte(), 2u.toUByte())))), listOf(1u.toUByte(), 1u.toUByte(), 2u.toUByte(), 2u.toUByte())), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte(), 1u.toUByte(), 1u.toUByte())), IoSlice.new(listOf(2u.toUByte(), 2u.toUByte(), 2u.toUByte())))), listOf(1u.toUByte(), 1u.toUByte(), 1u.toUByte(), 2u.toUByte(), 2u.toUByte(), 2u.toUByte())), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte(), 1u.toUByte(), 1u.toUByte(), 1u.toUByte())), IoSlice.new(listOf(2u.toUByte(), 2u.toUByte(), 2u.toUByte(), 2u.toUByte())))), listOf(1u.toUByte(), 1u.toUByte(), 1u.toUByte(), 1u.toUByte(), 2u.toUByte(), 2u.toUByte(), 2u.toUByte(), 2u.toUByte())), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte())), IoSlice.new(listOf(2u.toUByte())), IoSlice.new(listOf(3u.toUByte())))), listOf(1u.toUByte(), 2u.toUByte(), 3u.toUByte())), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte(), 1u.toUByte())), IoSlice.new(listOf(2u.toUByte(), 2u.toUByte())), IoSlice.new(listOf(3u.toUByte(), 3u.toUByte())))), listOf(1u.toUByte(), 1u.toUByte(), 2u.toUByte(), 2u.toUByte(), 3u.toUByte(), 3u.toUByte())), Pair(Vec.from(listOf(IoSlice.new(listOf(1u.toUByte(), 1u.toUByte(), 1u.toUByte())), IoSlice.new(listOf(2u.toUByte(), 2u.toUByte(), 2u.toUByte())), IoSlice.new(listOf(3u.toUByte(), 3u.toUByte(), 3u.toUByte())))), listOf(1u.toUByte(), 1u.toUByte(), 1u.toUByte(), 2u.toUByte(), 2u.toUByte(), 2u.toUByte(), 3u.toUByte(), 3u.toUByte(), 3u.toUByte()))))
        for ((input, wanted) in tests) {
            val dst = testWriter(2, 2)
            run {
                val future = dst.writeAllVectored(input)
                run {
                    val matchVal = Pin.new(future).poll(cx)
                    when {
                        matchVal is Poll.Ready && matchVal.value is Result.Ok -> {}
                        else -> {
                            val other = matchVal
                            error("unexpected result polling future: $other")
                        }
                    }
                }
            }
            check(dst.written == wanted)
        }
    }
}
