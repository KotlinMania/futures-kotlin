// port-lint: source stream/poll_immediate.rs
package io.github.kotlinmania.futures.util.stream.pollimmediate

import io.github.kotlinmania.futures.core.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.pinprojectlite.pinProject

public typealias Item<T> = Poll<T>

public fun <T, S> PollImmediate<S>.pollNext(cx: Context): Poll<Poll<T>?> where S : Stream<T> {
    val thisRef = this.project()
    val stream =
        when (val matchVal = thisRef.stream.asMut().asPinMut()) {
            // inner is gone, so we can continue to signal that the stream is closed.
            null -> { return Poll.Ready(null) }
            else -> {
                val inner = matchVal
                inner
            }
        }
    return run {
        val matchVal1 = stream.pollNext(cx)
        when {
            matchVal1 is Poll.Ready && matchVal1.value != null -> {
                val t = matchVal1.value!!
                Poll.Ready(Poll.Ready(t))
            }
            matchVal1 is Poll.Ready && matchVal1.value == null -> {
                thisRef.stream.set(null)
                Poll.Ready(null)
            }
            else -> Poll.Ready(Poll.Pending)
        }
    }
}

public fun <T, S> PollImmediate<S>.sizeHint(): Pair<Int, Int?> where S : Stream<T> = run { val optRecv0 = this.stream; val optDefault0 = Pair(0, 0); if (optRecv0 != null) optRecv0.let(Stream::sizeHint) else optDefault0 }

public fun <S : Stream> PollImmediate<S>.isTerminated(): Boolean = this.stream == null

/**
 * Creates a new stream that always immediately returns [Poll.Ready](core.task.Poll.Ready) when awaiting it.
 *
 * This is useful when immediacy is more important than waiting for the next item to be ready.
 *
 * # Examples
 *
 * ```kotlin
 * import futures.pending
 * import futures.stream
 * import futures.stream.StreamExt
 * import futures.stream.iter
 * import futures.stream.pollImmediate
 * import futures.task.Poll
 *
 * var r = pollImmediate(Holder.pin(iter(1u until 3u)))
 * check(r.next() == Poll.Ready(1))
 * check(r.next() == Poll.Ready(2))
 * check(r.next() == null)
 * var p = pollImmediate(Holder.pin(listOf(run {
 *     pending()
 *     42u.toUByte()
 * })))
 * check(p.next() == Poll.Pending)
 * check(p.next() == Poll.Ready(42))
 * check(p.next() == null)
 * ```
 */
public fun <S : Stream> pollImmediate(s: S): PollImmediate<S> = assertStream<PollImmediate<S>>(PollImmediate(stream = s))
