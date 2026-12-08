// port-lint: source stream/select_all.rs
package io.github.kotlinmania.futures.util.stream.selectall

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.stream.assertStream
import io.github.kotlinmania.futures.util.stream.futuresunordered.FuturesUnordered
import io.github.kotlinmania.futures.util.stream.futuresunordered.intoIter
import io.github.kotlinmania.futures.util.stream.futuresunordered.isTerminated
import io.github.kotlinmania.futures.util.stream.stream.intofuture.StreamFuture
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

// An unbounded set of streams

/**
 * An unbounded set of streams
 *
 * This "combinator" provides the ability to maintain a set of streams
 * and drive them all to completion.
 *
 * Streams are pushed into this set and their realized values are
 * yielded as they become ready. Streams will only be polled when they
 * generate notifications. This allows to coordinate a large number of streams.
 *
 * Note that you can create a ready-made `SelectAll` via the
 * `selectAll` function in the `stream` module, or you can start with an
 * empty set with the `SelectAll.new` constructor.
 */
public open class SelectAll<St> internal constructor(
    innerCtorArg: FuturesUnordered<StreamFuture<St>>,
) {
    public var inner: FuturesUnordered<StreamFuture<St>> = innerCtorArg
        internal set

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { f.append("SelectAll { ... }"); Result.Ok<Unit, Error>(Unit) }

    public companion object {
        public operator fun <St> invoke(
            inner: FuturesUnordered<StreamFuture<St>>,
        ): SelectAll<St> = SelectAll<St>(
            innerCtorArg = inner,
        )

        /**
         * Constructs a new, empty `SelectAll`
         *
         * The returned `SelectAll` does not contain any streams and, in this
         * state, `SelectAll.poll` will return `Poll.Ready(None)`.
         */
        public fun <St : Stream> new(): SelectAll<St> = SelectAll(inner = FuturesUnordered.new())
    }
}

/**
 * Returns the number of streams contained in the set.
 *
 * This represents the total number of in-flight streams.
 */
public fun <St : Stream> SelectAll<St>.len(): Int = this.inner.len()

/**
 * Returns `true` if the set contains no streams
 */
public fun <St : Stream> SelectAll<St>.isEmpty(): Boolean = this.inner.isEmpty()

/**
 * Push a stream into the set.
 *
 * This function submits the given stream to the set for managing. This
 * function will not call `poll` on the submitted stream. The caller must
 * ensure that `SelectAll.poll` is called in order to receive task
 * notifications.
 */
public fun <St : Stream> SelectAll<St>.push(stream: St) {
    this.inner.push(stream.intoFuture())
}

/**
 * Returns an iterator that allows inspecting each stream in the set.
 */
public fun <St : Stream> SelectAll<St>.iter(): Iter<St> = Iter(this.inner.iter())

/**
 * Returns an iterator that allows modifying each stream in the set.
 */
public fun <St : Stream> SelectAll<St>.iterMut(): IterMut<St> = IterMut(this.inner.iterMut())

/**
 * Clears the set, removing all streams.
 */
public fun <St : Stream> SelectAll<St>.clear() {
    this.inner.clear()
}

public fun <St : Stream> defaultSelectAllSt(): SelectAll<St> = SelectAll.new<St>()

public fun <St : Stream> SelectAll<St>.pollNext(cx: Context): Poll<Item?> {
    while (true) {
        run {
            val matchVal = ready(this.inner.pollNextUnpin(cx))
            when {
                matchVal != null && matchVal.first != null -> {
                    val item = matchVal.first!!
                    val remaining = matchVal.second
                    this.push(remaining)
                    return Poll.Ready(item)
                }
                matchVal != null && matchVal.first == null -> {
                    // `FuturesUnordered` thinks it isn't terminated
                    // because it yielded a Some.
                    // We do not return, but poll `FuturesUnordered`
                    // in the next loop iteration.
                }
                else -> { return Poll.Ready(null) }
            }
        }
    }
}

public fun <St : Stream> SelectAll<St>.isTerminated(): Boolean = this.inner.isTerminated()

/**
 * Convert a list of streams into a `Stream` of results from the streams.
 *
 * This essentially takes a list of streams (e.g. a vector, an iterator, etc.)
 * and bundles them together into a single stream.
 * The stream will yield items as they become available on the underlying
 * streams internally, in the order they become available.
 *
 * Note that the returned set can also be used to dynamically push more
 * streams into the set as they become available.
 *
 * This function is only available when the `std` or `alloc` feature of this
 * library is activated, and it is activated by default.
 */
public fun <I> selectAll(streams: I): SelectAll<Item> {
    val set = SelectAll.new<Item>()
    for (stream in streams) {
        set.push(stream)
    }
    return assertStream<Any?>(set)
}

public fun <St : Stream, T : Iterable<St>> fromIteratorFromIterSelectAllSt(iter: T): SelectAll<St> = selectAll(iter)

public fun <St : Stream, T : Iterable<St>> SelectAll<St>.extend(iter: T) {
    for (st in iter) {
        this.push(st)
    }
}

public fun <St : Stream> SelectAll<St>.intoIter(): IntoIter<St> = IntoIter(this.inner.intoIter())

/**
 * Immutable iterator over all streams in the unordered set.
 */
public open class Iter<St> internal constructor(
    valueCtorArg: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.Iter<StreamFuture<St>>,
) {
    public var value: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.Iter<StreamFuture<St>> = valueCtorArg
        internal set

    public var field0: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.Iter<StreamFuture<St>>
        get() = value
        set(v) {
            value = v
        }

    public companion object {
        public operator fun <St> invoke(
            value: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.Iter<StreamFuture<St>>,
        ): Iter<St> = Iter<St>(
            valueCtorArg = value,
        )
    }
}

/**
 * Mutable iterator over all streams in the unordered set.
 */
public open class IterMut<St> internal constructor(
    valueCtorArg: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IterMut<StreamFuture<St>>,
) {
    public var value: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IterMut<StreamFuture<St>> = valueCtorArg
        internal set

    public var field0: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IterMut<StreamFuture<St>>
        get() = value
        set(v) {
            value = v
        }

    public companion object {
        public operator fun <St> invoke(
            value: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IterMut<StreamFuture<St>>,
        ): IterMut<St> = IterMut<St>(
            valueCtorArg = value,
        )
    }
}

/**
 * Owned iterator over all streams in the unordered set.
 */
public open class IntoIter<St> internal constructor(
    valueCtorArg: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IntoIter<StreamFuture<St>>,
) {
    public var value: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IntoIter<StreamFuture<St>> = valueCtorArg
        internal set

    public var field0: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IntoIter<StreamFuture<St>>
        get() = value
        set(v) {
            value = v
        }

    public companion object {
        public operator fun <St> invoke(
            value: io.github.kotlinmania.futures.util.stream.futuresunordered.iter.IntoIter<StreamFuture<St>>,
        ): IntoIter<St> = IntoIter<St>(
            valueCtorArg = value,
        )
    }
}

public fun <St : Stream> Iter<St>.next(): St? {
    val st = (this.value.next() ?: return null)
    val next = st.getRef()
    // This should always be true because FuturesUnordered removes completed futures.
    check(next != null)
    return next
}

public fun <St : Stream> Iter<St>.sizeHint(): Pair<Int, Int?> = this.value.sizeHint()

public fun <St : Stream> IterMut<St>.next(): St? {
    val st = (this.value.next() ?: return null)
    val next = st.getMut()
    // This should always be true because FuturesUnordered removes completed futures.
    check(next != null)
    return next
}

public fun <St : Stream> IterMut<St>.sizeHint(): Pair<Int, Int?> = this.value.sizeHint()

public fun <St : Stream> IntoIter<St>.next(): St? {
    val st = (this.value.next() ?: return null)
    val next = st.intoInner()
    // This should always be true because FuturesUnordered removes completed futures.
    check(next != null)
    return next
}

public fun <St : Stream> IntoIter<St>.sizeHint(): Pair<Int, Int?> = this.value.sizeHint()
