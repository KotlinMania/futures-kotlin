// port-lint: source stream/futures_unordered/iter.rs
package io.github.kotlinmania.futures.util.stream.futuresunordered.iter

import io.github.kotlinmania.futures.util.stream.futuresunordered.FuturesUnordered
import io.github.kotlinmania.futures.util.stream.futuresunordered.task.Task
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.TypeLayout
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.isNull
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering.Relaxed

/**
 * Mutable iterator over all futures in the unordered set.
 */
public open class IterPinMut<Fut> internal constructor(
    taskCtorArg: ConstPtr,
    public var len: Int,
    markerCtorArg: PhantomData<FuturesUnordered<Fut>>,
) : Iterable<Pin<Fut>> {
    public var task: ConstPtr = taskCtorArg
        internal set

    public var marker: PhantomData<FuturesUnordered<Fut>> = markerCtorArg
        internal set

    override fun iterator(): Iterator<Pin<Fut>> = object : AbstractIterator<Pin<Fut>>() {
        override fun computeNext() {
            when (val v = this@IterPinMut.next()) {
                null -> done()
                else -> setNext(v)
            }
        }
    }

    public open fun next(): Pin<Fut>? {
        if (this.task.isNull()) {
            return null
        }
        return run {
            val future = rustDerefPtr<Fut?>(rustDerefPtr<Task<Fut>>(this.task).future.get())!!
            // Mutable access to a previously shared `FuturesUnordered` implies
            // that the other threads already released the object before the
            // current thread acquired it, so relaxed ordering can be used and
            // valid `nextAll` checks can be skipped.
            val next = rustDerefPtr<Task<Fut>>(this.task).nextAll.load(Relaxed)
            this.task = next
            this.len -= 1
            Pin.newUnchecked(future)
        }
    }

    public open fun sizeHint(): Pair<Int, Int?> = Pair(this.len, this.len)

    public companion object {
        public fun <Fut> typeLayout(): TypeLayout<IterPinMut<Fut>> =
            object : TypeLayout<IterPinMut<Fut>> {
                override val alignBytes: Long = 8L
                override val sizeBytes: Long = 16L
                override fun readNative(addr: Long): IterPinMut<Fut> =
                    IterPinMut(
                        (PrimitiveLayouts.constPtrLayout(64)).readNative(addr),
                        (PrimitiveLayouts.USIZE32).readNative(addr + 8L),
                        (PhantomData.typeLayout<FuturesUnordered<Fut>>()).readNative(addr + 12L),
                    )
                override fun writeNative(addr: Long, value: IterPinMut<Fut>) {
                    (PrimitiveLayouts.constPtrLayout(64)).writeNative(addr, value.task)
                    (PrimitiveLayouts.USIZE32).writeNative(addr + 8L, value.len)
                    (PhantomData.typeLayout<FuturesUnordered<Fut>>()).writeNative(addr + 12L, value.marker)
                }
                override fun readBytes(buf: ByteArray, offset: Int): IterPinMut<Fut> =
                    IterPinMut(
                        (PrimitiveLayouts.constPtrLayout(64)).readBytes(buf, offset),
                        (PrimitiveLayouts.USIZE32).readBytes(buf, offset + 8),
                        (PhantomData.typeLayout<FuturesUnordered<Fut>>()).readBytes(buf, offset + 12),
                    )
                override fun writeBytes(buf: ByteArray, offset: Int, value: IterPinMut<Fut>) {
                    (PrimitiveLayouts.constPtrLayout(64)).writeBytes(buf, offset, value.task)
                    (PrimitiveLayouts.USIZE32).writeBytes(buf, offset + 8, value.len)
                    (PhantomData.typeLayout<FuturesUnordered<Fut>>()).writeBytes(buf, offset + 12, value.marker)
                }
            }

        public operator fun <Fut> invoke(
            task: ConstPtr,
            len: Int,
            marker: PhantomData<FuturesUnordered<Fut>>,
        ): IterPinMut<Fut> = IterPinMut<Fut>(
            taskCtorArg = task,
            len = len,
            markerCtorArg = marker,
        )
    }
}

/**
 * Mutable iterator over all futures in the unordered set.
 */
public open class IterMut<Fut>(
    public var value: IterPinMut<Fut>,
) : Iterable<Fut> {
    public var field0: IterPinMut<Fut>
        get() = value
        set(v) {
            value = v
        }

    override fun iterator(): Iterator<Fut> = object : AbstractIterator<Fut>() {
        override fun computeNext() {
            when (val v = this@IterMut.next()) {
                null -> done()
                else -> setNext(v)
            }
        }
    }

    public open fun next(): Fut? = this.value.next()?.let(Pin::getMut)

    public open fun sizeHint(): Pair<Int, Int?> = this.value.sizeHint()

    public companion object
}

/**
 * Immutable iterator over all futures in the unordered set.
 */
public open class IterPinRef<Fut> internal constructor(
    taskCtorArg: ConstPtr,
    public var len: Int,
    pendingNextAllCtorArg: MutPtr,
    markerCtorArg: PhantomData<FuturesUnordered<Fut>>,
) : Iterable<Pin<Fut>> {
    public var task: ConstPtr = taskCtorArg
        internal set

    public var pendingNextAll: MutPtr = pendingNextAllCtorArg
        internal set

    public var marker: PhantomData<FuturesUnordered<Fut>> = markerCtorArg
        internal set

    override fun iterator(): Iterator<Pin<Fut>> = object : AbstractIterator<Pin<Fut>>() {
        override fun computeNext() {
            when (val v = this@IterPinRef.next()) {
                null -> done()
                else -> setNext(v)
            }
        }
    }

    public open fun next(): Pin<Fut>? {
        if (this.task.isNull()) {
            return null
        }
        return run {
            val future = rustDerefPtr<Fut?>(rustDerefPtr<Task<Fut>>(this.task).future.get())!!
            // Relaxed ordering can be used since acquire ordering when
            // `headAll` was initially read for this iterator implies acquire
            // ordering for all previously inserted nodes (and we don't need to
            // read `lenAll` again for any other nodes).
            val next = rustDerefPtr<Task<Fut>>(this.task).spinNextAll(this.pendingNextAll, Relaxed)
            this.task = next
            this.len -= 1
            Pin.newUnchecked(future)
        }
    }

    public open fun sizeHint(): Pair<Int, Int?> = Pair(this.len, this.len)

    // SAFETY: we do nothing thread-local and there is no interior mutability,
    // so the usual structural `Send`/`Sync` apply.

    public companion object {
        public fun <Fut> typeLayout(): TypeLayout<IterPinRef<Fut>> =
            object : TypeLayout<IterPinRef<Fut>> {
                override val alignBytes: Long = 8L
                override val sizeBytes: Long = 24L
                override fun readNative(addr: Long): IterPinRef<Fut> =
                    IterPinRef(
                        (PrimitiveLayouts.constPtrLayout(64)).readNative(addr),
                        (PrimitiveLayouts.USIZE32).readNative(addr + 8L),
                        (PrimitiveLayouts.mutPtrLayout(64)).readNative(addr + 16L),
                        (PhantomData.typeLayout<FuturesUnordered<Fut>>()).readNative(addr + 24L),
                    )
                override fun writeNative(addr: Long, value: IterPinRef<Fut>) {
                    (PrimitiveLayouts.constPtrLayout(64)).writeNative(addr, value.task)
                    (PrimitiveLayouts.USIZE32).writeNative(addr + 8L, value.len)
                    (PrimitiveLayouts.mutPtrLayout(64)).writeNative(addr + 16L, value.pendingNextAll)
                    (PhantomData.typeLayout<FuturesUnordered<Fut>>()).writeNative(addr + 24L, value.marker)
                }
                override fun readBytes(buf: ByteArray, offset: Int): IterPinRef<Fut> =
                    IterPinRef(
                        (PrimitiveLayouts.constPtrLayout(64)).readBytes(buf, offset),
                        (PrimitiveLayouts.USIZE32).readBytes(buf, offset + 8),
                        (PrimitiveLayouts.mutPtrLayout(64)).readBytes(buf, offset + 16),
                        (PhantomData.typeLayout<FuturesUnordered<Fut>>()).readBytes(buf, offset + 24),
                    )
                override fun writeBytes(buf: ByteArray, offset: Int, value: IterPinRef<Fut>) {
                    (PrimitiveLayouts.constPtrLayout(64)).writeBytes(buf, offset, value.task)
                    (PrimitiveLayouts.USIZE32).writeBytes(buf, offset + 8, value.len)
                    (PrimitiveLayouts.mutPtrLayout(64)).writeBytes(buf, offset + 16, value.pendingNextAll)
                    (PhantomData.typeLayout<FuturesUnordered<Fut>>()).writeBytes(buf, offset + 24, value.marker)
                }
            }

        public operator fun <Fut> invoke(
            task: ConstPtr,
            len: Int,
            pendingNextAll: MutPtr,
            marker: PhantomData<FuturesUnordered<Fut>>,
        ): IterPinRef<Fut> = IterPinRef<Fut>(
            taskCtorArg = task,
            len = len,
            pendingNextAllCtorArg = pendingNextAll,
            markerCtorArg = marker,
        )
    }
}

/**
 * Immutable iterator over all the futures in the unordered set.
 */
public open class Iter<Fut>(
    public var value: IterPinRef<Fut>,
) : Iterable<Fut> {
    public var field0: IterPinRef<Fut>
        get() = value
        set(v) {
            value = v
        }

    override fun iterator(): Iterator<Fut> = object : AbstractIterator<Fut>() {
        override fun computeNext() {
            when (val v = this@Iter.next()) {
                null -> done()
                else -> setNext(v)
            }
        }
    }

    public open fun next(): Fut? = this.value.next()?.let(Pin::getRef)

    public open fun sizeHint(): Pair<Int, Int?> = this.value.sizeHint()

    public companion object
}

/**
 * Owned iterator over all futures in the unordered set.
 */
public open class IntoIter<Fut>(
    public var len: Int,
    public var inner: FuturesUnordered<Fut>,
) : Iterable<Fut> {
    override fun iterator(): Iterator<Fut> = object : AbstractIterator<Fut>() {
        override fun computeNext() {
            when (val v = this@IntoIter.next()) {
                null -> done()
                else -> setNext(v)
            }
        }
    }

    public open fun next(): Fut? {
        // `headAll` can be accessed directly and we don't need to spin on
        // `Task.nextAll` since we have exclusive access to the set.
        var task = this.inner.headAll.getMut()
        if (task.isNull()) {
            return null
        }
        return run {
            // Moving out of the future is safe because it is `Unpin`
            val future = task.future.get().take()!!
            // Mutable access to a previously shared `FuturesUnordered` implies
            // that the other threads already released the object before the
            // current thread acquired it, so relaxed ordering can be used and
            // valid `nextAll` checks can be skipped.
            val next = task.nextAll.load(Relaxed)
            task = next
            if (!task.isNull()) {
                task.prevAll.get() = MutPtr(0L)
            }
            this.len -= 1
            future
        }
    }

    public open fun sizeHint(): Pair<Int, Int?> = Pair(this.len, this.len)

    public companion object
}
