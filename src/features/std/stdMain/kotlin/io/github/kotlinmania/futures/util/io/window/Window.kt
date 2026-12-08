// port-lint: source io/window.rs
package io.github.kotlinmania.futures.util.io.window

import io.github.kotlinmania.rustlang.core.convert.AsMut
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.ops.range.Bound
import io.github.kotlinmania.rustlang.core.ops.range.Range
import io.github.kotlinmania.rustlang.core.ops.range.RangeBounds
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

/**
 * An owned window around an underlying buffer.
 *
 * Normally slices work great for considering sub-portions of a buffer, but
 * unfortunately a slice is a *borrowed* type in Rust which has an associated
 * scope. When working with future and async I/O these scopes are not
 * always appropriate, and are sometimes difficult to store in tasks. This
 * type strives to fill this gap by providing an "owned slice" around an
 * underlying buffer of bytes.
 *
 * A `Window<T>` wraps an underlying buffer, `T`, and has configurable
 * start/end indexes to alter the behavior of the `AsRef<[UByte]>` implementation
 * that this type carries.
 *
 * This type can be particularly useful when working with the `writeAll`
 * combinator in this crate. Data can be sliced via `Window`, consumed by
 * `writeAll`, and then earned back once the write operation finishes through
 * the `intoInner` method on this type.
 */
public open class Window<T> internal constructor(
    public var inner: T,
    rangeCtorArg: Range<Int>,
) {
    public var range: Range<Int> = rangeCtorArg
        internal set

    public companion object {
        public operator fun <T> invoke(
            inner: T,
            range: Range<Int>,
        ): Window<T> = Window<T>(
            inner = inner,
            rangeCtorArg = range,
        )

        /**
         * Creates a new window around the buffer `t` defaulting to the entire
         * slice.
         *
         * Further methods can be called on the returned `Window<T>` to alter the
         * window into the data provided.
         */
        public fun new(t: List<UByte>): Window<List<UByte>> = Window(range = Range(start = 0, end = t.size), inner = t)
    }
}

/**
 * Gets a shared reference to the underlying buffer inside of this
 * `Window`.
 */
public fun Window<List<UByte>>.getRef(): List<UByte> = this.inner

/**
 * Gets a mutable reference to the underlying buffer inside of this
 * `Window`.
 */
public fun Window<List<UByte>>.getMut(): kotlin.reflect.KMutableProperty0<List<UByte>> {
    return this::inner
}

/**
 * Consumes this `Window`, returning the underlying buffer.
 */
public fun Window<List<UByte>>.intoInner(): List<UByte> = this.inner

/**
 * Returns the starting index of this window into the underlying buffer
 * `T`.
 */
public fun Window<List<UByte>>.start(): Int = this.range.start

/**
 * Returns the end index of this window into the underlying buffer
 * `T`.
 */
public fun Window<List<UByte>>.end(): Int = this.range.end

/**
 * Changes the range of this window to the range specified.
 *
 * # Panics
 *
 * This method will panic if `range` is out of bounds for the underlying
 * slice or if [startBound] of `range` comes after the [endBound].
 */
public fun <R : RangeBounds<Int>> Window<List<UByte>>.set(range: R) {
    val start =
        when (val matchVal = range.startBound()) {
            is Bound.Included -> {
                val (n) = matchVal
                n
            }
            is Bound.Excluded -> {
                val (n1) = matchVal
                n1 + 1
            }
            Bound.Unbounded -> 0
        }
    val end =
        when (val matchVal1 = range.endBound()) {
            is Bound.Included -> {
                val (n2) = matchVal1
                n2 + 1
            }
            is Bound.Excluded -> {
                val (n3) = matchVal1
                n3
            }
            Bound.Unbounded -> this.inner.len()
        }
    check(end <= this.inner.len())
    check(start <= end)
    this.range.start = start
    this.range.end = end
}

public fun Window<List<UByte>>.asRef(): List<UByte> = this.inner[this.range.start until this.range.end]

public fun <T : AsMut<List<UByte>>> Window<T>.asMut(): MutableList<UByte> = this.inner.asMut()[this.range.start until this.range.end]
