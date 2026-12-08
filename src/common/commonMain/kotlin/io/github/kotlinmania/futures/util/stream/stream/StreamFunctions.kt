package io.github.kotlinmania.futures.util.stream.stream

import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.fns.inspectFn
import io.github.kotlinmania.futures.util.stream.stream.flatten.Flatten
import io.github.kotlinmania.futures.util.stream.stream.flatten.new
import io.github.kotlinmania.futures.util.stream.stream.map.Map
import io.github.kotlinmania.futures.util.stream.stream.map.Output
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <St> Flatten.Companion.new(x: St): Flatten<St> where St : Stream = Flatten(inner = Flatten.new(x))

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St> Flatten<St>.getRef(): St where St : Stream = (this.inner).getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> Flatten<St>.getMut(): St where St : Stream = (this.inner).getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> Flatten<St>.getPinMut(): Pin<St> where St : Stream = this.project().inner.getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St> Flatten<St>.intoInner(): St where St : Stream = this.inner.intoInner()

public fun <St> Flatten<St>.isTerminated(): Boolean where St : Stream = this.inner.isTerminated()

public fun <St> Flatten<St>.pollNext(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Item?> where St : Stream = this.project().inner.pollNext(cx)

public fun <St> Flatten<St>.sizeHint(): Pair<Int, Int?> where St : Stream = this.inner.sizeHint()

public fun <St> Flatten<St>.fmt(f: StringBuilder): Result<Unit, Error> where St : Stream = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <St, F> Inspect.Companion.new(x: St, f: F): Inspect<St, F> = Inspect(inner = Map.new(x, inspectFn(f)))

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, F> Inspect<St, F>.getRef(): St = (this.inner).getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, F> Inspect<St, F>.getMut(): St = (this.inner).getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, F> Inspect<St, F>.getPinMut(): Pin<St> = this.project().inner.getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, F> Inspect<St, F>.intoInner(): St = this.inner.intoInner()

public fun <St, F> Inspect<St, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <St, F> Inspect<St, F>.pollNext(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output?> = this.project().inner.pollNext(cx)

public fun <St, F> Inspect<St, F>.sizeHint(): Pair<Int, Int?> = this.inner.sizeHint()

public fun <St, F> Inspect<St, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <St, U, F> FlatMap.Companion.new(x: St, f: F): FlatMap<St, U, F> = FlatMap(inner = Flatten.new(Map.new(x, f)))

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, U, F> FlatMap<St, U, F>.getRef(): St = (this.inner).getRef().getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, U, F> FlatMap<St, U, F>.getMut(): St = (this.inner).getMut().getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, U, F> FlatMap<St, U, F>.getPinMut(): Pin<St> = this.project().inner.getPinMut().getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, U, F> FlatMap<St, U, F>.intoInner(): St = this.inner.intoInner().intoInner()

public fun <St, U, F> FlatMap<St, U, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <St, U, F> FlatMap<St, U, F>.pollNext(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Item?> = this.project().inner.pollNext(cx)

public fun <St, U, F> FlatMap<St, U, F>.sizeHint(): Pair<Int, Int?> = this.inner.sizeHint()

public fun <St, U, F> FlatMap<St, U, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }
