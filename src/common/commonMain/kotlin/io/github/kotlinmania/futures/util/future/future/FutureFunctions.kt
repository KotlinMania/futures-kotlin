package io.github.kotlinmania.futures.util.future.future

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.fns.IntoFn
import io.github.kotlinmania.futures.util.fns.OkFn
import io.github.kotlinmania.futures.util.fns.inspectFn
import io.github.kotlinmania.futures.util.future.future.flatten.Flatten
import io.github.kotlinmania.futures.util.future.future.flatten.new
import io.github.kotlinmania.futures.util.future.future.map.Map
import io.github.kotlinmania.futures.util.stream.once.Once
import io.github.kotlinmania.futures.util.stream.once.Output
import io.github.kotlinmania.futures.util.stream.stream.then.Then
import io.github.kotlinmania.futures.util.stream.trystream.intostream.IntoStream
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.result.Result

public fun <Output, F> Flatten.Companion.new(x: F): Flatten<F> where F : Future<Output> = Flatten(inner = Flatten.new(x))

public fun <Output, F> Flatten<F>.isTerminated(): Boolean where F : Future<Output> = this.inner.isTerminated()

public fun <Output, F> Flatten<F>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> where F : Future<Output> = this.project().inner.poll(cx)

public fun <Output, F> Flatten<F>.fmt(f: StringBuilder): Result<Unit, Error> where F : Future<Output> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Output, F> FlattenStream.Companion.new(x: F): FlattenStream<F> where F : Future<Output> = FlattenStream(inner = Flatten.new(x))

public fun <Output, F> FlattenStream<F>.isTerminated(): Boolean where F : Future<Output> = this.inner.isTerminated()

public fun <Output, F> FlattenStream<F>.pollNext(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Item?> where F : Future<Output> = this.project().inner.pollNext(cx)

public fun <Output, F> FlattenStream<F>.sizeHint(): Pair<Int, Int?> where F : Future<Output> = this.inner.sizeHint()

public fun <Output, F> FlattenStream<F>.fmt(f: StringBuilder): Result<Unit, Error> where F : Future<Output> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut, F> new(x: Fut, f: F): Map<Fut, F> = Map(inner = Map.new(x, f))

public fun <Fut, F> Map<Fut, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut, F> Map<Fut, F>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut, F> Map<Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <F> IntoStream.Companion.new(x: F): IntoStream<F> = IntoStream(inner = Once.new(x))

public fun <F> IntoStream<F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <F> IntoStream<F>.pollNext(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output?> = this.project().inner.pollNext(cx)

public fun <F> IntoStream<F>.sizeHint(): Pair<Int, Int?> = this.inner.sizeHint()

public fun <F> IntoStream<F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut, T> MapInto.Companion.new(x: Fut): MapInto<Fut, T> = MapInto(inner = Map.new(x, IntoFn()))

public fun <Fut, T> MapInto<Fut, T>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut, T> MapInto<Fut, T>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut, T> MapInto<Fut, T>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut1, Fut2, F> Then.Companion.new(x: Fut1, y: F): Then<Fut1, Fut2, F> = Then(inner = Flatten.new(Map.new(x, y)))

public fun <Fut1, Fut2, F> Then<Fut1, Fut2, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut1, Fut2, F> Then<Fut1, Fut2, F>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut1, Fut2, F> Then<Fut1, Fut2, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut, F> Inspect.Companion.new(x: Fut, f: F): Inspect<Fut, F> = Inspect(inner = Map.new(x, inspectFn(f)))

public fun <Fut, F> Inspect<Fut, F>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut, F> Inspect<Fut, F>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut, F> Inspect<Fut, F>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut> NeverError.Companion.new(x: Fut): NeverError<Fut> = NeverError(inner = Map.new(x, OkFn()))

public fun <Fut> NeverError<Fut>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut> NeverError<Fut>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut> NeverError<Fut>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <Fut> UnitError.Companion.new(x: Fut): UnitError<Fut> = UnitError(inner = Map.new(x, OkFn()))

public fun <Fut> UnitError<Fut>.isTerminated(): Boolean = this.inner.isTerminated()

public fun <Output, Fut> UnitError<Fut>.poll(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Output> = this.project().inner.poll(cx)

public fun <Fut> UnitError<Fut>.fmt(f: StringBuilder): Result<Unit, Error> = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }
