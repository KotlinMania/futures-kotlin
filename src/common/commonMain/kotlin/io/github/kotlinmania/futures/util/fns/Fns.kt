// port-lint: source fns.rs
package io.github.kotlinmania.futures.util.fns

import io.github.kotlinmania.futures.util.future.ready.ok
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.result.Result

public interface FnOnce1<A, out Output> {
    public fun callOnce(arg: A): Output
}

public fun <A, R> ((A) -> R).callOnce(arg: A): R = this(arg)

public interface FnMut1<A, out Output> : FnOnce1<A, Output> {
    public fun callMut(arg: A): Output
}

public fun <A, R> ((A) -> R).callMut(arg: A): R = this(arg)

// Not used, but present for completeness
public interface Fn1<A, out Output> : FnMut1<A, Output> {
    public fun call(arg: A): Output
}

public fun <A, R> ((A) -> R).call(arg: A): R = this(arg)

public open class OkFn<E> internal constructor(
    valueCtorArg: PhantomData<(E) -> Unit>,
) {
    public var value: PhantomData<(E) -> Unit> = valueCtorArg
        internal set

    public var field0: PhantomData<(E) -> Unit>
        get() = value
        set(v) {
            value = v
        }

    public companion object {
        public operator fun <E> invoke(
            value: PhantomData<(E) -> Unit>,
        ): OkFn<E> = OkFn<E>(
            valueCtorArg = value,
        )

        public fun <E> default(): OkFn<E> = OkFn(PhantomData())
    }
}

public fun <A, E> OkFn<E>.callOnce(arg: A): Result<A, E> = ok(arg)

public open class ChainFn<F, G>(
    public var field0: F,
    public var field1: G,
) {
    public open fun clone(): ChainFn<F, G> = ChainFn(field0, field1)

    public companion object
}

public fun <OutputF, OutputG, F, G, A> ChainFn<F, G>.callOnce(arg: A): OutputG where F : FnOnce1<A, OutputF>, G : FnOnce1<OutputF, OutputG> = this.field1.callOnce(this.field0.callOnce(arg))

public fun <OutputF, OutputG, F, G, A> ChainFn<F, G>.callMut(arg: A): OutputG where F : FnMut1<A, OutputF>, G : FnMut1<OutputF, OutputG> = this.field1.callMut(this.field0.callMut(arg))

public fun <OutputF, OutputG, F, G, A> ChainFn<F, G>.call(arg: A): OutputG where F : Fn1<A, OutputF>, G : Fn1<OutputF, OutputG> = this.field1.call(this.field0.call(arg))

public fun <F, G> chainFn(f: F, g: G): ChainFn<F, G> = ChainFn(f, g)

public open class MergeResultFn {
    public open fun clone(): MergeResultFn = MergeResultFn()

    public open fun fmt(f: StringBuilder): Result<Unit, Error> = run { f.append("merge_result"); Result.Ok<Unit, Error>(Unit) }

    public companion object {
        public fun default(): MergeResultFn = MergeResultFn()
    }
}

public fun <T> MergeResultFn.callOnce(arg: Result<T, T>): T =
    when (arg) { is Result.Ok -> {
        val x = arg.okValue()
        x
    }; is Result.Err -> {
        val x1 = arg.errValue()
        x1
    } }

public fun <Output, A> MergeResultFn.callMut(arg: A): T = this.callOnce(arg)

public fun <Output, A> MergeResultFn.call(arg: A): T = this.callOnce(arg)

public fun mergeResultFn(): MergeResultFn = MergeResultFn.default()

public open class InspectFn<F>(
    public var value: F,
) {
    public var field0: F
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): InspectFn<F> = InspectFn(value)

    public companion object
}

// https://github.com/rust-lang/rust/issues/55058
public fun <F, A> InspectFn<F>.callOnce(arg: A): A where F : FnOnce1<A, Unit> {
    this.value.callOnce(arg)
    return arg
}

// https://github.com/rust-lang/rust/issues/55058
public fun <F, A> InspectFn<F>.callMut(arg: A): A where F : FnMut1<A, Unit> {
    this.value.callMut(arg)
    return arg
}

// https://github.com/rust-lang/rust/issues/55058
public fun <F, A> InspectFn<F>.call(arg: A): A where F : Fn1<A, Unit> {
    this.value.call(arg)
    return arg
}

public fun <F> inspectFn(f: F): InspectFn<F> = InspectFn(f)

public open class MapOkFn<F>(
    public var value: F,
) {
    public var field0: F
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): MapOkFn<F> = MapOkFn(value)

    public companion object
}

public fun <Output, F, T, E> MapOkFn<F>.callOnce(arg: Result<T, E>): Result<Output, E> where F : FnOnce1<T, Output> = arg.map({ x -> this.value.callOnce(x) })

public fun <Output, F, T, E> MapOkFn<F>.callMut(arg: Result<T, E>): Result<Output, E> where F : FnMut1<T, Output> = arg.map({ x -> this.value.callMut(x) })

public fun <Output, F, T, E> MapOkFn<F>.call(arg: Result<T, E>): Result<Output, E> where F : Fn1<T, Output> = arg.map({ x -> this.value.call(x) })

public fun <F> mapOkFn(f: F): MapOkFn<F> = MapOkFn(f)

public open class MapErrFn<F>(
    public var value: F,
) {
    public var field0: F
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): MapErrFn<F> = MapErrFn(value)

    public companion object
}

public fun <Output, F, T, E> MapErrFn<F>.callOnce(arg: Result<T, E>): Result<T, Output> where F : FnOnce1<E, Output> = arg.mapErr({ x -> this.value.callOnce(x) })

public fun <Output, F, T, E> MapErrFn<F>.callMut(arg: Result<T, E>): Result<T, Output> where F : FnMut1<E, Output> = arg.mapErr({ x -> this.value.callMut(x) })

public fun <Output, F, T, E> MapErrFn<F>.call(arg: Result<T, E>): Result<T, Output> where F : Fn1<E, Output> = arg.mapErr({ x -> this.value.call(x) })

public fun <F> mapErrFn(f: F): MapErrFn<F> = MapErrFn(f)

public open class InspectOkFn<F>(
    public var value: F,
) {
    public var field0: F
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): InspectOkFn<F> = InspectOkFn(value)

    public companion object
}

public fun <F, T, E> InspectOkFn<F>.callOnce(arg: Result<T, E>) where F : FnOnce1<T, Unit> {
    if (arg is Result.Ok) {
        val x = arg.okValue()
        this.value.callOnce(x)
    }
}

public fun <F, T, E> InspectOkFn<F>.callMut(arg: Result<T, E>) where F : FnMut1<T, Unit> {
    if (arg is Result.Ok) {
        val x = arg.okValue()
        this.value.callMut(x)
    }
}

public fun <F, T, E> InspectOkFn<F>.call(arg: Result<T, E>) where F : Fn1<T, Unit> {
    if (arg is Result.Ok) {
        val x = arg.okValue()
        this.value.call(x)
    }
}

public fun <F> inspectOkFn(f: F): InspectOkFn<F> = InspectOkFn(f)

public open class InspectErrFn<F>(
    public var value: F,
) {
    public var field0: F
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): InspectErrFn<F> = InspectErrFn(value)

    public companion object
}

public fun <F, T, E> InspectErrFn<F>.callOnce(arg: Result<T, E>) where F : FnOnce1<E, Unit> {
    if (arg is Result.Err) {
        val x = arg.errValue()
        this.value.callOnce(x)
    }
}

public fun <F, T, E> InspectErrFn<F>.callMut(arg: Result<T, E>) where F : FnMut1<E, Unit> {
    if (arg is Result.Err) {
        val x = arg.errValue()
        this.value.callMut(x)
    }
}

public fun <F, T, E> InspectErrFn<F>.call(arg: Result<T, E>) where F : Fn1<E, Unit> {
    if (arg is Result.Err) {
        val x = arg.errValue()
        this.value.call(x)
    }
}

public fun <F> inspectErrFn(f: F): InspectErrFn<F> = InspectErrFn(f)

public typealias MapOkOrElseFn<F, G> = ChainFn<MapOkFn<F>, ChainFn<MapErrFn<G>, MergeResultFn>>

public fun <F, G> mapOkOrElseFn(f: F, g: G): MapOkOrElseFn<F, G> = chainFn(mapOkFn(f), chainFn(mapErrFn(g), mergeResultFn()))

public open class UnwrapOrElseFn<F>(
    public var value: F,
) {
    public var field0: F
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): UnwrapOrElseFn<F> = UnwrapOrElseFn(value)

    public companion object
}

public fun <F, T, E> UnwrapOrElseFn<F>.callOnce(arg: Result<T, E>): T where F : FnOnce1<E, T> = arg.unwrapOrElse({ x -> this.value.callOnce(x) })

public fun <F, T, E> UnwrapOrElseFn<F>.callMut(arg: Result<T, E>): T where F : FnMut1<E, T> = arg.unwrapOrElse({ x -> this.value.callMut(x) })

public fun <F, T, E> UnwrapOrElseFn<F>.call(arg: Result<T, E>): T where F : Fn1<E, T> = arg.unwrapOrElse({ x -> this.value.call(x) })

public fun <F> unwrapOrElseFn(f: F): UnwrapOrElseFn<F> = UnwrapOrElseFn(f)

public open class IntoFn<T> internal constructor(
    valueCtorArg: PhantomData<() -> T>,
) {
    public var value: PhantomData<() -> T> = valueCtorArg
        internal set

    public var field0: PhantomData<() -> T>
        get() = value
        set(v) {
            value = v
        }

    public companion object {
        public operator fun <T> invoke(
            value: PhantomData<() -> T>,
        ): IntoFn<T> = IntoFn<T>(
            valueCtorArg = value,
        )

        public fun <T> default(): IntoFn<T> = IntoFn(PhantomData())
    }
}

public fun <A, T> IntoFn<T>.callOnce(arg: A): T = arg.into()
