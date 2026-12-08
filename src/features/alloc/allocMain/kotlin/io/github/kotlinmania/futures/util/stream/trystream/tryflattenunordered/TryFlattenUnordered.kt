// port-lint: source stream/try_stream/try_flatten_unordered.rs
package io.github.kotlinmania.futures.util.stream.trystream.tryflattenunordered

import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.stream.TryStream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.util.future.either.Either
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.stream.stream.flattenunordered.FlattenUnorderedWithFlowController
import io.github.kotlinmania.futures.util.stream.stream.flattenunordered.FlowStep
import io.github.kotlinmania.futures.util.stream.stream.flattenunordered.new
import io.github.kotlinmania.futures.util.stream.trystream.intostream.IntoStream
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.ops.controlflow.ControlFlow.Continue
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut

public fun <St> TryFlattenUnordered.Companion.new(stream: St, limit: Any): TryFlattenUnordered<St> where St : TryStream = TryFlattenUnordered(inner = FlattenUnorderedWithFlowController.new(NestedTryStreamIntoEitherTryStream.new(stream), limit.into()))

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St> TryFlattenUnordered<St>.getRef(): St where St : TryStream = (this.inner).getRef().getRef()

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> TryFlattenUnordered<St>.getMut(): St where St : TryStream = (this.inner).getMut().getMut()

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> TryFlattenUnordered<St>.getPinMut(): Pin<St> where St : TryStream = this.project().inner.getPinMut().getPinMut()

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St> TryFlattenUnordered<St>.intoInner(): St where St : TryStream = this.inner.intoInner().intoInner()

public fun <St> TryFlattenUnordered<St>.isTerminated(): Boolean where St : TryStream = this.inner.isTerminated()

public fun <St> TryFlattenUnordered<St>.pollNext(cx: io.github.kotlinmania.rustlang.core.task.wake.Context): io.github.kotlinmania.rustlang.core.task.poll.Poll<Item?> where St : TryStream = this.project().inner.pollNext(cx)

public fun <St> TryFlattenUnordered<St>.sizeHint(): Pair<Int, Int?> where St : TryStream = this.inner.sizeHint()

public fun <St> TryFlattenUnordered<St>.fmt(f: StringBuilder): Result<Unit, Error> where St : TryStream = run { f.append((this.inner).toString()); Result.Ok<Unit, Error>(Unit) }

public fun <St> NestedTryStreamIntoEitherTryStream.Companion.new(stream: St): NestedTryStreamIntoEitherTryStream<St> where St : TryStream = NestedTryStreamIntoEitherTryStream(stream = stream)

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St> NestedTryStreamIntoEitherTryStream<St>.getRef(): St where St : TryStream = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> NestedTryStreamIntoEitherTryStream<St>.getMut(): kotlin.reflect.KMutableProperty0<St> where St : TryStream {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St> NestedTryStreamIntoEitherTryStream<St>.getPinMut(): Pin<St> where St : TryStream = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St> NestedTryStreamIntoEitherTryStream<St>.intoInner(): St where St : TryStream = this.stream

/**
 * Emits a single item immediately, then stream will be terminated.
 */
public open class Single<T>(
    public var value: T?,
) : Stream {
    public var field0: T?
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): Single<T> = Single(value)

    /**
     * Attempts to take inner item immediately. Will always succeed if the stream isn't terminated.
     */
    public open fun nextImmediate(): T? = this.value.also { this.value = null }

    public open fun pollNext(arg0: Context): Poll<T?> = Poll.Ready(this.value.also { this.value = null })

    public open fun sizeHint(): Pair<Int, Int?> = run { val optRecv0 = this.value; val optDefault0 = Pair(0, 0); if (optRecv0 != null) optRecv0.let({ Pair(1, 1) }) else optDefault0 }

    public companion object {
        /**
         * Constructs new `Single` with the given value.
         */
        public fun <T> new(value: T): Single<T> = Single(value)
    }
}

/**
 * Immediately propagates errors occurred in the base stream.
 */
public open class PropagateBaseStreamError<St>(
    public var value: PhantomData<St>,
) {
    public var field0: PhantomData<St>
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): PropagateBaseStreamError<St> = PropagateBaseStreamError(value)

    public companion object
}

public typealias BaseStreamItem<St> = Either<IntoStream<St.Ok>, SingleStreamResult<St.Ok>>

public typealias InnerStreamItem<St> = Item

public fun <St> flowControllerNextStepPropagateBaseStreamErrorSt(item: BaseStreamItem<St>): FlowStep<BaseStreamItem<St>, InnerStreamItem<St>> where St : TryStream =
    when (item) {
        // A new successful inner stream received
        is Either.Left -> {
            val st = item
            FlowStep.Continue(st)
        }
        // An error encountered
        is Either.Right -> {
            val (err) = item
            FlowStep.Return(err.nextImmediate().unwrap())
        }
    }

public typealias SingleStreamResult<St> = Single<Result<Ok, Error>>

public fun <St> NestedTryStreamIntoEitherTryStream<St>.pollNext(cx: Context): Poll<Either<IntoStream<Ok>, SingleStreamResult<Ok>>?> where St : TryStream {
    val item = ready(this.project().stream.tryPollNext(cx))
    val out =
        when (item) {
            null -> { return Poll.Ready(null) }
            else -> {
                val res = item
                when (res) {
                    // Emit successful inner stream as is
                    is Result.Ok -> {
                        val stream = res.okValue()
                        Either.Left(stream.intoStream())
                    }
                    // Wrap an error into a stream containing a single item
                    is Result.Err -> {
                        val err = res
                        val res1 = err.map({ error("unreachable") }).mapErr(Into::into)
                        Either.Right(Single.new(res1))
                    }
                }
            }
        }
    return Poll.Ready(out)
}

public fun <St> NestedTryStreamIntoEitherTryStream<St>.isTerminated(): Boolean where St : TryStream, St : FusedStream = this.stream.isTerminated()
