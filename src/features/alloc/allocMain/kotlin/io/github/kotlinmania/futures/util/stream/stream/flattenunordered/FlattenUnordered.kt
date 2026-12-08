// port-lint: source stream/stream/flatten_unordered.rs
package io.github.kotlinmania.futures.util.stream.stream.flattenunordered

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.stream.FusedStream
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.futures.core.task.Waker
import io.github.kotlinmania.futures.task.ArcWake
import io.github.kotlinmania.futures.util.future.ready.ready
import io.github.kotlinmania.futures.util.stream.futuresunordered.FuturesUnordered
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.cell.UnsafeCell
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.convert.identity
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.UnresolvedTypeLayout
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.num.nonzero.NonZeroUsize
import io.github.kotlinmania.rustlang.core.option.Option
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicU8
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchUpdate
import io.github.kotlinmania.rustlang.core.sync.atomic.getMut
import io.github.kotlinmania.rustlang.core.sync.atomic.intoInner
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.swap
import io.github.kotlinmania.syn.Item

/**
 * Stream for the [`flattenUnordered`](StreamExt.flattenUnordered)
 * method.
 */
public typealias FlattenUnordered<St> = FlattenUnorderedWithFlowController<St, Unit>

/**
 * There is nothing to poll and stream isn't being polled/waking/woken at the moment.
 */
public val NONE: UByte = 0u.toUByte()

/**
 * Inner streams need to be polled.
 */
public val NEED_TO_POLL_INNER_STREAMS: UByte = 1u.toUByte()

/**
 * The base stream needs to be polled.
 */
public val NEED_TO_POLL_STREAM: UByte = 0x2u.toUByte()

/**
 * Both base stream and inner streams need to be polled.
 */
public val NEED_TO_POLL_ALL: UByte = NEED_TO_POLL_INNER_STREAMS or NEED_TO_POLL_STREAM

/**
 * The current stream is being polled at the moment.
 */
public val POLLING: UByte = 0x4u.toUByte()

/**
 * Stream is being woken at the moment.
 */
public val WAKING: UByte = 0x8u.toUByte()

/**
 * The stream was waked and will be polled.
 */
public val WOKEN: UByte = 0x10u.toUByte()

/**
 * Internal polling state of the stream.
 */
public open class SharedPollState(
    public var state: AtomicU8,
) {
    public open fun clone(): SharedPollState = SharedPollState(state)

    /**
     * Attempts to start polling, returning stored state in case of success.
     * Returns `None` if either waker is waking at the moment.
     */
    public open fun startPolling(): Pair<UByte, PollStateBomb<(SharedPollState) -> UByte>>? {
        val value =
            (this.state.fetchUpdate(Ordering.SeqCst, Ordering.SeqCst, { value ->
                if (value and WAKING == NONE) {
                    POLLING
                } else {
                    null
                }
            }).ok() ?: return null)
        val bomb = PollStateBomb.new(this, { it.reset() })
        return Pair(value, bomb)
    }

    /**
     * Attempts to start the waking process and performs bitwise or with the given value.
     *
     * If some waker is already in progress or stream is already woken/being polled, waking process won't start, however
     * state will be disjuncted with the given value.
     */
    public open fun startWaking(toPoll: UByte): Pair<UByte, PollStateBomb<(SharedPollState) -> UByte>>? {
        val value =
            (this.state.fetchUpdate(Ordering.SeqCst, Ordering.SeqCst, { value ->
                var nextValue = value or toPoll
                if (value and (WOKEN or POLLING) == NONE) {
                    nextValue = nextValue or WAKING
                }
                if (nextValue != value) {
                    nextValue
                } else {
                    null
                }
            }).ok() ?: return null)
        // Only start the waking process if we're not in the polling/waking phase and the stream isn't woken already
        return if (value and (WOKEN or POLLING or WAKING) == NONE) {
            val bomb = PollStateBomb.new(this, { it.stopWaking() })
            Pair(value, bomb)
        } else {
            null
        }
    }

    /**
     * Sets current state to
     * - `!POLLING` allowing to use wakers
     * - `WOKEN` if the state was changed during `POLLING` phase as waker will be called,
     *   or `willBeWoken` flag supplied
     * - `!WAKING` as
     *   * Wakers called during the `POLLING` phase won't propagate their calls
     *   * `POLLING` phase can't start if some of the wakers are active
     *     So no wrapped waker can touch the inner waker's cell, it's safe to poll again.
     */
    public open fun stopPolling(toPoll: UByte, willBeWoken: Boolean): UByte =
        this.state.fetchUpdate(Ordering.SeqCst, Ordering.SeqCst, { valueInit ->
            var value = valueInit
            var nextValue = toPoll
            value = value and NEED_TO_POLL_ALL
            if (value != NONE || willBeWoken) {
                nextValue = nextValue or WOKEN
            }
            nextValue = nextValue or value
            nextValue and POLLING.inv() and WAKING.inv()
        }).unwrap()

    /**
     * Toggles state to non-waking, allowing to start polling.
     */
    public open fun stopWaking(): UByte {
        val value =
            this.state.fetchUpdate(Ordering.SeqCst, Ordering.SeqCst, { value ->
                val nextValue = value and WAKING.inv() or WOKEN
                if (nextValue != value) {
                    nextValue
                } else {
                    null
                }
            }).unwrapOrElse(identity)
        check(value and (WOKEN or POLLING or WAKING) == WAKING)
        return value
    }

    /**
     * Resets current state allowing to poll the stream and wake up wakers.
     */
    public open fun reset(): UByte = this.state.swap(NEED_TO_POLL_ALL, Ordering.SeqCst)

    public companion object {
        /**
         * Constructs new `SharedPollState` with the given state.
         */
        public fun new(value: UByte): SharedPollState = SharedPollState(state = AtomicU8.new(value))
    }
}

/**
 * Used to execute some function on the given state when dropped.
 */
public open class PollStateBomb<F : (SharedPollState) -> UByte>(
    public var state: SharedPollState,
    internal var drop: F?,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    /**
     * Deactivates bomb, forces it to not call provided function when dropped.
     */
    public open fun deactivate() {
        this.drop.also { this.drop = null }
    }

    public open fun drop() {
        when (val matchVal = this.drop.also { this.drop = null }) {
            null -> {}
            else -> {
                val drop = matchVal
                (drop)(this.state)
            }
        }
    }

    public companion object {
        /**
         * Constructs new bomb with the given state.
         */
        public fun new(state: SharedPollState, drop: (SharedPollState) -> UByte): PollStateBomb<(SharedPollState) -> UByte> = PollStateBomb(state = state, drop = drop)
    }
}

/**
 * Will update state with the provided value on `wakeByRef` call
 * and then, if there is a need, call `innerWaker`.
 */
public open class WrappedWaker internal constructor(
    innerWakerCtorArg: UnsafeCell<Waker?>,
    public var pollState: SharedPollState,
    public var needToPoll: UByte,
) : ArcWake {
    public var innerWaker: UnsafeCell<Waker?> = innerWakerCtorArg
        internal set

    /**
     * Attempts to start the waking process for the waker with the given value.
     * If succeeded, then the stream isn't yet woken and not being polled at the moment.
     */
    public open fun startWaking(): Pair<UByte, PollStateBomb<(SharedPollState) -> UByte>>? = this.pollState.startWaking(this.needToPoll)

    public companion object {
        public operator fun invoke(
            innerWaker: UnsafeCell<Waker?>,
            pollState: SharedPollState,
            needToPoll: UByte,
        ): WrappedWaker = WrappedWaker(
            innerWakerCtorArg = innerWaker,
            pollState = pollState,
            needToPoll = needToPoll,
        )

        /**
         * Replaces given waker's innerWaker for polling stream/futures which will
         * update poll state on `wakeByRef` call. Use only if you need several
         * contexts.
         *
         * ## Safety
         *
         * This function will modify waker's `innerWaker` via `UnsafeCell`, so
         * it should be used only during `POLLING` phase by one thread at the time.
         */
        public fun replaceWaker(selfArc: WrappedWaker, cx: Context) {
            (UnresolvedTypeLayout<Waker?>()).writeNative((selfArc.innerWaker.get()).rawAddress, cx.waker().clone().into())
        }

        public fun wakeByRef(selfArc: WrappedWaker) {
            when (val matchVal = selfArc.startWaking()) {
                null -> {}
                else -> {
                    val stateBomb = matchVal.second
                    // Safety: now state is not `POLLING`
                    val wakerOpt = selfArc.innerWaker.get()!!
                    when (val matchVal1 = wakerOpt.clone()) {
                        null -> {}
                        else -> {
                            val innerWaker = matchVal1
                            // Stop waking to allow polling stream
                            drop(stateBomb)
                            // Wake up inner waker
                            innerWaker.wake()
                        }
                    }
                }
            }
        }
    }
}

/**
 * Constructs new `PollStreamFut` using given `stream`.
 */
public fun <St> PollStreamFut.Companion.new(stream: Any): PollStreamFut<St> = PollStreamFut(stream = stream.into())

public fun <St : Stream> PollStreamFut<St>.poll(cx: Context): Poll<Pair<Item, PollStreamFut<St>>?> {
    val stream = this.project().stream
    val item =
        when (val matchVal = stream.asMut().asPinMut()) {
            null -> {
                null
            }
            else -> {
                val stream1 = matchVal
                ready(stream1.pollNext(cx))
            }
        }
    val nextItemFut = PollStreamFut.new<St>(stream.getMut().take())
    val out = item.map({ item1 -> Pair(item1, nextItemFut) })
    return Poll.Ready(out)
}

public fun <St, Fc> FlattenUnorderedWithFlowController<St, Fc>.fmt(f: StringBuilder): Result<Unit, Error> where St : Stream = run { DebugStruct(f, "FlattenUnorderedWithFlowController").field("poll_state", this.pollState).field("inner_streams", this.innerStreams).field("limit", this.limit).field("stream", this.stream).field("is_stream_done", this.isStreamDone).field("flow_controller", this.flowController).finish(); Result.Ok<Unit, Error>(Unit) }

public fun <St, Fc> FlattenUnorderedWithFlowController.Companion.new(stream: St, limit: Int?): FlattenUnorderedWithFlowController<St, Fc> where St : Stream, Fc : FlowController<Item, Item> {
    val pollState = SharedPollState.new(NEED_TO_POLL_STREAM)
    return FlattenUnorderedWithFlowController(innerStreams = FuturesUnordered.new(), stream = stream, isStreamDone = false, limit = limit?.let({ NonZeroUsize.new(it) }), innerStreamsWaker = WrappedWaker(innerWaker = UnsafeCell.new(null), pollState = pollState.clone(), needToPoll = NEED_TO_POLL_INNER_STREAMS), streamWaker = WrappedWaker(innerWaker = UnsafeCell.new(null), pollState = pollState.clone(), needToPoll = NEED_TO_POLL_STREAM), pollState = pollState, flowController = PhantomData())
}

/**
 * Acquires a reference to the underlying sink or stream that this combinator is
 * pulling from.
 */
public fun <St, Fc> FlattenUnorderedWithFlowController<St, Fc>.getRef(): St where St : Stream, Fc : FlowController<Item, Item> = (this.stream)

/**
 * Acquires a mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fc> FlattenUnorderedWithFlowController<St, Fc>.getMut(): kotlin.reflect.KMutableProperty0<St> where St : Stream, Fc : FlowController<Item, Item> {
    return this::stream
}

/**
 * Acquires a pinned mutable reference to the underlying sink or stream that this
 * combinator is pulling from.
 *
 * Note that care must be taken to avoid tampering with the state of the
 * sink or stream which may otherwise confuse this combinator.
 */
public fun <St, Fc> FlattenUnorderedWithFlowController<St, Fc>.getPinMut(): Pin<St> where St : Stream, Fc : FlowController<Item, Item> = this.project().stream

/**
 * Consumes this combinator, returning the underlying sink or stream.
 *
 * Note that this may discard intermediate state of this combinator, so
 * care should be taken to avoid losing resources when this is called.
 */
public fun <St, Fc> FlattenUnorderedWithFlowController<St, Fc>.intoInner(): St where St : Stream, Fc : FlowController<Item, Item> = this.stream

/**
 * Returns the next flow step based on the received item.
 */
public interface FlowController<I, O> {
    /**
     * Handles an item producing `FlowStep` describing the next flow step.
     */
    public fun nextStep(item: I): FlowStep<I, O>
}

public fun <I, O> flowControllerNextStep(item: I): FlowStep<I, O> = FlowStep.Continue(item)

/**
 * Describes the next flow step.
 */
public sealed class FlowStep<C, R> {
    /**
     * Just yields an item and continues standard flow.
     */
    public data class Continue<C, R>(public var value: C) : FlowStep<C, R>()
    /**
     * Immediately returns an underlying item from the function.
     */
    public data class Return<C, R>(public var value: R) : FlowStep<C, R>()
}

/**
 * Checks if current `innerStreams` bucket size is greater than optional limit.
 */
public fun <St, Fc> FlattenUnorderedWithFlowControllerProj<St, Fc>.isExceededLimit(): Boolean where St : Stream = this.limit.mapOr(false, { limit -> this.innerStreams.len() >= limit.get() })

public fun <St, Fc> FlattenUnorderedWithFlowController<St, Fc>.isTerminated(): Boolean where St : FusedStream, Fc : FlowController<Item, Item> = this.stream.isTerminated() && this.innerStreams.isEmpty()

public fun <St, Fc> FlattenUnorderedWithFlowController<St, Fc>.pollNext(cx: Context, nextStepFcFn: (Item) -> FlowStep<Item, Item>): Poll<Item?> where St : Stream, Fc : FlowController<Item, Item> {
    var nextItem = null
    var needToPollNext = NONE
    val thisRef = this.asMut().project()
    // Attempt to start polling, in case some waker is holding the lock, wait in loop
    var (pollStateValue, stateBomb) =
        run loopBlock0@{
            while (true) {
                when (val matchVal = thisRef.pollState.startPolling()) {
                    null -> {}
                    else -> {
                        val value = matchVal
                        return@loopBlock0 value
                    }
                }
            }
            error("unreachable")
        }
    // Safety: now state is `POLLING`.
    run {
        WrappedWaker.replaceWaker(thisRef.streamWaker, cx)
        WrappedWaker.replaceWaker(thisRef.innerStreamsWaker, cx)
    }
    if (pollStateValue and NEED_TO_POLL_STREAM != NONE) {
        var streamWaker = null
        // Here we need to poll the base stream.
        //
        // To improve performance, we will attempt to place as many items as we can
        // to the `FuturesUnordered` bucket before polling inner streams
        while (true) {
            if (thisRef.isExceededLimit() || thisRef.isStreamDone) {
                // We either exceeded the limit or the stream is exhausted
                if (!thisRef.isStreamDone) {
                    // The stream needs to be polled in the next iteration
                    needToPollNext = needToPollNext or NEED_TO_POLL_STREAM
                }
                break
            } else {
                val cx1 = Context.fromWaker((streamWaker ?: (Waker(thisRef.streamWaker.clone())).also { streamWaker = it }))
                run {
                    val matchVal1 = thisRef.stream.asMut().pollNext(cx1, nextStepFcFn)
                    when {
                        matchVal1 is Poll.Ready && matchVal1.value != null -> {
                            val item = matchVal1.value!!
                            val nextItemFut =
                                when (val matchVal2 = nextStepFcFn(item)) {
                                    // Propagates an item immediately (the main use-case is for errors)
                                    is FlowStep.Return -> {
                                        val (item1) = matchVal2
                                        needToPollNext = needToPollNext or (NEED_TO_POLL_STREAM or (pollStateValue and NEED_TO_POLL_INNER_STREAMS))
                                        pollStateValue = pollStateValue and NEED_TO_POLL_INNER_STREAMS.inv()
                                        nextItem = item1
                                        break
                                    }
                                    // Yields an item and continues processing (normal case)
                                    is FlowStep.Continue -> {
                                        val (innerStream) = matchVal2
                                        PollStreamFut.new<St>(innerStream)
                                    }
                                }
                            // Add new stream to the inner streams bucket
                            thisRef.innerStreams.asMut().push(nextItemFut)
                            // Inner streams must be polled afterward
                            pollStateValue = pollStateValue or NEED_TO_POLL_INNER_STREAMS
                        }
                        matchVal1 is Poll.Ready && matchVal1.value == null -> {
                            // Mark the base stream as done
                            thisRef.isStreamDone = true
                        }
                        else -> {
                            break
                        }
                    }
                }
            }
        }
    }
    if (pollStateValue and NEED_TO_POLL_INNER_STREAMS != NONE) {
        val innerStreamsWaker = Waker(thisRef.innerStreamsWaker.clone())
        val cx2 = Context.fromWaker(innerStreamsWaker)
        run {
            val matchVal3 = thisRef.innerStreams.asMut().pollNext(cx2, nextStepFcFn)
            when {
                matchVal3 is Poll.Ready && matchVal3.value is Option.Some<*> && (matchVal3.value as Option.Some<*>).value != null -> {
                    val item2 = ((matchVal3.value as Option.Some<*>).value)!!.first
                    val nextItemFut1 = ((matchVal3.value as Option.Some<*>).value)!!.second
                    // Push next inner stream item future to the list of inner streams futures
                    thisRef.innerStreams.asMut().push(nextItemFut1)
                    // Take the received item
                    nextItem = item2
                    // On the next iteration, inner streams must be polled again
                    needToPollNext = needToPollNext or NEED_TO_POLL_INNER_STREAMS
                }
                matchVal3 is Poll.Ready && matchVal3.value is Option.Some<*> && (matchVal3.value as Option.Some<*>).value == null -> {
                    // On the next iteration, inner streams must be polled again
                    needToPollNext = needToPollNext or NEED_TO_POLL_INNER_STREAMS
                }
                else -> {}
            }
        }
    }
    // We didn't have any `pollNext` panic, so it's time to deactivate the bomb
    stateBomb.deactivate()
    // Call the waker at the end of polling if
    var forceWake = needToPollNext and NEED_TO_POLL_STREAM != NONE && !thisRef.isExceededLimit() || needToPollNext and NEED_TO_POLL_INNER_STREAMS != NONE
    // Stop polling and swap the latest state
    pollStateValue = thisRef.pollState.stopPolling(needToPollNext, forceWake)
    // If state was changed during `POLLING` phase, we also need to manually call a waker
    forceWake = forceWake or (pollStateValue and NEED_TO_POLL_ALL != NONE)
    val isDone = thisRef.isStreamDone && thisRef.innerStreams.isEmpty()
    return if (nextItem != null || isDone) {
        Poll.Ready(nextItem)
    } else {
        if (forceWake) {
            cx.waker().wakeByRef()
        }
        Poll.Pending()
    }
}
