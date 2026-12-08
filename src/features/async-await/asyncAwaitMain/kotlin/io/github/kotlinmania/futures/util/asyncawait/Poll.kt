// port-lint: source async_await/poll.rs
package io.github.kotlinmania.futures.util.asyncawait

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.rustlang.core.mem.TransparentTypeLayout
import io.github.kotlinmania.rustlang.core.mem.TypeLayout
import io.github.kotlinmania.rustlang.core.mem.UnresolvedTypeLayout
import io.github.kotlinmania.rustlang.core.mem.allocateNativeCell
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.mutptr.replace

public fun <Output, F : Future<Output>> poll(future: F): PollOnce<F, Output> = PollOnce(future = future, fieldLayout = UnresolvedTypeLayout<F>())

public open class PollOnce<F : Future<Output>, Output> internal constructor(
    public val fieldStorage: MutPtr,
    public val fieldLayout: TypeLayout<F> = UnresolvedTypeLayout(),
) : Future<Poll<Output>> {
    public var future: F
        get() = fieldLayout.readNative(fieldStorage.rawAddress)
        set(value) { fieldLayout.writeNative(fieldStorage.rawAddress, value) }

    internal constructor(future: F, fieldLayout: TypeLayout<F> = UnresolvedTypeLayout()) : this(allocateNativeCell(future, fieldLayout), fieldLayout)

    public fun pointerLayout(): TypeLayout<PollOnce<F, Output>> = TransparentTypeLayout(fieldLayout, { ptr, layout -> PollOnce<F, Output>(ptr, layout) }, { it.future })

    public open fun poll(cx: Context): Poll<Poll<Output>> = Poll.Ready(this.future.pollUnpin(cx))

    public companion object {
        public operator fun <F : Future<Output>, Output> invoke(future: F, fieldLayout: TypeLayout<F> = UnresolvedTypeLayout()): PollOnce<F, Output> = PollOnce<F, Output>(future, fieldLayout)

        public fun <F : Future<Output>, Output> fromFieldStorage(fieldStorage: MutPtr, fieldLayout: TypeLayout<F> = UnresolvedTypeLayout()): PollOnce<F, Output> = PollOnce<F, Output>(fieldStorage, fieldLayout)
    }
}

private const val POLL_TEMPLATE: String = "asyncAwait.poll(\$x).await"

/**
 * A macro which returns the result of polling a future once within the
 * current `async` context.
 *
 * This macro is only usable inside of `async` functions, closures, and blocks.
 * It is also gated behind the `async - await` feature of this library, which is
 * activated by default.
 *
 * If you need the result of polling a [`Stream`](stream.Stream),
 * you can use this macro with the [`next`](stream.StreamExt.next) method:
 * `poll(stream.next())`.
 */

public fun pollMacro(x: String = ""): String =
    POLL_TEMPLATE.replace("\$x", x)
