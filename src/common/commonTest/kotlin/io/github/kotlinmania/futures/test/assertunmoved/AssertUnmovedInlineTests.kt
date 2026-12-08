// port-lint: tests assert_unmoved.rs
package io.github.kotlinmania.futures.test.assertunmoved

import io.github.kotlinmania.futures.core.future.Future
import io.github.kotlinmania.futures.core.task.Context
import io.github.kotlinmania.futures.core.task.Poll
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.pin.Pin

public class AssertUnmovedInlineTests {
    @kotlin.test.Test
    public fun assertSendSync() {
        fun <T> assert() {}
        assert<AssertUnmoved<Unit>>()
    }

    @kotlin.test.Test
    public fun dontPanicWhenNotPolled() {
        // This shouldn't panic.
        val future = AssertUnmoved.new(pending<Unit>())
        drop(future)
    }

    @kotlin.test.Test
    public fun dontDoublePanic() {
        val panic = kotlin.test.assertFails(block = fun() {
            // This test should only panic, not abort the process.
            val waker = noopWaker()
            val cx = Context.fromWaker(waker)
            // First we allocate the future on the stack and poll it.
            val future = AssertUnmoved.new(pending<Unit>())
            val pinnedFuture = Pin.newUnchecked(future)
            check(pinnedFuture.poll(cx) == Poll.Pending)
            // Next we move it back to the heap and poll it again. This second call
            // should panic (as the future is moved), but we shouldn't panic again
            // whilst dropping `AssertUnmoved`.
            val future1 = future
            val pinnedBoxedFuture = Pin.newUnchecked(future1)
            check(pinnedBoxedFuture.poll(cx) == Poll.Pending)
        })
        kotlin.test.assertTrue(panic.message?.contains("AssertUnmoved moved between poll calls") == true)
    }
}
